"""
MySQL checkpointing helpers and ReviewRun lifecycle management.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from shared.db.models import ReviewRun
from shared.db.repositories import ensure_installation_and_repository
from shared.logging import get_logger
from shared.schemas import RunStatus
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from .graph import ReviewGraphState

logger = get_logger(__name__)


async def get_or_create_review_run(session: AsyncSession, job: dict[str, Any]) -> UUID:
    """
    Look up an existing ``ReviewRun`` for a claimed/replayed job or create one.

    Lookup order:
      1. By ``trace_id`` (matches the originating webhook's trace ID).
      2. By ``(repository_id, pull_request_number, head_commit_sha)`` for an
         active (``queued`` or ``running``) run.
      3. Otherwise inserts a new ``ReviewRun`` in ``running`` state.
    """
    trace_id = str(job.get("trace_id") or uuid4().hex)
    stmt = select(ReviewRun.id).where(ReviewRun.trace_id == trace_id).limit(1)
    existing_id = (await session.execute(stmt)).scalar_one_or_none()
    if existing_id is not None:
        return existing_id

    repository_id = job.get("repository_id")
    pr_number = job.get("pr_number")
    head_sha = job.get("head_sha") or ("0" * 40)

    if not isinstance(repository_id, int):
        raise ValueError("Job payload missing integer repository_id")

    repo_name = str(job.get("repo") or f"unknown/{repository_id}")
    raw_inst_id = job.get("installation_id")
    payload = job.get("payload")
    if not isinstance(payload, dict):
        payload = {}
    if not isinstance(raw_inst_id, int):
        raw_inst_id = (payload.get("installation") or {}).get("id")
    owner_login = ((payload.get("repository") or {}).get("owner") or {}).get("login")

    await ensure_installation_and_repository(
        session,
        repository_id=repository_id,
        repository_name=repo_name,
        installation_id=raw_inst_id if isinstance(raw_inst_id, int) else None,
        account_name=str(owner_login) if owner_login else None,
    )

    run_id = (
        uuid5(NAMESPACE_URL, "reviewmesh:delivery:" + str(job["delivery_id"]))
        if job.get("delivery_id")
        else uuid4()
    )
    if await session.get(ReviewRun, run_id) is not None:
        return run_id
    new_run = ReviewRun(
        id=run_id,
        repository_id=repository_id,
        pull_request_number=int(pr_number or 1),
        head_commit_sha=str(head_sha)[:40],
        trigger=str(job.get("action") or "webhook"),
        status=RunStatus.running.value,
        trace_id=trace_id,
        started_at=datetime.now(UTC),
    )
    session.add(new_run)
    await session.flush()
    return run_id


async def mark_review_run_status(
    session: AsyncSession,
    *,
    run_id: UUID,
    status: RunStatus,
) -> None:
    """Update a ``ReviewRun`` row's status and terminal ``ended_at`` timestamp."""
    values: dict[str, Any] = {"status": status.value}
    if status in {RunStatus.completed, RunStatus.failed, RunStatus.cancelled}:
        values["ended_at"] = datetime.now(UTC)
    stmt = update(ReviewRun).where(ReviewRun.id == run_id).values(**values)
    await session.execute(stmt)


async def run_or_resume_workflow(
    graph: Any,
    *,
    job: dict[str, Any],
    run_id: UUID,
) -> dict[str, Any]:
    """
    Invoke or resume the LangGraph workflow for ``run_id``.

    Uses ``thread_id = str(run_id)``. If a checkpoint already exists with
    pending nodes (``snapshot.next``), passes ``None`` as input so LangGraph
    resumes from the last completed node without re-running finished nodes.
    """
    config = {"configurable": {"thread_id": str(run_id)}}
    snapshot = await graph.aget_state(config)

    if snapshot is not None and snapshot.values:
        if not snapshot.next:
            logger.info(
                "LangGraph thread already completed; skipping re-execution",
                run_id=str(run_id),
            )
            return dict(snapshot.values)
        logger.info(
            "Resuming LangGraph workflow from checkpoint",
            run_id=str(run_id),
            next_nodes=list(snapshot.next),
        )
        result = await graph.ainvoke(None, config=config)
        return dict(result)

    pull = (job.get("payload") or {}).get("pull_request") or {}
    initial_state: ReviewGraphState = {
        "run_id": str(run_id),
        "delivery_id": str(job.get("delivery_id") or ""),
        "installation_id": job.get("installation_id"),
        "repository_id": int(job["repository_id"]),
        "repo": str(job.get("repo") or ""),
        "pr_number": int(job.get("pr_number") or 1),
        "head_sha": str(job.get("head_sha") or ("0" * 40)),
        "trace_id": str(job.get("trace_id") or ""),
        "context": {
            "base_sha": (pull.get("base") or {}).get("sha"),
            "command": job.get("command"),
            "command_arg": job.get("command_arg"),
        },
        "plan": {},
        "run_notices": [],
        "agent_results": {},
        "inline_findings": [],
        "summary_findings": [],
        "aggregated_findings": [],
        "hallucinated_anchors_dropped": 0,
        "posted_comment_ids": [],
        "status": "queued",
    }
    logger.info("Starting new LangGraph workflow", run_id=str(run_id))
    result = await graph.ainvoke(initial_state, config=config)
    return dict(result)
