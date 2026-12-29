"""
LangGraph workflow definition for ReviewMesh.

Checkpointed nodes:
    fetch_context -> plan -> fan_out_reviewers -> aggregate -> post

Every node transition is persisted via ``AIOMySQLSaver`` keyed by
``thread_id = str(run_id)``, allowing a crashed worker to resume from the
last completed node without re-running finished nodes or finished agents.
"""

from __future__ import annotations

from typing import Any, TypedDict
from uuid import UUID, uuid5

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from shared.constants import DEFAULT_MAX_INLINE_COMMENTS
from shared.db.models import Finding, PostedComment, ReviewRun
from shared.db.session import get_async_session
from shared.github_client import GitHubAppClient
from shared.logging import get_logger
from shared.schemas import Severity
from sqlalchemy import select, update
from sqlalchemy.dialects.mysql import insert as mysql_insert

from .aggregator import aggregate_findings, reconstruct_unified_diff
from .budgets import (
    check_run_budget,
    record_run_usage_and_check_daily_cap,
    reserve_budget,
)
from .config import get_settings
from .fanout import HttpAgentCaller, agent_endpoints_from_settings, execute_fan_out
from .planner import HttpRepoReaderClient, build_review_plan

logger = get_logger(__name__)

_github_client: GitHubAppClient | None = None


def get_github_client() -> GitHubAppClient:
    """Return a cached ``GitHubAppClient`` configured from environment variables."""
    global _github_client
    if _github_client is None:
        _github_client = GitHubAppClient()
    return _github_client


class ReviewGraphState(TypedDict, total=False):
    """Typed state passed through the ReviewMesh LangGraph pipeline."""

    run_id: str
    delivery_id: str
    installation_id: int | None
    repository_id: int
    repo: str
    pr_number: int
    head_sha: str
    trace_id: str
    context: dict[str, Any]
    plan: dict[str, Any]
    run_notices: list[str]
    agent_results: dict[str, dict[str, Any]]
    inline_findings: list[dict[str, Any]]
    summary_findings: list[dict[str, Any]]
    aggregated_findings: list[dict[str, Any]]
    hallucinated_anchors_dropped: int
    posted_comment_ids: list[int]
    status: str


NodeFn = Any


async def fetch_context_node(state: ReviewGraphState) -> dict[str, Any]:
    """Fetch PR diff, changed files, and repository config."""
    repo = state.get("repo")
    pr_number = state.get("pr_number")
    installation_id = state.get("installation_id")
    logger.info(
        "Executing node fetch_context",
        run_id=state["run_id"],
        repo=repo,
        pr_number=pr_number,
    )
    existing_ctx = dict(state.get("context") or {})
    notices = list(state.get("run_notices") or [])

    head = state.get("head_sha") or ""
    if "changed_files" not in existing_ctx and repo and isinstance(pr_number, int):
        gh_client = get_github_client()
        base = existing_ctx.get("base_sha")
        if not base or not head.strip("0"):
            base, current_head = await gh_client.pull_refs(
                repo, pr_number, installation_id
            )
            if head.strip("0") and head != current_head:
                existing_ctx["skip_reason"] = (
                    "A newer revision superseded this queued review."
                )
            head = head if head.strip("0") else current_head
        if not existing_ctx.get("skip_reason") and existing_ctx.get("command") not in (
            "explain",
            "dismiss",
        ):
            files = await gh_client.get_pull_request_files(
                repo=repo,
                pr_number=pr_number,
                installation_id=installation_id,
                base_sha=base,
                head_sha=head,
            )
            existing_ctx["changed_files"] = files
            if len(files) >= 300:
                notices.append(
                    "GitHub comparisons return at most 300 files. Coverage may be partial."
                )
        existing_ctx["base_sha"] = base
    return {
        "head_sha": head,
        "context": {
            **existing_ctx,
            "repo": repo,
            "pr_number": pr_number,
            "head_sha": head,
        },
        "run_notices": notices,
        "status": "context_fetched",
    }


async def plan_node(state: ReviewGraphState) -> dict[str, Any]:
    """Select enabled agents, budgets, and code chunks using rules-first planner."""
    logger.info("Executing node plan", run_id=state["run_id"])
    settings = get_settings()
    ctx = state.get("context") or {}
    if ctx.get("skip_reason") or ctx.get("command") in ("explain", "dismiss"):
        message = ctx.get("skip_reason") or await finding_command(state, ctx)
        return {
            "plan": {"skip_review": True, "summary_message": message},
            "status": "planned_skipped",
        }
    repo_reader = (
        HttpRepoReaderClient(
            settings.mcp_repo_reader_url,
            installation_id=state.get("installation_id"),
        )
        if settings.mcp_repo_reader_url
        else None
    )
    changed_files = list((state.get("context") or {}).get("changed_files") or [])
    plan = await build_review_plan(
        repo=state.get("repo") or "",
        head_sha=state.get("head_sha") or "",
        changed_files=changed_files,
        settings=settings,
        repo_reader=repo_reader,
    )
    if ctx.get("command") == "review" and ctx.get("command_arg"):
        scope = ctx["command_arg"]
        if scope in plan.get("agents", []):
            plan["agents"] = [scope]
        else:
            plan.update(
                skip_review=True,
                summary_message=f"The {scope} reviewer is disabled or there are no reviewable changes.",
            )
    existing_notices = list(state.get("run_notices") or [])
    existing_notices.extend(plan.get("run_notices") or [])
    return {
        "plan": plan,
        "run_notices": existing_notices,
        "status": "planned_skipped" if plan.get("skip_review") else "planned",
    }


async def fan_out_reviewers_node(state: ReviewGraphState) -> dict[str, Any]:
    """
    Execute enabled reviewer agents concurrently with per-agent timeouts and
    individual ``AgentTask`` persistence.

    Any agent already marked ``completed`` in ``state['agent_results']`` is
    skipped so resumed runs do not duplicate completed agent work.
    """
    logger.info("Executing node fan_out_reviewers", run_id=state["run_id"])
    settings = get_settings()
    caller = HttpAgentCaller(agent_endpoints_from_settings(settings))

    run_id = UUID(state["run_id"])
    repo_id = state["repository_id"]
    async with get_async_session() as session:
        tokens, dollars = await reserve_budget(session, run_id, repo_id, settings)
    plan = dict(state.get("plan") or {})
    if not tokens or not dollars:
        return {
            "plan": {
                **plan,
                "skip_review": True,
                "summary_message": "Review skipped because no spending budget is available.",
            },
            "status": "budget_exceeded",
        }
    limits = settings.model_copy(
        update={"run_max_tokens": tokens, "run_max_cost_usd": dollars}
    )
    updated_results, new_notices = await execute_fan_out(
        run_id=UUID(state["run_id"]),
        repository_id=state.get("repository_id") or 0,
        pr_number=state.get("pr_number") or 1,
        head_sha=state.get("head_sha") or ("0" * 40),
        trace_id=state.get("trace_id") or state["run_id"],
        plan=dict(state.get("plan") or {}),
        existing_results=dict(state.get("agent_results") or {}),
        settings=limits,
        caller=caller,
        repo=state.get("repo"),
        installation_id=state.get("installation_id"),
    )
    notices = list(state.get("run_notices") or [])
    notices.extend(new_notices)

    budget_check = check_run_budget(updated_results, settings)
    if budget_check.notice:
        notices.append(budget_check.notice)

    try:
        async with get_async_session() as session:
            if all(
                item.get("status") == "completed" for item in updated_results.values()
            ):
                await session.execute(
                    update(ReviewRun)
                    .where(ReviewRun.id == run_id)
                    .values(
                        reserved_tokens=ReviewRun.reserved_tokens - tokens,
                        reserved_usd=ReviewRun.reserved_usd - dollars,
                    )
                )
            daily_notice = await record_run_usage_and_check_daily_cap(
                session,
                review_run_id=UUID(state["run_id"]),
                repository_id=state.get("repository_id") or 0,
                total_tokens=budget_check.total_tokens,
                total_cost_usd=budget_check.total_cost_usd,
            )
            if daily_notice:
                notices.append(daily_notice)
    except RuntimeError:
        pass

    return {
        "agent_results": updated_results,
        "run_notices": notices,
        "status": "budget_exceeded" if budget_check.exceeded else "reviewers_completed",
    }


async def aggregate_node(state: ReviewGraphState) -> dict[str, Any]:
    """
    Deterministically verify diff anchors, deduplicate, rank, and budget
    findings produced by reviewer agents (no LLM).
    """
    logger.info("Executing node aggregate", run_id=state["run_id"])
    raw_findings: list[dict[str, Any]] = []
    for result in (state.get("agent_results") or {}).values():
        raw_findings.extend(result.get("findings") or [])

    context = state.get("context") or {}
    unified_diff = reconstruct_unified_diff(
        raw_diff=context.get("pr_diff"),
        changed_files=context.get("changed_files"),
    )

    plan = state.get("plan") or {}
    limits = ((plan.get("repo_config") or {}).get("limits")) or {}
    min_severity = limits.get("min_severity", Severity.medium.value)
    max_inline_comments = int(
        limits.get("max_inline_comments", DEFAULT_MAX_INLINE_COMMENTS)
    )

    agg = aggregate_findings(
        raw_findings=raw_findings,
        unified_diff=unified_diff,
        min_severity=min_severity,
        max_inline_comments=max_inline_comments,
    )
    return {
        "inline_findings": agg.inline_findings,
        "summary_findings": agg.summary_findings,
        "aggregated_findings": agg.all_findings,
        "hallucinated_anchors_dropped": agg.hallucinated_anchors_dropped,
        "status": "aggregated",
    }


def _format_inline_comment_body(finding: dict[str, Any]) -> str:
    severity = str(finding.get("severity") or "medium").upper()
    agent = str(finding.get("agent") or "reviewer")
    title = str(finding.get("title") or "Review finding")
    explanation = str(finding.get("explanation") or "")
    suggested_fix = finding.get("suggested_fix")
    lines = [f"**[{severity}] {title}** (`{agent}`)", "", explanation]
    if suggested_fix:
        lines.extend(["", f"**Suggested fix:** {suggested_fix}"])
    return "\n".join(lines)


def _format_summary_body(
    *,
    inline_count: int,
    summary_findings: list[dict[str, Any]],
    notices: list[str],
    dropped_anchors: int,
    skip_summary: str | None = None,
) -> str:
    if skip_summary:
        parts = ["## ReviewMesh Summary", "", skip_summary]
    else:
        parts = [
            "## ReviewMesh Summary",
            "",
            f"- **Inline findings posted**: {inline_count}",
            f"- **Additional summary findings**: {len(summary_findings)}",
        ]
        if dropped_anchors > 0:
            parts.append(f"- **Dropped unanchored findings**: {dropped_anchors}")
        if inline_count == 0 and not summary_findings:
            parts.extend(["", "No issues detected in the reviewed diff."])

    if summary_findings:
        parts.extend(["", "### Additional Findings"])
        for item in summary_findings:
            sev = str(item.get("severity") or "medium").upper()
            parts.append(
                f"- **[{sev}] `{item.get('file')}:{item.get('line_start')}`** — {item.get('title')}: {item.get('explanation')}"
            )

    if notices:
        parts.extend(["", "### Run Notices"])
        for notice in notices:
            parts.append(f"- {notice}")

    return "\n".join(parts)


async def finding_command(state, ctx):
    try:
        finding_id = UUID(str(ctx.get("command_arg")))
    except ValueError:
        return "Use the finding ID printed in a ReviewMesh comment."
    async with get_async_session() as session:
        stmt = (
            select(Finding)
            .join(ReviewRun)
            .where(
                Finding.id == finding_id,
                ReviewRun.repository_id == state["repository_id"],
                ReviewRun.pull_request_number == state["pr_number"],
            )
            .with_for_update()
        )
        finding = (await session.execute(stmt)).scalar_one_or_none()
        if finding is None:
            return "Finding not found on this pull request."
        if ctx["command"] == "dismiss":
            finding.state = "dismissed"
            return f"Dismissed finding `{finding.id}`."
        return f"**{finding.title}** ({finding.file_path}:{finding.line_start})\n\n{finding.explanation}\n\n{finding.suggested_fix or ''}"


async def persist_publication(run_id, items, comments):
    if not items:
        return
    async with get_async_session() as session:
        for item in items:
            key = UUID(item["finding_id"])
            stmt = mysql_insert(Finding).values(
                id=key,
                review_run_id=UUID(run_id),
                agent_name=item["agent"],
                file_path=item["file"],
                line_start=item["line_start"],
                line_end=item["line_end"],
                severity=item["severity"],
                category=item["category"],
                confidence=item["confidence"],
                title=item["title"],
                explanation=item["explanation"],
                evidence=item.get("evidence") or {},
                suggested_fix=item.get("suggested_fix"),
                state=item.get("state"),
            )
            await session.execute(stmt.on_duplicate_key_update(id=key))
            for comment in comments:
                if comment["body"].endswith(f"<!-- reviewmesh-finding:{key} -->"):
                    stmt = mysql_insert(PostedComment).values(
                        finding_id=key, github_comment_id=comment["id"]
                    )
                    await session.execute(
                        stmt.on_duplicate_key_update(github_comment_id=comment["id"])
                    )


async def post_node(state: ReviewGraphState) -> dict[str, Any]:
    run_id = state["run_id"]
    inline = [dict(item) for item in state.get("inline_findings") or []]
    summary = [dict(item) for item in state.get("summary_findings") or []]
    for index, item in enumerate(inline + summary):
        item["finding_id"] = str(uuid5(UUID(run_id), f"finding:{index}"))
    comments = [
        {
            "path": item["file"],
            "line": item["line_end"],
            "side": "RIGHT",
            "body": _format_inline_comment_body(item)
            + f"\n\nFinding ID: `{item['finding_id']}`\n<!-- reviewmesh-finding:{item['finding_id']} -->",
        }
        for item in inline
    ]
    for item in summary:
        item["explanation"] += f" (finding `{item['finding_id']}`)"
    plan = state.get("plan") or {}
    body = _format_summary_body(
        inline_count=len(inline),
        summary_findings=summary,
        notices=state.get("run_notices") or [],
        dropped_anchors=state.get("hallucinated_anchors_dropped", 0),
        skip_summary=plan.get("summary_message") if plan.get("skip_review") else None,
    )
    result = await get_github_client().create_pull_request_review(
        repo=state["repo"],
        pr_number=state["pr_number"],
        commit_id=state["head_sha"],
        body=body,
        comments=comments,
        installation_id=state.get("installation_id"),
        run_id=run_id,
    )
    if not result.get("posted"):
        raise RuntimeError("GitHub did not confirm publication")
    await persist_publication(run_id, inline + summary, result.get("comments", []))
    return {"posted_comment_ids": result["comment_ids"], "status": "completed"}


def _route_after_plan(state: ReviewGraphState) -> str:
    """Route to 'post' when plan short-circuits review, else 'fan_out_reviewers'."""
    if (state.get("plan") or {}).get("skip_review"):
        return "post"
    return "fan_out_reviewers"


def _route_after_fanout(state: ReviewGraphState) -> str:
    """Route directly to 'post' if per-run budget was exceeded, else 'aggregate'."""
    if state.get("status") == "budget_exceeded":
        return "post"
    return "aggregate"


def build_review_graph(
    checkpointer: BaseCheckpointSaver | None = None,
    *,
    node_overrides: dict[str, NodeFn] | None = None,
):
    """
    Build and compile the ReviewMesh LangGraph StateGraph.

    ``node_overrides`` allows tests to inject custom node implementations (e.g.
    simulating a mid-run crash after ``plan``) while keeping the exact graph
    topology and checkpointing behavior.
    """
    overrides = node_overrides or {}
    # pyrefly: ignore[bad-specialization]
    builder = StateGraph(ReviewGraphState)

    builder.add_node(
        "fetch_context", overrides.get("fetch_context") or fetch_context_node
    )
    builder.add_node("plan", overrides.get("plan") or plan_node)
    builder.add_node(
        "fan_out_reviewers",
        overrides.get("fan_out_reviewers") or fan_out_reviewers_node,
    )
    builder.add_node("aggregate", overrides.get("aggregate") or aggregate_node)
    builder.add_node("post", overrides.get("post") or post_node)

    builder.add_edge(START, "fetch_context")
    builder.add_edge("fetch_context", "plan")
    builder.add_conditional_edges(
        "plan",
        _route_after_plan,
        {"fan_out_reviewers": "fan_out_reviewers", "post": "post"},
    )
    builder.add_conditional_edges(
        "fan_out_reviewers",
        _route_after_fanout,
        {"aggregate": "aggregate", "post": "post"},
    )
    builder.add_edge("aggregate", "post")
    builder.add_edge("post", END)

    return builder.compile(checkpointer=checkpointer)
