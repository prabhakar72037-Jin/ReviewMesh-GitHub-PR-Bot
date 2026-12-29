"""
Redis Streams producer for publishing validated GitHub webhook jobs.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

from redis.asyncio import Redis
from shared.db.models import WebhookOutbox
from shared.db.session import get_async_session
from shared.logging import get_logger
from shared.telemetry import inject_traceparent
from sqlalchemy import delete, insert, select
from sqlalchemy.ext.asyncio import AsyncSession


async def enqueue_webhook_event(
    redis_client: Redis,
    *,
    stream_name: str,
    delivery_id: str,
    event_type: str,
    trace_id: str,
    payload: dict[str, Any],
    session: AsyncSession | None = None,
) -> str:
    """
    Publish a validated webhook job onto the configured Redis Stream.

    Returns the generated Redis Stream entry ID.
    """
    action = payload.get("action")
    installation = payload.get("installation") or {}
    repository = payload.get("repository") or {}
    pull_request = payload.get("pull_request") or {}
    issue = payload.get("issue") or {}
    head = pull_request.get("head") or {}

    installation_id = installation.get("id")
    repository_id = repository.get("id")
    repo = repository.get("full_name")
    pr_number = pull_request.get("number") or issue.get("number")
    head_sha = head.get("sha")

    job_payload: dict[str, Any] = {
        "delivery_id": delivery_id,
        "installation_id": installation_id,
        "repo": repo,
        "repository_id": repository_id,
        "pr_number": pr_number,
        "head_sha": head_sha,
        "trace_id": trace_id,
        "event_type": event_type,
        "action": action,
        "command": payload.get("_command"),
        "command_arg": payload.get("_command_arg"),
        "payload": payload,
    }

    stream_fields = inject_traceparent(
        {
            "delivery_id": delivery_id,
            "installation_id": "" if installation_id is None else str(installation_id),
            "repo": repo or "",
            "pr_number": "" if pr_number is None else str(pr_number),
            "head_sha": head_sha or "",
            "trace_id": trace_id,
            "event_type": event_type,
            "data": json.dumps(job_payload, separators=(",", ":")),
        }
    )

    if session is not None:
        await session.execute(
            insert(WebhookOutbox).values(delivery_id=delivery_id, fields=stream_fields)
        )
        await session.commit()
        return await dispatch(
            session, redis_client, stream_name, delivery_id, stream_fields
        )
    entry_id: bytes | str = await redis_client.xadd(
        name=stream_name,
        fields=stream_fields,
    )
    if isinstance(entry_id, bytes):
        return entry_id.decode("utf-8")
    return entry_id


async def dispatch(session, redis_client, stream, delivery_id, fields) -> str:
    # Deletion is committed only after XADD. A crash can republish the same
    # delivery; the worker serializes and resumes by durable delivery identity.
    claim = await session.execute(
        delete(WebhookOutbox).where(WebhookOutbox.delivery_id == delivery_id)
    )
    if claim.rowcount == 0:
        return ""
    entry = await redis_client.xadd(name=stream, fields=fields)
    await session.commit()
    return entry.decode() if isinstance(entry, bytes) else str(entry)


async def relay_outbox(redis_client, stream):
    while True:
        try:
            async with get_async_session() as session:
                job = (
                    await session.execute(
                        select(WebhookOutbox).limit(1).with_for_update(skip_locked=True)
                    )
                ).scalar_one_or_none()
                if job is not None:
                    await dispatch(
                        session, redis_client, stream, job.delivery_id, job.fields
                    )
                    continue
        except Exception as exc:
            get_logger(__name__).warning(
                "Outbox relay will retry", error=type(exc).__name__
            )
        await asyncio.sleep(2)
