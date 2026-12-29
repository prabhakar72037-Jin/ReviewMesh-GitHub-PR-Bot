from __future__ import annotations

from shared.constants import PROCESSING_STATUS_PENDING
from shared.db.models import Repository, WebhookDelivery
from sqlalchemy import insert, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


async def record_webhook_delivery(
    session: AsyncSession,
    *,
    delivery_id: str,
    event_type: str,
    payload_hash: str,
) -> bool:
    """
    Atomically insert a new webhook delivery record.

    Returns ``True`` if the row was inserted (first time seeing this
    ``delivery_id``), or ``False`` if a row with the same ``delivery_id``
    already exists (duplicate delivery).
    """
    try:
        async with session.begin_nested():
            await session.execute(
                insert(WebhookDelivery).values(
                    delivery_id=delivery_id,
                    event_type=event_type,
                    processing_status=PROCESSING_STATUS_PENDING,
                    payload_hash=payload_hash,
                )
            )
    except IntegrityError as exc:
        # Only the duplicate-key error indicates an already accepted delivery.
        if exc.orig and exc.orig.args and exc.orig.args[0] == 1062:
            return False
        raise
    return True


async def update_delivery_status(
    session: AsyncSession,
    *,
    delivery_id: str,
    processing_status: str,
) -> None:
    """Update ``processing_status`` for an existing ``webhook_deliveries`` row."""
    stmt = (
        update(WebhookDelivery)
        .where(WebhookDelivery.delivery_id == delivery_id)
        .values(processing_status=processing_status)
    )
    await session.execute(stmt)


async def is_repository_paused(
    session: AsyncSession,
    *,
    repository_id: int,
) -> bool:
    """Return True if the repository exists and has ``pause_state=True``."""
    stmt = select(Repository.pause_state).where(
        Repository.repository_id == repository_id
    )
    result = await session.execute(stmt)
    paused = result.scalar_one_or_none()
    return bool(paused)
