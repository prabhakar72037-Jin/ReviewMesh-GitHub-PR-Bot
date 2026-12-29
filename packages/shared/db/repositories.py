"""
Idempotent MySQL registration helpers for GitHub installations & repositories.
"""

from __future__ import annotations

from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.ext.asyncio import AsyncSession

from .models import Installation, Repository


async def ensure_installation_and_repository(
    session: AsyncSession,
    *,
    repository_id: int,
    repository_name: str,
    installation_id: int | None = None,
    account_name: str | None = None,
) -> int:
    """
    Ensure ``installations`` and ``repositories`` rows exist for a webhook/job.

    Uses MySQL ``INSERT ... ON DUPLICATE KEY UPDATE`` so concurrent webhooks
    never fail with duplicate-key or foreign-key violations when creating
    ``review_runs``. Returns the resolved ``installation_id``.
    """
    resolved_repo_name = (repository_name or f"unknown/{repository_id}")[:512]
    resolved_account = (
        account_name
        or (
            resolved_repo_name.split("/", 1)[0]
            if "/" in resolved_repo_name
            else "unknown"
        )
    )[:255]

    resolved_inst_id = (
        installation_id
        if isinstance(installation_id, int) and not isinstance(installation_id, bool)
        else 0
    )

    await session.execute(
        mysql_insert(Installation)
        .values(
            installation_id=resolved_inst_id,
            account_name=resolved_account,
            status="active",
        )
        .on_duplicate_key_update(installation_id=resolved_inst_id)
    )
    await session.execute(
        mysql_insert(Repository)
        .values(
            repository_id=repository_id,
            installation_id=resolved_inst_id,
            repository_name=resolved_repo_name,
        )
        .on_duplicate_key_update(repository_id=repository_id)
    )
    return resolved_inst_id
