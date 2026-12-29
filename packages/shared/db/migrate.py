"""
Advisory-locked automatic Alembic schema migration runner for ReviewMesh.

Safe to invoke concurrently from multiple service replicas (Gateway, Orchestrator,
or a pre-start init Job): a MySQL session advisory lock ensures only one
process executes ``alembic upgrade head`` at a time.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from ..logging import get_logger

logger = get_logger(__name__)

_MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"


def _run_migrations_sync(database_url: str) -> None:
    url = make_url(database_url).set(drivername="mysql+pymysql")
    engine = create_engine(url, poolclass=NullPool, connect_args={"connect_timeout": 3})
    with engine.connect() as conn:
        lock = "reviewmesh.alembic"
        if conn.scalar(text("SELECT GET_LOCK(:lock, 60)"), {"lock": lock}) != 1:
            raise TimeoutError("Timed out waiting for the schema migration lock")
        try:
            cfg = Config()
            cfg.set_main_option("script_location", str(_MIGRATIONS_DIR))
            cfg.attributes["database_url"] = database_url
            command.upgrade(cfg, "head")
        finally:
            conn.execute(text("SELECT RELEASE_LOCK(:lock)"), {"lock": lock})


async def ensure_database_migrated(
    database_url: str, *, raise_on_error: bool = True
) -> bool:
    """
    Apply pending Alembic migrations up to ``head`` under a MySQL advisory lock.

    Returns ``True`` if migrations ran cleanly, or ``False`` when
    ``raise_on_error=False`` and the database is unreachable (e.g., offline unit tests).
    """
    try:
        await asyncio.to_thread(_run_migrations_sync, database_url)
        logger.info("MySQL schema migrations verified at head")
        return True
    except Exception as exc:
        if raise_on_error:
            raise
        logger.warning(
            "Skipped automatic schema migration on startup",
            error=str(exc),
        )
        return False
