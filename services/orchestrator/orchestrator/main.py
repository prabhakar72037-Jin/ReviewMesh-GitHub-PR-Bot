"""
Entrypoint for the ReviewMesh Orchestrator worker service.
"""

from __future__ import annotations

import asyncio
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import shared.metrics as shared_metrics  # noqa: F401
from langgraph.checkpoint.mysql.aio import AIOMySQLSaver
from prometheus_client import start_http_server
from redis.asyncio import Redis
from shared.db.migrate import ensure_database_migrated
from shared.db.session import close_engine, get_engine, init_engine
from shared.logging import configure_logging, get_logger
from shared.telemetry import configure_otel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from .config import OrchestratorSettings, get_settings
from .consumer import claimer_loop, consume_loop, ensure_consumer_group
from .graph import build_review_graph

logger = get_logger(__name__)


@asynccontextmanager
async def mysql_checkpointer(engine: AsyncEngine) -> AsyncIterator[AIOMySQLSaver]:
    """Initialize the saver once at a time across worker replicas."""
    async with engine.connect() as connection:
        await connection.execution_options(isolation_level="AUTOCOMMIT")
        raw = await connection.get_raw_connection()
        saver = AIOMySQLSaver(raw.driver_connection)
        lock = {"name": "reviewmesh.langgraph.setup"}
        if await connection.scalar(text("SELECT GET_LOCK(:name, 60)"), lock) != 1:
            raise TimeoutError("Timed out waiting for LangGraph checkpoint setup")
        try:
            await saver.setup()
        finally:
            await connection.execute(text("SELECT RELEASE_LOCK(:name)"), lock)
        yield saver


async def run_worker(settings: OrchestratorSettings | None = None) -> None:
    """Initialise DB, LangGraph AIOMySQLSaver, Redis, and run worker loops."""
    cfg = settings or get_settings()
    configure_logging(
        cfg.service_name,
        log_level=cfg.log_level,
        json_logs=cfg.json_logs,
    )
    configure_otel(cfg.service_name)
    start_http_server(8080)
    await ensure_database_migrated(cfg.database_url)
    init_engine(cfg.database_url)

    redis_client = Redis.from_url(cfg.redis_url, decode_responses=False)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            # Signal handlers via loop are not supported on Windows event loops.
            pass

    try:
        async with mysql_checkpointer(get_engine()) as checkpointer:
            graph = build_review_graph(checkpointer=checkpointer)

            await ensure_consumer_group(
                redis_client,
                stream_name=cfg.redis_stream_name,
                group_name=cfg.redis_consumer_group,
            )

            logger.info(
                "Orchestrator worker ready",
                consumer=cfg.consumer_name,
            )

            await asyncio.gather(
                consume_loop(redis_client, graph, cfg, stop_event),
                claimer_loop(redis_client, graph, cfg, stop_event),
            )
    finally:
        await redis_client.aclose()
        await close_engine()
        logger.info("Orchestrator worker stopped")


def main() -> None:
    """CLI entrypoint."""
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
