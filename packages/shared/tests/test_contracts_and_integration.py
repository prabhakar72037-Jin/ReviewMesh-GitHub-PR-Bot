"""
Pydantic schema contracts, tool service contracts, and Testcontainers MySQL/Redis
integration tests.
"""

from __future__ import annotations

import asyncio
import sys

import pytest
from analysis.app import RunAnalysisRequest, RunAnalysisResponse
from pydantic import ValidationError
from repo_reader.app import ReadFileRequest, ReadFileResponse
from shared.schemas import (
    AgentStatus,
    AgentTaskRequest,
    AgentTaskResponse,
    AgentType,
    Finding,
    RepoConfig,
    Severity,
)


def test_pydantic_schema_contracts() -> None:
    # extra="forbid" enforced on all shared contracts
    with pytest.raises(ValidationError):
        RepoConfig.model_validate({"version": 1, "unknown_key": True})

    # Finding line range and confidence validation
    with pytest.raises(ValidationError):
        Finding(
            agent=AgentType.logic,
            file="a.py",
            line_start=10,
            line_end=5,
            severity=Severity.medium,
            category="bug",
            confidence=0.5,
            title="Bad range",
            explanation="line_end < line_start",
        )

    req = AgentTaskRequest(
        repository_id=1,
        pull_request_number=2,
        agent=AgentType.security,
        head_sha="a" * 40,
        trace_id="trace-contract",
    )
    resp = AgentTaskResponse(
        task_id=req.task_id,
        agent=AgentType.security,
        status=AgentStatus.completed,
        findings=[],
    )
    assert resp.task_id == req.task_id


def test_tool_service_contracts() -> None:
    analysis_req = RunAnalysisRequest(
        analyzers=["semgrep", "bandit"],
        files={"app.py": "print(1)\n"},
    )
    assert analysis_req.analyzers == ["semgrep", "bandit"]
    analysis_resp = RunAnalysisResponse(
        findings=[], tool_statuses={"bandit": {"ok": True}}
    )
    assert analysis_resp.tool_statuses["bandit"]["ok"] is True

    reader_req = ReadFileRequest(repo="acme/app", ref="a" * 40, path=".reviewmesh.yml")
    reader_resp = ReadFileResponse(
        repo="acme/app", ref="a" * 40, path=".reviewmesh.yml", content=None
    )
    assert reader_req.path == reader_resp.path


@pytest.fixture(scope="module")
def event_loop_policy():
    if sys.platform == "win32":
        return asyncio.WindowsSelectorEventLoopPolicy()
    return asyncio.DefaultEventLoopPolicy()


@pytest.mark.asyncio
async def test_testcontainers_mysql_and_redis_integration() -> None:
    """
    Spin up real MySQL 8.4 and Redis 7 containers via Testcontainers to
    verify webhook idempotency + Redis Streams enqueueing end-to-end.
    """
    docker_mod = pytest.importorskip("docker")
    try:
        docker_mod.from_env().ping()
    except Exception:
        pytest.skip("Docker daemon not available for Testcontainers")

    from datetime import UTC, datetime

    from gateway.idempotency import record_webhook_delivery
    from gateway.queue import enqueue_webhook_event
    from langgraph.checkpoint.base import empty_checkpoint
    from orchestrator.main import mysql_checkpointer
    from redis.asyncio import Redis
    from shared.db.migrate import ensure_database_migrated
    from shared.db.models import ReviewRun
    from shared.db.repositories import ensure_installation_and_repository
    from sqlalchemy.ext.asyncio import (
        AsyncSession,
        async_sessionmaker,
        create_async_engine,
    )
    from testcontainers.mysql import MySqlContainer
    from testcontainers.redis import RedisContainer

    with (
        MySqlContainer("mysql:8.4", dialect="aiomysql") as mysql,
        RedisContainer("redis:7-alpine") as rc,
    ):
        db_url = mysql.get_connection_url()
        assert await ensure_database_migrated(db_url) is True
        engine = create_async_engine(db_url)

        session_factory = async_sessionmaker(
            engine, class_=AsyncSession, expire_on_commit=False
        )
        async with session_factory() as session:
            await ensure_installation_and_repository(
                session,
                repository_id=1,
                repository_name="a/b",
                installation_id=10,
            )
            first = await record_webhook_delivery(
                session,
                delivery_id="tc-delivery-1",
                event_type="pull_request",
                payload_hash="0" * 64,
            )
            second = await record_webhook_delivery(
                session,
                delivery_id="tc-delivery-1",
                event_type="pull_request",
                payload_hash="0" * 64,
            )
            await session.commit()

        assert first is True
        assert second is False

        async def receive_same_delivery():
            async with session_factory.begin() as session:
                return await record_webhook_delivery(
                    session,
                    delivery_id="concurrent",
                    event_type="pull_request",
                    payload_hash="1" * 64,
                )

        assert sorted(
            await asyncio.gather(receive_same_delivery(), receive_same_delivery())
        ) == [False, True]

        started = datetime.now(UTC)
        async with session_factory.begin() as session:
            run = ReviewRun(
                repository_id=1,
                pull_request_number=1,
                head_commit_sha="a" * 40,
                trigger="manual",
                trace_id="integration",
                started_at=started,
            )
            session.add(run)
        async with session_factory() as session:
            stored = await session.get(ReviewRun, run.id)
            assert stored is not None and stored.started_at == started

        from orchestrator.budgets import reserve_budget
        from orchestrator.config import OrchestratorSettings

        async def reserve():
            async with session_factory.begin() as session:
                return await reserve_budget(
                    session,
                    run.id,
                    1,
                    OrchestratorSettings(run_max_tokens=500, run_max_cost_usd=0.1),
                )

        assert sorted(await asyncio.gather(reserve(), reserve())) == [
            (0, 0.0),
            (500, 0.1),
        ]

        config = {"configurable": {"thread_id": "integration", "checkpoint_ns": ""}}
        checkpoint = empty_checkpoint()
        async with mysql_checkpointer(engine) as saver:
            await saver.aput(config, checkpoint, {}, {})
        async with mysql_checkpointer(engine) as saver:
            restored = await saver.aget(config)
            assert restored is not None and restored["id"] == checkpoint["id"]

        from typing import TypedDict

        from langgraph.graph import END, START, StateGraph

        class ProbeState(TypedDict):
            value: str

        builder = StateGraph(ProbeState)
        builder.add_node("change", lambda state: {"value": "saved"})
        builder.add_edge(START, "change")
        builder.add_edge("change", END)
        graph_config = {"configurable": {"thread_id": "binary-checkpoint-probe"}}
        async with mysql_checkpointer(engine) as saver:
            graph = builder.compile(checkpointer=saver)
            result = await graph.ainvoke({"value": "original"}, config=graph_config)
            assert result["value"] == "saved"
        async with mysql_checkpointer(engine) as saver:
            graph = builder.compile(checkpointer=saver)
            state = await graph.aget_state(graph_config)
            assert state.values["value"] == "saved"

        redis_host = rc.get_container_host_ip()
        redis_port = rc.get_exposed_port(6379)
        redis_client = Redis.from_url(f"redis://{redis_host}:{redis_port}/0")
        async with session_factory() as session:
            entry_id = await enqueue_webhook_event(
                redis_client,
                session=session,
                stream_name="reviewmesh:jobs",
                delivery_id="tc-delivery-1",
                event_type="pull_request",
                trace_id="tc-trace-1",
                payload={
                    "action": "opened",
                    "repository": {"id": 1, "full_name": "a/b"},
                },
            )
        assert entry_id
        assert await redis_client.xlen("reviewmesh:jobs") == 1
        await redis_client.aclose()
        await engine.dispose()
