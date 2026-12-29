"""Isolated service boundaries for offline workflow tests."""

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import pytest


@pytest.fixture
def offline_lock(monkeypatch):
    @asynccontextmanager
    async def lock(delivery):
        yield True

    monkeypatch.setattr("orchestrator.consumer.delivery_lock", lock)


@pytest.fixture
def offline_workflow(monkeypatch):
    from orchestrator import graph

    @asynccontextmanager
    async def session():
        yield AsyncMock()

    monkeypatch.setattr(graph, "get_async_session", session)
    monkeypatch.setattr(graph, "reserve_budget", AsyncMock(return_value=(32000, 0.50)))
    monkeypatch.setattr(
        graph, "record_run_usage_and_check_daily_cap", AsyncMock(return_value=None)
    )
    github = MagicMock()
    github.pull_refs = AsyncMock(return_value=("b" * 40, "a" * 40))
    github.get_pull_request_files = AsyncMock(return_value=[])
    github.create_pull_request_review = AsyncMock(
        return_value={"posted": True, "comment_ids": []}
    )
    monkeypatch.setattr(graph, "get_github_client", lambda: github)
    monkeypatch.setattr(graph, "persist_publication", AsyncMock())
