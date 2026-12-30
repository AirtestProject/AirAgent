# coding=utf-8
"""会话标题 Agent 的配置、状态和长度边界测试。"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from agno.run.base import RunStatus

import agents.session_summary as session_summary


class _FakeAgent:
    """返回固定 RunOutput 的标题 Agent 替身。"""

    def __init__(self, result: object) -> None:
        self.result = result

    async def arun(self, *args, **kwargs):
        return self.result


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "generator, kwargs",
    [
        (
            session_summary.generate_session_title,
            {"assistant_response": "已完成", "session_id": "session-1"},
        ),
        (
            session_summary.generate_temporary_session_title,
            {"session_id": "session-1"},
        ),
    ],
)
async def test_title_generation_ignores_non_completed_run(
    monkeypatch: pytest.MonkeyPatch, generator, kwargs,
) -> None:
    """Agno 的错误结果即使带有 content，也不能被当作标题返回。"""
    result = SimpleNamespace(status=RunStatus.error, content="provider error payload")
    monkeypatch.setattr(
        session_summary, "build_session_title_agent", lambda: _FakeAgent(result),
    )
    monkeypatch.setattr(session_summary, "record_title_usage", AsyncMock())

    title = await generator("用户请求", **kwargs)

    assert title is None


def test_normalize_session_title_truncates_database_bound() -> None:
    """异常长的模型输出被限制在 ChatSession.title 的字段长度内。"""
    title = session_summary._normalize_session_title("标题" * 200)

    assert title is not None
    assert len(title) == 255


@pytest.mark.asyncio
async def test_completed_title_generation_truncates_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """成功状态的超长标题也不能越过保存接口的长度边界。"""
    result = SimpleNamespace(status=RunStatus.completed, content="a" * 300)
    monkeypatch.setattr(
        session_summary, "build_session_title_agent", lambda: _FakeAgent(result),
    )
    monkeypatch.setattr(session_summary, "record_title_usage", AsyncMock())

    title = await session_summary.generate_temporary_session_title("用户请求")

    assert title == "a" * 255


def test_title_agent_builds_a_fresh_model_instance() -> None:
    """每次创建标题 Agent 都获得独立模型实例。"""
    first = session_summary.build_session_title_agent().model
    second = session_summary.build_session_title_agent().model

    assert first is not second
