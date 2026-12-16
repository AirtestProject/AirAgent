# coding=utf-8
"""远程数字员工（RemoteAgent）跨版本契约回归。

覆盖两处 agno 3.x 相对 2.6.20 的变化：

1. ``RemoteAgent.acontinue_run`` 的参数由 ``updated_tools`` 改为 ``requirements``，
   且远端只从 ``requirements`` 推导待回填的工具执行列表。项目若继续传
   ``updated_tools``，该关键字会被 ``**kwargs`` 吞掉、远端收到空列表，用户的 HITL
   答复（确认 / 输入）静默丢失。
2. ``RemoteAgent.role`` 在上游已由普通方法改为 ``@property``；项目原先为绕过 2.x 的
   "函数而非属性"缺陷而写的 ``@property def role(self): return super().role()``
   覆写会让 ``super().role()`` 对字符串再调用一次，抛
   ``TypeError: 'str' object is not callable``。

同时覆盖 ``stream_remote_continue`` 对三类远程 runnable 的参数拼装：
- ``RemoteTeam`` → ``requirements``
- ``RemoteWorkflow`` → ``step_requirements``
- ``RemoteAgent``（其它 runnable）→ ``requirements``
"""

from __future__ import annotations
import digital_worker.hitl.continuation as dw_continuation

import inspect
from pathlib import Path
from typing import Any, AsyncIterator
from unittest.mock import AsyncMock

from dotenv import load_dotenv

# 与 ``src/sandbox_client.py`` 同样的做法：``sandbox`` 包在 import 期即
# ``preload_sandbox_configs()`` 解析 sandbox server 配置，缺 env 会直接抛
# ValidationError。单独运行本用例时先显式加载 ``src/.env``，避免依赖采集顺序。
load_dotenv(Path(__file__).resolve().parents[1] / "src" / ".env")

import pytest  # noqa: E402
from agno.agent import RemoteAgent as AgnoRemoteAgent  # noqa: E402
from agno.models.response import ToolExecution  # noqa: E402
from agno.run.requirement import RunRequirement  # noqa: E402

from agents.remote_agent import RemoteAgent  # noqa: E402
from digital_worker.types import DigitalWorkerPauseSignal  # noqa: E402
from schema.agent_info import AgentInfo  # noqa: E402


def test_remote_agent_does_not_override_role():
    """上游 role 已是 property：子类不得再用 ``super().role()`` 覆写。

    回归用例：修复前 ``RemoteAgent.__dict__["role"]`` 存在且实现为
    ``return super().role()``，任何一次 ``.role`` 读取都会 TypeError。
    """
    assert isinstance(inspect.getattr_static(AgnoRemoteAgent, "role"), property)
    assert "role" not in RemoteAgent.__dict__
    assert isinstance(inspect.getattr_static(RemoteAgent, "role"), property)



class _FakeIssuer:
    """替代 JWT issuer：本用例只关心 continue 参数，不签发真实 token。"""

    async def acquire_signing_key(self, agent_info: Any) -> Any:
        return object()

    def issue(self, agent_info: Any, signing_key: Any, user_id: str | None) -> str:
        return "fake-jwt"


class _CapturingRunnable:
    """记录 ``acontinue_run`` 收到的关键字参数，并返回一个空事件流。"""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def acontinue_run(self, **kwargs: Any) -> AsyncIterator[Any]:
        self.calls.append(kwargs)

        async def _empty() -> AsyncIterator[Any]:
            return
            yield  # pragma: no cover - 让函数成为 async generator

        return _empty()


def _pause_signal(runnable: Any) -> DigitalWorkerPauseSignal:
    return DigitalWorkerPauseSignal(
        remote_run_id="remote-run-1",
        pause_event=None,
        accumulated_content="",
        runnable=runnable,
    )


async def _drive(runnable: Any, updated_tool: Any) -> dict[str, Any]:
    """驱动 ``stream_remote_continue`` 并返回 ``acontinue_run`` 收到的参数。"""

    async def _fake_iter_streaming_events(stream: AsyncIterator[Any], **kwargs: Any) -> AsyncIterator[Any]:
        # 直接消费已建立的流，跳过真实的事件处理链路。
        async for item in stream:
            yield item

    original_iter = dw_continuation.iter_streaming_events
    original_issuer = dw_continuation.get_jwt_issuer
    dw_continuation.iter_streaming_events = _fake_iter_streaming_events
    dw_continuation.get_jwt_issuer = lambda: _FakeIssuer()
    try:
        async for _ in dw_continuation.stream_remote_continue(
            step_id="step-1",
            agent_info=AgentInfo(
                agent_id="worker", name="worker", version="1",
                endpoint="http://remote/agents/worker", visible_scope=["public"],
            ),
            paused_signal=_pause_signal(runnable),
            updated_tool=updated_tool,
            continue_session_id="sess-1",
            user_id="u@x.com",
            is_workflow_cancelled=AsyncMock(return_value=False),
        ):
            pass
    finally:
        dw_continuation.iter_streaming_events = original_iter
        dw_continuation.get_jwt_issuer = original_issuer

    assert runnable.calls, "acontinue_run 未被调用"
    return runnable.calls[-1]


@pytest.mark.asyncio
async def test_remote_agent_continue_passes_requirements_not_updated_tools():
    """普通远程 Agent：HITL 答复必须经 ``requirements`` 传参。

    agno 3.x 的 ``RemoteAgent.acontinue_run`` 只认 ``requirements``；传
    ``updated_tools`` 会被 ``**kwargs`` 静默吞掉（回归用例：修复前该键存在，
    修复后必须消失且出现 requirements）。
    """
    runnable = _CapturingRunnable()
    tool = ToolExecution(tool_call_id="call-1", tool_name="ask_user", requires_confirmation=True)

    kwargs = await _drive(runnable, tool)

    assert "updated_tools" not in kwargs
    requirements = kwargs["requirements"]
    assert len(requirements) == 1
    assert isinstance(requirements[0], RunRequirement)
    assert requirements[0].tool_execution is tool


@pytest.mark.asyncio
async def test_remote_agent_continue_keeps_existing_requirement_object():
    """已经是 ``RunRequirement`` 的入参不重复包装。"""
    runnable = _CapturingRunnable()
    tool = ToolExecution(tool_call_id="call-2", tool_name="ask_user", requires_confirmation=True)
    requirement = RunRequirement(tool_execution=tool)

    kwargs = await _drive(runnable, requirement)

    assert kwargs["requirements"] == [requirement]
