# coding=utf-8
"""数字员工 RunError 事件的终态回填与直连/编排文案一致性测试。

覆盖（对应 runtime._extract_remote_error_text / worker 单目标执行 /
proxy 直连终态转换三处改动）：
- ``iter_runnable_events`` 在 RunError/TeamRunError/WorkflowError 终态回填
  ``error_message``（Agent/Team 取 content、Workflow 取 error、结构化 content
  优先取 error/text 字段），error 终态归类 worker_error；
- 事件流提前结束的 error 终态（无错误事件）不回填 error_message：run 已启动
  归类 stream_interrupt（数字员工离线/断流），完全无事件归类 empty_stream；
- ``DigitalWorker.arun`` 只启动解析出的唯一目标，业务错误终态（含文本里的 "404"）
  不重启、不切换类型；目标类型解析不到时直接产出 config_error 终态；
- 直连路径 ``_build_direct_terminal_output`` 对已归类终态产出 describe_error 的
  "原因 + 建议"统一文案（含 error_message 为空的 stream_interrupt / empty_stream
  场景），与编排路径一致；未归类时退回原文。
"""
from __future__ import annotations

import os

# 沙箱环境变量：import digital_worker 执行层模块期 pydantic 校验需要。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from agno.agent import RemoteAgent

from digital_worker.events import extract_remote_error_text as _extract_remote_error_text
from digital_worker.types import DigitalWorkerTerminalState
from digital_worker.worker import DigitalWorker
from schema.agent_info import AgentInfo


def _agent_info() -> AgentInfo:
    return AgentInfo(
        agent_id="dw-err",
        name="报表助手",
        version="1",
        endpoint="http://dw.example.com",
        visible_scope=["public"],
    )


def _ev(name: str, **kw: Any) -> MagicMock:
    """构造最小可用远程事件（与 stream_reconnect 测试的 _ev 同型）。"""
    ev = MagicMock()
    ev.event = name
    ev.run_id = kw.pop("run_id", "r-err")
    ev.content = kw.pop("content", "")
    ev.reasoning_content = kw.pop("reasoning_content", "")
    ev.is_paused = False
    ev.metrics = kw.pop("metrics", None)
    ev.tool = kw.pop("tool", None)
    ev.error = kw.pop("error", None)
    ev.additional_input = kw.pop("additional_input", None)
    return ev


async def _drive_iter(events: list[Any]) -> list[Any]:
    """以给定事件流驱动 ``iter_runnable_events``，返回全部产出项。"""
    from streaming_helpers import drive_stream

    agent_info = _agent_info()
    runnable = RemoteAgent(base_url="http://host", agent_id="dw-err")

    async def _stream():
        for ev in events:
            yield ev

    items: list[Any] = []
    async for item in drive_stream(
        step_id="s1",
        agent_info=agent_info,
        runnable=runnable,
        stream=_stream(),
        session_state=None,
        run_session_id="sess",
        user_id="u",
        instruction="hi",
    ):
        items.append(item)
    return items


# ---------------------------------------------------------------------------
# runtime：RunError 终态回填 error_message
# ---------------------------------------------------------------------------


class TestRunErrorTerminalBackfill:
    @pytest.mark.asyncio
    async def test_run_error_event_fills_error_message(self) -> None:
        """Agent RunError（content 承载错误文本）→ error 终态带 error_message。"""
        items = await _drive_iter([_ev("RunError", content="远端模型调用失败")])
        terminal = [i for i in items if isinstance(i, DigitalWorkerTerminalState)][-1]
        assert terminal.status == "error"
        assert terminal.error_kind == "worker_error"
        assert terminal.error_message == "远端模型调用失败"

    @pytest.mark.asyncio
    async def test_error_attr_event_fills_error_message(self) -> None:
        """Workflow 型错误事件（error 字段承载文本）也能提取。"""
        items = await _drive_iter([_ev("RunError", content="", error="workflow 执行失败")])
        terminal = [i for i in items if isinstance(i, DigitalWorkerTerminalState)][-1]
        assert terminal.error_message == "workflow 执行失败"

    @pytest.mark.asyncio
    async def test_midstream_stream_end_classified_stream_interrupt(self) -> None:
        """run 已启动（事件带 run_id、有部分内容）但无完成/错误事件即结束
        （数字员工离线、事件流被干净关闭）→ 不回填 error_message，归类 stream_interrupt。"""
        items = await _drive_iter([_ev("RunContent", content="部分内容")])
        terminal = [i for i in items if isinstance(i, DigitalWorkerTerminalState)][-1]
        assert terminal.status == "error"
        assert terminal.error_kind == "stream_interrupt"
        assert terminal.error_message is None

    @pytest.mark.asyncio
    async def test_empty_stream_keeps_empty_stream_kind(self) -> None:
        """完全无事件即结束（run 未启动）→ 不回填，归类 empty_stream。"""
        items = await _drive_iter([])
        terminal = [i for i in items if isinstance(i, DigitalWorkerTerminalState)][-1]
        assert terminal.status == "error"
        assert terminal.error_kind == "empty_stream"
        assert terminal.error_message is None

    def test_helper_extraction_order(self) -> None:
        """结构化 content 的 error/text 字段优先于 error 属性。"""
        ev = _ev("RunError", content={"error": "结构化错误"}, error="属性错误")
        assert _extract_remote_error_text(ev) == "结构化错误"
        ev2 = _ev("RunError", content={"text": "文本错误"})
        assert _extract_remote_error_text(ev2) == "文本错误"
        # 无可用文本 → None（保持既有兜底行为）
        assert _extract_remote_error_text(_ev("RunError", content="")) is None
        assert _extract_remote_error_text(None) is None


# ---------------------------------------------------------------------------
# worker：单目标执行（RunError 文本含 404 也不重启、不切换类型）
# ---------------------------------------------------------------------------


def _fake_stream_results(terminals: list[DigitalWorkerTerminalState]):
    """构造替换 ``stream_remote_run`` 的 fake：第 n 次调用产出第 n 个终态。"""
    calls = {"n": 0}

    def _factory(**_kwargs: Any):
        calls["n"] += 1
        terminal = terminals[calls["n"] - 1]

        async def _agen():
            yield terminal

        return _agen()

    return _factory, calls


class TestSingleTargetExecution:
    @pytest.mark.asyncio
    async def test_run_error_with_404_text_does_not_restart(self) -> None:
        """last_event 非空 = 远端已启动 run，错误文本恰含 404 也不重启。"""
        run_error_event = _ev("RunError", content="session not found (404)")
        terminal = DigitalWorkerTerminalState(
            status="error",
            last_event=run_error_event,
            last_event_name="RunError",
            error_kind="worker_error",
            error_message="session not found (404)",
        )
        fake, calls = _fake_stream_results([terminal])
        with (
            patch(
                "digital_worker.worker.resolve_remote_target",
                new=AsyncMock(return_value=SimpleNamespace(kind="agent")),
            ),
            patch(
                "digital_worker.worker.build_remote_runnable",
                return_value=MagicMock(),
            ),
            patch("digital_worker.worker.stream_remote_run", new=fake),
        ):
            items = [
                item
                async for item in DigitalWorker(_agent_info()).arun(
                    instruction="hi",
                    step_id="s1",
                    run_session_id="sess",
                    user_id="u",
                )
            ]
        assert calls["n"] == 1
        assert items[-1] is terminal

    @pytest.mark.asyncio
    async def test_unresolved_target_yields_config_error(self) -> None:
        """目标类型解析不到时不启动 run，直接产出配置错误终态。"""
        started = False

        async def fake(**kwargs):
            nonlocal started
            started = True
            yield DigitalWorkerTerminalState(status="completed")

        with (
            patch(
                "digital_worker.worker.resolve_remote_target",
                new=AsyncMock(return_value=None),
            ),
            patch("digital_worker.worker.stream_remote_run", new=fake),
        ):
            items = [
                item
                async for item in DigitalWorker(_agent_info()).arun(
                    instruction="hi",
                    step_id="s1",
                    run_session_id="sess",
                    user_id="u",
                )
            ]
        assert started is False
        assert len(items) == 1
        assert items[0].status == "error"
        assert items[0].error_kind == "config_error"
        assert "DIGITAL_WORKER_TARGET_UNRESOLVED" in items[0].error_message


# ---------------------------------------------------------------------------
# 直连路径：worker_error 终态产出统一文案（与编排 describe_error 一致）
# ---------------------------------------------------------------------------


class TestDirectTerminalFriendlyMessage:
    def _proxy(self):
        from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent

        proxy = DigitalWorkerProxyAgent.__new__(DigitalWorkerProxyAgent)
        proxy.id = "proxy-agent"
        proxy.name = "数字员工代理"
        return proxy

    def _task_context(self):
        from schema.task import TaskContext, InputPart

        return TaskContext(
            trace_id="trace_1",
            request_id="req_1",
            session_id="sess_1",
            user_id="proj_user@example.com",
            inputs=[InputPart(type="text", text="执行任务")],
        )

    def _build(self, terminal: DigitalWorkerTerminalState):
        return self._proxy()._build_direct_terminal_output(
            terminal=terminal,
            agent_info=_agent_info(),
            instruction="执行任务",
            task_context=self._task_context(),
        )

    def test_worker_error_terminal_uses_describe_error(self) -> None:
        """RunError 终态（error_message 已由 runtime 回填）→ 原因 + 建议统一文案。"""
        terminal = DigitalWorkerTerminalState(
            status="error",
            error_kind="worker_error",
            error_message="远端模型调用失败",
        )
        output = self._build(terminal)
        content = str(output.content)
        assert "任务执行失败" in content
        # describe_error(WORKER_ERROR) 的原因与建议，原始错误文本作 detail 注入
        assert "执行过程中出错" in content
        assert "远端模型调用失败" in content
        assert "建议" in content

    def test_classified_terminal_without_message_uses_describe_error(self) -> None:
        """已归类但 error_message 为空的终态（数字员工离线断流）：不得退化为
        泛化"任务执行失败"，须按 error_kind 产出"原因 + 建议"统一文案。"""
        terminal = DigitalWorkerTerminalState(
            status="error", error_kind="stream_interrupt", remote_run_id="r-1"
        )
        output = self._build(terminal)
        content = str(output.content)
        assert "任务执行失败" in content
        # describe_error(STREAM_INTERRUPT)：运行中断 + 重复执行警示
        assert "连接中断" in content
        assert "建议" in content

    def test_unavailable_terminal_uses_describe_error(self) -> None:
        """skills 预检不可用终态（worker 已归类 unavailable）→ 统一"不可用"文案。"""
        terminal = DigitalWorkerTerminalState(
            status="error",
            error_kind="unavailable",
            error_message="DIGITAL_WORKER_UNAVAILABLE: 数字员工 dw-err 沙箱进程已死亡",
        )
        output = self._build(terminal)
        content = str(output.content)
        assert "当前不可用" in content
        assert "建议" in content

    def test_unclassified_terminal_falls_back_to_raw_message(self) -> None:
        """error_kind 为空的旧构造终态：退回原始 error_message，不加描述包装。"""
        terminal = DigitalWorkerTerminalState(
            status="error", error_message="failed to resolve agno remote target"
        )
        output = self._build(terminal)
        content = str(output.content)
        assert "failed to resolve agno remote target" in content
        assert "建议" not in content
