# coding=utf-8
"""``DigitalWorker.arun`` 对云端数字员工的执行前沙箱预检测试。

覆盖：
- skills 员工沙箱不可用 → 直接产出 ``DIGITAL_WORKER_UNAVAILABLE`` 错误终态，不发起远程执行；
- skills 员工预置恢复返回新 agent_url → 本地重建 AgentInfo（endpoint 更新）后继续正常执行；
- 非 skills 员工 → 跳过预检，行为不变。
"""

from __future__ import annotations

import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# 沙箱配置在模块导入期校验服务地址，测试不发起真实网络请求。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_K8S_HOST", "https://k8s.test")

from digital_worker.worker import DigitalWorker  # noqa: E402
from digital_worker.types import DigitalWorkerTerminalState  # noqa: E402
from schema.agent_info import AgentInfo  # noqa: E402
from sandbox_testkit import install_sandbox_configs


@pytest.fixture(autouse=True)
def _sandbox_configs(monkeypatch):
    """隔离部署配置，预检连通性由各用例的替身决定。"""
    install_sandbox_configs(monkeypatch)

_AGENT_URL = "http://sb-ep:7777/agents/claude-code-agent"
_AGENT_URL_NEW = "http://sb-ep-new:7777/agents/claude-code-agent"


def _agent_info(**overrides) -> AgentInfo:
    """构造最小可用 AgentInfo，可覆盖 worker_type/sandbox_id/skills 等字段。"""
    base = {
        "agent_id": "grp-worker",
        "name": "grp-worker",
        "version": "1.0",
        "endpoint": _AGENT_URL,
        "visible_scope": ["public"],
    }
    base.update(overrides)
    return AgentInfo(**base)


def _fake_run_events(*events):
    """把给定事件包成 stream_remote_run 的 async iterator 返回值。"""

    async def _agen():
        for ev in events:
            yield ev

    return _agen()


async def _arun(agent_info: AgentInfo, *, run_session_id=None, user_id=None):
    """以固定 step/指令驱动一次完整执行，收集全部产出项。"""
    return [
        item
        async for item in DigitalWorker(agent_info).arun(
            instruction="do it",
            step_id="step-1",
            run_session_id=run_session_id,
            user_id=user_id,
        )
    ]


class TestSandboxPreflight:
    @pytest.mark.asyncio
    async def test_skills_unavailable_yields_unavailable_terminal(self) -> None:
        """skills 员工沙箱不可用 → 首个 yield 为错误终态，不发起远程执行。"""
        agent_info = _agent_info(
            worker_type="skills", sandbox_id="sb-1", cli="claudecode"
        )
        wrapper = SimpleNamespace(ensure_available=AsyncMock(
            return_value=(False, "沙箱不存在 sandbox_id=sb-1", None),
        ))
        with (
            patch("digital_worker.worker._sandbox_wrapper", wrapper),
            patch(
                "digital_worker.worker.resolve_remote_target"
            ) as resolve_mock,
            patch(
                "digital_worker.worker.stream_remote_run"
            ) as stream_mock,
        ):
            items = await _arun(agent_info)

        wrapper.ensure_available.assert_awaited_once_with(
            sandbox_id="sb-1",
            digital_worker_id="grp-worker",
            skills=[],
            cli="claudecode",
        )
        resolve_mock.assert_not_called()
        stream_mock.assert_not_called()

        assert len(items) == 1
        terminal = items[0]
        assert isinstance(terminal, DigitalWorkerTerminalState)
        assert terminal.status == "error"
        # 显式归类 unavailable：直连/编排按 error_kind 产出统一人可读文案
        assert terminal.error_kind == "unavailable"
        assert "DIGITAL_WORKER_UNAVAILABLE" in (terminal.error_message or "")
        assert "grp-worker" in (terminal.error_message or "")

    @pytest.mark.asyncio
    async def test_skills_available_with_new_url_updates_endpoint_and_executes(self) -> None:
        """skills 员工预置恢复返回新 agent_url → endpoint 更新后继续正常执行。"""
        agent_info = _agent_info(worker_type="skills", sandbox_id="sb-1")
        wrapper = SimpleNamespace(ensure_available=AsyncMock(
            return_value=(True, "", _AGENT_URL_NEW),
        ))
        seen: dict = {}

        async def _capture_resolve(agent):
            # 捕获传入 resolve_remote_target 的 agent_info，验证 endpoint 已更新
            seen["agent"] = agent
            return SimpleNamespace(
                kind="agent",
                base_url=_AGENT_URL_NEW,
                remote_id="claude_code_agent",
            )

        with (
            patch("digital_worker.worker._sandbox_wrapper", wrapper),
            patch(
                "digital_worker.worker.resolve_remote_target",
                side_effect=_capture_resolve,
            ) as resolve_mock,
            patch(
                "digital_worker.worker.build_remote_runnable",
                return_value=MagicMock(),
            ),
            patch(
                "digital_worker.worker.stream_remote_run",
                return_value=_fake_run_events("ok-event"),
            ) as stream_mock,
        ):
            items = await _arun(agent_info, run_session_id="sess-1", user_id="user-1")

        wrapper.ensure_available.assert_awaited_once()
        # endpoint 以 model_copy 本地更新，不污染调用方传入的 agent_info 对象
        assert agent_info.endpoint == _AGENT_URL
        assert seen["agent"].endpoint == _AGENT_URL_NEW
        resolve_mock.assert_called_once()
        stream_mock.assert_called_once()
        assert items == ["ok-event"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("worker_type", ["", "default"])
    async def test_non_skills_skips_preflight(self, worker_type: str) -> None:
        """非 skills 员工跳过预检，走原执行路径（即使预检被调用也不影响）。"""
        agent_info = _agent_info(worker_type=worker_type, sandbox_id="sb-1")
        wrapper = SimpleNamespace(ensure_available=AsyncMock(
            return_value=(False, "不应被调用", None),
        ))
        with (
            patch("digital_worker.worker._sandbox_wrapper", wrapper),
            patch(
                "digital_worker.worker.resolve_remote_target",
                return_value=SimpleNamespace(kind="agent", base_url="http://x", remote_id="r"),
            ),
            patch(
                "digital_worker.worker.build_remote_runnable",
                return_value=MagicMock(),
            ),
            patch(
                "digital_worker.worker.stream_remote_run",
                return_value=_fake_run_events("ok-event"),
            ) as stream_mock,
        ):
            items = await _arun(agent_info)

        wrapper.ensure_available.assert_not_awaited()
        stream_mock.assert_called_once()
        assert items == ["ok-event"]


class TestEnsureSkillWorkerAvailableCli:
    """沙箱预检对 cli 的透传。"""

    @pytest.mark.asyncio
    async def test_ensure_skill_worker_available_passes_cli(self) -> None:
        """预检把 agent_info.cli 透传给 ensure_available，供预置恢复按 cli 启动。"""
        agent_info = _agent_info(
            worker_type="skills", sandbox_id="sb-1", cli="claudecode"
        )
        wrapper = MagicMock()
        wrapper.ensure_available = AsyncMock(return_value=(True, "", None))
        with (
            patch("digital_worker.worker._sandbox_wrapper", wrapper),
            patch(
                "digital_worker.worker.stream_remote_run",
                return_value=_fake_run_events("ok-event"),
            ),
        ):
            items = await _arun(agent_info)

        assert items == ["ok-event"]
        wrapper.ensure_available.assert_awaited_once_with(
            sandbox_id="sb-1",
            digital_worker_id="grp-worker",
            skills=[],
            cli="claudecode",
        )
