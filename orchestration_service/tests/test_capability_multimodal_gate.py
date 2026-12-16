"""多模态工具的移除、恢复和守卫测试。"""

import os
import sys
from types import SimpleNamespace

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

os.environ.setdefault("SANDBOX_SERVER", "http://localhost:1")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://localhost:1")

import pytest  # noqa: E402
from agno.exceptions import AgentRunException  # noqa: E402

from agents.capabilities import (  # noqa: E402
    CAPABILITY_FEATURE_KEY,
    REJECTION_PREFIX,
    capability_guard,
)


@pytest.fixture(scope="module")
def agent():
    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    return LoopOrchestrationAgent(db=None, id="main-agent")


def _subagent_function(agent):
    """取主 Agent 上挂载的多模态工具 Function。"""
    for tool in agent.tools:
        if getattr(tool, "name", None) != "SubagentTools":
            continue
        for getter_name in ("get_functions", "get_async_functions"):
            getter = getattr(tool, getter_name, None)
            if not callable(getter):
                continue
            mapping = getter() or {}
            if "call_multimodal_subagent" in mapping:
                return mapping["call_multimodal_subagent"]
    raise AssertionError("call_multimodal_subagent 应已挂载到主 Agent")


class TestMultimodalDisabled:
    def test_guard_rejects_before_any_side_effect(self):
        """禁用时调用入口即被拒绝：不预取图片、不构建/运行子 Agent、无计费。"""
        run_context = SimpleNamespace(
            session_state={CAPABILITY_FEATURE_KEY: {"multimodal": False}}
        )
        fc = SimpleNamespace(function=SimpleNamespace(name="call_multimodal_subagent"))
        with pytest.raises(AgentRunException) as exc_info:
            capability_guard(run_context=run_context, fc=fc)
        message = str(exc_info.value)
        assert REJECTION_PREFIX in message
        assert "call_multimodal_subagent" in message

    def test_tool_removed_and_restored_with_identical_schema(self, agent):
        """关闭时移除工具，恢复时使用原 schema。"""
        fresh_dict = _subagent_function(
            type(agent)(db=None, id="main-agent-fresh")
        ).to_dict()
        enabled_dict = _subagent_function(agent).to_dict()
        assert enabled_dict == fresh_dict

        agent._apply_capability_tools({"hitl": True, "multimodal": False})
        assert all(tool.name != "SubagentTools" for tool in agent.tools)

        # 恢复开启状态装配后依旧逐字相同
        agent._apply_capability_tools({"hitl": True, "multimodal": True})
        assert _subagent_function(agent).to_dict() == fresh_dict


class TestMultimodalEnabled:
    def test_default_and_explicit_true_not_intercepted(self):
        """缺省 / 显式 true 时入口不拦截（行为与引入开关前一致）。"""
        for state in (
            {CAPABILITY_FEATURE_KEY: {}},
            {CAPABILITY_FEATURE_KEY: {"multimodal": True}},
            {CAPABILITY_FEATURE_KEY: {"multimodal": True, "hitl": False}},
        ):
            run_context = SimpleNamespace(session_state=state)
            fc = SimpleNamespace(
                function=SimpleNamespace(name="call_multimodal_subagent")
            )
            # 不抛异常即未拦截
            capability_guard(run_context=run_context, fc=fc)
