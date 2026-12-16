"""主 Agent 能力开关装配的接线测试（守卫挂载、构造期硬失败、工具顺序）。"""

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

os.environ.setdefault("SANDBOX_SERVER", "http://localhost:1")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://localhost:1")

import pytest  # noqa: E402

from agents.capabilities import capability_guard  # noqa: E402


@pytest.fixture
def main_agent():
    """每个用例独立构造主 Agent，避免运行期工具装配污染后续断言。"""
    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    return LoopOrchestrationAgent(db=None, id="main-agent")


def _function_by_name(toolkit, name):
    """从工具集的 functions ∪ async_functions 中按名取 Function。"""
    for getter_name in ("get_functions", "get_async_functions"):
        getter = getattr(toolkit, getter_name, None)
        if callable(getter):
            mapping = getter() or {}
            if name in mapping:
                return mapping[name]
    return None


class TestGuardWiring:
    def test_all_controlled_tools_have_guard(self, main_agent):
        """受控工具保留既有能力开关守卫。"""
        from agents.capabilities import CAPABILITIES

        mounted_controlled = []
        for tool in main_agent.tools:
            for getter_name in ("get_functions", "get_async_functions"):
                getter = getattr(tool, getter_name, None)
                if not callable(getter):
                    continue
                for name, function in (getter() or {}).items():
                    if any(name in cap.tools for cap in CAPABILITIES.values()):
                        mounted_controlled.append((name, function))
        assert mounted_controlled, "受控工具应已挂载"
        for name, function in mounted_controlled:
            assert function.pre_hook is capability_guard, name

    def test_uncontrolled_tools_have_no_execution_guard(self, main_agent):
        """非能力工具不强制意图识别。"""
        function = _function_by_name(main_agent.tools[0], "task_update_plan_tool")
        if function is not None:
            assert function.pre_hook is None


class TestGuardInstallFailure:
    def test_install_failure_fails_construction(self, monkeypatch):
        """模拟取不到 Function（getter 抛异常）→ 构造期硬失败，禁止降级为日志。"""
        from tools.subagent_tools import SubagentTools

        def _broken_get_async_functions(self):
            raise RuntimeError("simulated function lookup failure")

        monkeypatch.setattr(
            SubagentTools, "get_async_functions", _broken_get_async_functions
        )
        from agents.loop_orchestration_agent import LoopOrchestrationAgent

        with pytest.raises(RuntimeError, match="装备能力守卫失败"):
            LoopOrchestrationAgent(db=None, id="main-agent")

    def test_missing_guard_fails_construction(self, monkeypatch):
        """受控工具挂载了但守卫未装备（模拟注册表反查失效）→ 构造期硬失败。"""
        import agents.loop_orchestration_agent as agent_mod

        # 让安装期把所有工具都当成"非受控"（不装备守卫），挂载校验应发现
        # 受控工具缺守卫并以构造失败暴露。
        monkeypatch.setattr(agent_mod, "capability_of_tool", lambda name: None)

        with pytest.raises(RuntimeError, match="装备能力守卫失败"):
            agent_mod.LoopOrchestrationAgent(db=None, id="main-agent")
