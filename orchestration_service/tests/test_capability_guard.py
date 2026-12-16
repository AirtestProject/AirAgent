"""能力守卫 ``capability_guard`` 的单元级测试（守卫本身，不含 Agent 装配）。

覆盖：
- 禁用时抛 ``AgentRunException`` 且原因含固定前缀 ``REJECTION_PREFIX``；
- fail-closed：``run_context=None`` / ``session_state=None`` / 未盖章会话态 → 拒绝；
- 守卫内部异常（如 ``fc`` 属性访问报错）→ 转换为 ``AgentRunException`` 而非裸异常；
- 开启（含缺省）时不拦截；
- 移除型能力工具的兜底拒绝（工具本应被移除却仍被调用）。
"""

import os
import sys
from types import SimpleNamespace

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402
from agno.exceptions import AgentRunException  # noqa: E402

from agents.capabilities import (  # noqa: E402
    CAPABILITY_FEATURE_KEY,
    REJECTION_PREFIX,
    capability_guard,
    rejection_reason,
)


def _fc(tool_name: str) -> SimpleNamespace:
    """构造最小 FunctionCall 替身（守卫只读 ``fc.function.name``）。"""
    return SimpleNamespace(function=SimpleNamespace(name=tool_name))


def _run_context(feature) -> SimpleNamespace:
    """构造最小 RunContext 替身（守卫只读 ``session_state``）。"""
    if feature is _UNSET:
        return SimpleNamespace(session_state={})
    return SimpleNamespace(session_state={CAPABILITY_FEATURE_KEY: feature})


# 哨兵：区分"空 _feature"与"完全未提供"
_UNSET = object()


class TestCapabilityGuard:
    def test_disabled_tool_rejected_with_prefix(self):
        ctx = SimpleNamespace(session_state={CAPABILITY_FEATURE_KEY: {"multimodal": False}})
        with pytest.raises(AgentRunException) as exc_info:
            capability_guard(run_context=ctx, fc=_fc("call_multimodal_subagent"))
        assert REJECTION_PREFIX in str(exc_info.value)

    def test_enabled_tool_passes(self):
        ctx = SimpleNamespace(session_state={CAPABILITY_FEATURE_KEY: {"multimodal": False}})
        # hitl 工具默认开启 → 不拦截
        capability_guard(run_context=ctx, fc=_fc("get_user_input"))

    def test_default_open_passes(self):
        ctx = SimpleNamespace(session_state={CAPABILITY_FEATURE_KEY: {}})
        capability_guard(run_context=ctx, fc=_fc("call_multimodal_subagent"))

    def test_unregistered_tool_passes(self):
        ctx = SimpleNamespace(session_state={CAPABILITY_FEATURE_KEY: {"multimodal": False}})
        capability_guard(run_context=ctx, fc=_fc("task_execute_tool"))

    # ── fail-closed ──

    def test_missing_run_context_rejected(self):
        with pytest.raises(AgentRunException) as exc_info:
            capability_guard(run_context=None, fc=_fc("call_multimodal_subagent"))
        assert REJECTION_PREFIX in str(exc_info.value)

    def test_missing_session_state_rejected(self):
        ctx = SimpleNamespace(session_state=None)
        with pytest.raises(AgentRunException) as exc_info:
            capability_guard(run_context=ctx, fc=_fc("call_multimodal_subagent"))
        assert REJECTION_PREFIX in str(exc_info.value)

    def test_unstamped_session_state_rejected(self):
        """会话态未写入 _feature（未经过每轮解析盖章）→ 状态不可判定 → 拒绝。"""
        ctx = SimpleNamespace(session_state={})
        with pytest.raises(AgentRunException) as exc_info:
            capability_guard(run_context=ctx, fc=_fc("call_multimodal_subagent"))
        assert REJECTION_PREFIX in str(exc_info.value)

    # ── 内部异常转换（防 fail-open）──

    def test_broken_fc_converted_to_rejection(self):
        """fc 属性访问报错时，异常必须转换为 AgentRunException 而非裸异常。"""

        class _BrokenFunction:
            @property
            def name(self):
                raise RuntimeError("boom")

        class _BrokenFc:
            @property
            def function(self):
                return _BrokenFunction()

        ctx = SimpleNamespace(session_state={CAPABILITY_FEATURE_KEY: {}})
        with pytest.raises(AgentRunException) as exc_info:
            capability_guard(run_context=ctx, fc=_BrokenFc())
        assert REJECTION_PREFIX in str(exc_info.value)

    def test_no_bare_exception_escapes(self):
        """除 AgentRunException 外不得有其它异常逃出守卫。"""
        with pytest.raises(AgentRunException):
            # fc=None 触发属性访问异常 → 必须转换为拒绝
            capability_guard(run_context=None, fc=None)

    # ── 移除型能力的兜底 ──

    def test_removed_route_tool_rejected_when_still_mounted(self):
        """hitl 关闭但工具因缺陷仍被调用时，守卫必须兜底拒绝。"""
        ctx = SimpleNamespace(session_state={CAPABILITY_FEATURE_KEY: {"hitl": False}})
        with pytest.raises(AgentRunException) as exc_info:
            capability_guard(run_context=ctx, fc=_fc("get_user_input"))
        assert REJECTION_PREFIX in str(exc_info.value)

    # ── 拒绝文案前缀稳定 ──

    def test_rejection_reason_prefix_stable(self):
        reason = rejection_reason("call_multimodal_subagent")
        assert reason.startswith(REJECTION_PREFIX)
        assert "call_multimodal_subagent" in reason
