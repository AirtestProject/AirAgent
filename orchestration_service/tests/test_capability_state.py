"""能力开关状态解析的单元测试（agents/capabilities.py）。

覆盖：
- 缺省全开（未提供 / None / 空 dict）；
- 显式关闭单个能力；
- 未登记 key 忽略、非 dict / 非 bool 脏值降级不抛异常；
- 生效状态深合并优先级（请求参数优先，脏项不覆盖）；
- 未登记工具判定为允许；登记工具按状态判定；状态不可判定抛错。
"""

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402

from agents.capabilities import (  # noqa: E402
    CAPABILITY_FEATURE_KEY,
    CapabilityStateError,
    is_tool_allowed,
    normalize_feature_state,
    resolve_effective_state,
)


class TestNormalizeFeatureState:
    """脏值降级与默认全开。"""

    def test_none_means_all_open(self):
        """未提供开关时规范化结果为空（消费方按默认开启处理）。"""
        assert normalize_feature_state(None) == {}

    def test_empty_dict_means_all_open(self):
        assert normalize_feature_state({}) == {}

    def test_explicit_disable_single_capability(self):
        assert normalize_feature_state({"hitl": False}) == {"hitl": False}

    def test_unknown_key_ignored(self):
        """未登记能力 key 忽略，不影响其它能力。"""
        raw = {"hitl": False, "unknown_cap": False}
        assert normalize_feature_state(raw) == {"hitl": False}

    def test_non_dict_degrades_to_empty(self):
        """非 dict（如字符串、列表、数字）降级为空，不抛异常。"""
        assert normalize_feature_state("false") == {}
        assert normalize_feature_state([False]) == {}
        assert normalize_feature_state(0) == {}

    def test_non_bool_value_ignored(self):
        """取值非 bool 的键忽略（该能力回落默认开启）。"""
        assert normalize_feature_state({"hitl": "false"}) == {}
        assert normalize_feature_state({"multimodal": 0}) == {}
        assert normalize_feature_state({"multimodal": None}) == {}

    def test_valid_values_kept(self):
        raw = {"hitl": False, "multimodal": True}
        assert normalize_feature_state(raw) == raw


class TestResolveEffectiveState:
    """深合并优先级：请求参数优先，脏项不覆盖可见值。"""

    def test_run_params_override_visible(self):
        visible = {"hitl": False}
        run_params = {"hitl": True}
        assert resolve_effective_state(visible, run_params) == {"hitl": True}

    def test_visible_survives_when_run_params_missing_key(self):
        visible = {"hitl": False, "multimodal": True}
        run_params = {"multimodal": False}
        assert resolve_effective_state(visible, run_params) == {
            "hitl": False,
            "multimodal": False,
        }

    def test_dirty_run_param_does_not_override_visible(self):
        """请求参数中的脏项被忽略，该能力沿用可见值（继承）。"""
        visible = {"hitl": False}
        run_params = {"hitl": "false"}
        assert resolve_effective_state(visible, run_params) == {"hitl": False}

    def test_both_missing_means_all_open(self):
        assert resolve_effective_state(None, None) == {}

    def test_dirty_visible_does_not_mask_valid_run_param(self):
        visible = {"hitl": "false"}
        run_params = {"hitl": False}
        assert resolve_effective_state(visible, run_params) == {"hitl": False}


class TestIsToolAllowed:
    """判定入口：未登记恒允许；登记工具按状态；状态不可判定抛错。"""

    def test_unregistered_tool_always_allowed(self):
        assert is_tool_allowed("task_execute_tool", {CAPABILITY_FEATURE_KEY: {"hitl": False}})
        assert is_tool_allowed("task_execute_tool", None) is True

    def test_registered_tool_disabled(self):
        state = {CAPABILITY_FEATURE_KEY: {"multimodal": False}}
        assert is_tool_allowed("call_multimodal_subagent", state) is False

    def test_registered_tool_enabled(self):
        state = {CAPABILITY_FEATURE_KEY: {"multimodal": False}}
        # hitl 工具未在开关中提及 → 默认开启
        assert is_tool_allowed("get_user_input", state) is True
        assert is_tool_allowed("ask_user", state) is True

    def test_missing_feature_key_raises(self):
        """会话态未写入 _feature（未盖章）→ 状态不可判定。"""
        with pytest.raises(CapabilityStateError):
            is_tool_allowed("call_multimodal_subagent", {})

    def test_none_session_state_raises(self):
        with pytest.raises(CapabilityStateError):
            is_tool_allowed("call_multimodal_subagent", None)

    def test_non_dict_session_state_raises(self):
        with pytest.raises(CapabilityStateError):
            is_tool_allowed("call_multimodal_subagent", "nope")

    def test_dirty_feature_value_degrades_to_open(self):
        """_feature 存在但取值脏 → 降级默认开启（不抛异常）。"""
        state = {CAPABILITY_FEATURE_KEY: "garbage"}
        assert is_tool_allowed("call_multimodal_subagent", state) is True
