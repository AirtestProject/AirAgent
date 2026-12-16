# coding=utf-8
"""主 Agent 能力开关机制层。

## 概述

主 Agent 支持按会话开关部分能力。开关契约见 ``CAPABILITY_FEATURE_KEY``：
``session_state["_feature"]``，形如 ``{"hitl": false, "multimodal": false}``，
缺省或未提供某 key 时该能力视为开启（默认全开，不改变既有会话行为）。

本模块承载能力注册表、状态解析、工具守卫（``capability_guard``）与判定日志。
主 Agent 按生效状态装配 Toolkit，关闭能力时工具及其说明一并移除，守卫保留兜底。

## 依赖约束

仅依赖标准库与 agno 类型，**不得** import 主 Agent 模块或 workflow
（保持无环依赖，便于将来其它 Agent 路径复用）。

## agno 版本耦合点（agno 2.6.20，升级时复核）

- pre_hook 按**参数名**注入（``tools/function.py:840-853``）：签名含
  ``run_context`` / ``fc`` 才会拿到对应对象；``fc`` 是 ``FunctionCall``，
  ``fc.function.name`` 即工具名。
- pre_hook 中仅 ``AgentRunException`` / ``RunCancelledException`` 会上抛，
  其它异常被静默吞掉并**继续执行工具函数**（``tools/function.py:854-862``），
  因此守卫内部任何异常都必须转为 ``AgentRunException``（fail-closed）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agno.exceptions import AgentRunException
from agno.tools import Toolkit
from agno.tools.function import Function
from agno.utils.log import log_debug, log_warning

# ── 能力开关契约 ──

# 会话态中承载能力开关的键（会话级持久键，随 session_state 落库）。
CAPABILITY_FEATURE_KEY = "_feature"

# 能力关闭导致的拒绝文案固定前缀：使"按需求关闭能力导致的拒绝"可与
# "工具真实失败"区分，并可在监控口径中排除。
REJECTION_PREFIX = "[能力已禁用]"

# ── 能力注册表 ──


@dataclass(frozen=True)
class Capability:
    """单个能力的登记项（能力开关生效的唯一依据）。

    Attributes:
        key: 能力 key（小写），对应 ``_feature`` 中的键名。
        tools: 受控工具名集合。
    """

    key: str
    tools: frozenset[str]


CAPABILITIES: dict[str, Capability] = {
    "hitl": Capability(
        key="hitl",
        tools=frozenset({"get_user_input", "ask_user"}),
    ),
    "multimodal": Capability(
        key="multimodal",
        tools=frozenset({"call_multimodal_subagent"}),
    ),
}

# 受控工具名 → 能力 key 的反向索引（判定入口复用）。
_TOOL_TO_CAPABILITY: dict[str, str] = {
    tool_name: capability.key
    for capability in CAPABILITIES.values()
    for tool_name in capability.tools
}


def capability_of_tool(tool_name: str) -> Capability | None:
    """按工具名反查其所属能力。

    Args:
        tool_name: 工具名。

    Returns:
        Capability | None: 登记在注册表中的能力；未登记工具返回 None。
    """
    capability_key = _TOOL_TO_CAPABILITY.get(tool_name)
    if capability_key is None:
        return None
    return CAPABILITIES[capability_key]


def tool_names(tool: Any) -> set[str]:
    """按框架支持的工具形态提取模型实际可调用的函数名，供能力过滤按函数名判定。"""
    if isinstance(tool, Toolkit):
        return set(tool.get_functions()) | set(tool.get_async_functions())
    if isinstance(tool, Function):
        return {tool.name}
    if callable(tool):
        return {tool.__name__}
    if isinstance(tool, dict):
        name = tool.get("function", tool).get("name")
        return {name} if name else set()
    raise TypeError("不支持的工具类型")


# ── 状态解析 ──


def normalize_feature_state(raw: Any) -> dict[str, bool]:
    """规范化 ``_feature`` 原始取值（脏值降级 + 默认全开）。

    规范化结果只包含**合法登记且取值为布尔**的 key；缺失的 key 一律由消费方
    按"默认开启"处理（``dict.get(key, True)``）。任何脏值都不抛异常、不让
    请求失败，只忽略对应项并记 WARNING。

    Args:
        raw: ``_feature`` 的原始取值（可能为 None / 非 dict / 含脏项的 dict）。

    Returns:
        dict[str, bool]: 能力 key 到布尔取值的映射（只含合法项）。
    """
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        log_warning(
            f"能力开关 {CAPABILITY_FEATURE_KEY} 不是对象（得到 "
            f"{type(raw).__name__}），忽略全部开关并按默认开启处理"
        )
        return {}
    normalized: dict[str, bool] = {}
    for key, value in raw.items():
        if key not in CAPABILITIES:
            log_warning(f"能力开关包含未登记的能力 key `{key}`，忽略该键")
            continue
        if not isinstance(value, bool):
            log_warning(
                f"能力开关 `{key}` 取值不是布尔（得到 {type(value).__name__}），"
                "忽略该键并按默认开启处理"
            )
            continue
        normalized[key] = value
    return normalized


def resolve_effective_state(visible: Any, run_params: Any) -> dict[str, bool]:
    """合并"本轮可见值"与"本轮请求参数值"，得到本轮生效状态。

    合并语义与 agno 会话态合并一致（run 参数优先；agno ``agent/_storage.py``
    的深合并）：逐 key 合并，请求参数中的合法取值覆盖可见值。请求参数中的
    脏项经 ``normalize_feature_state`` 丢弃后不产生覆盖——该能力沿用可见值
    （即"忽略该脏项、按默认或继承规则生效"）。

    Args:
        visible: 本轮可见的 ``_feature``（如预读的会话持久值）。
        run_params: 本轮请求参数携带的 ``_feature``。

    Returns:
        dict[str, bool]: 本轮生效状态（只含合法项，缺失 key 默认开启）。
    """
    effective = normalize_feature_state(visible)
    effective.update(normalize_feature_state(run_params))
    return effective


def is_tool_allowed(tool_name: str, session_state: Any) -> bool:
    """判定某工具在当前会话态下是否允许调用。

    未登记工具恒为允许（注册表是能力开关生效的唯一依据）。会话态缺失或未
    写入 ``_feature`` 时抛 ``CapabilityStateError``——对守卫而言这等价于
    fail-closed 拒绝（状态不可判定时不得默认放行）。

    Args:
        tool_name: 待判定的工具名。
        session_state: 运行期会话态（须已由主 Agent 每轮回写 ``_feature``）。

    Returns:
        bool: 允许调用返回 True；对应能力关闭返回 False。

    Raises:
        CapabilityStateError: 会话态缺失或未包含 ``_feature``（状态不可判定）。
    """
    capability = capability_of_tool(tool_name)
    if capability is None:
        return True
    if not isinstance(session_state, dict) or CAPABILITY_FEATURE_KEY not in session_state:
        raise CapabilityStateError(
            f"会话态缺失或未包含 {CAPABILITY_FEATURE_KEY}，无法判定能力状态"
        )
    state = normalize_feature_state(session_state[CAPABILITY_FEATURE_KEY])
    return state.get(capability.key, True)


class CapabilityStateError(Exception):
    """能力生效状态无法判定（由守卫转换为 fail-closed 拒绝）。"""


# ── 工具守卫（唯一的模块级 pre_hook）──


def rejection_reason(tool_name: str) -> str:
    """构造能力关闭导致的拒绝原因（固定前缀，供监控口径区分）。

    Args:
        tool_name: 被拒绝的工具名。

    Returns:
        str: 带固定前缀的拒绝原因文本。
    """
    return (
        f"{REJECTION_PREFIX} 工具 `{tool_name}` 已被会话能力开关禁用，"
        "本轮不允许调用，请改用其它能力完成任务。"
    )


def capability_guard(*, run_context: Any = None, fc: Any = None) -> None:
    """受控工具的统一 pre_hook：在工具执行前按当轮生效状态硬拦截。

    三条硬约束（见模块 docstring 的 agno 耦合点）：
    1. 模块级函数、按参数名接收 ``run_context`` / ``fc``，不捕获任何
       toolkit/agent 实例（框架每请求深拷贝 Function）；
    2. 只能抛 ``AgentRunException``——任何内部异常（含取工具名失败）都转换为
       拒绝，否则会被框架静默吞掉并继续执行工具（fail-open）；
    3. fail-closed：``run_context`` / ``session_state`` 缺失或状态无法判定时
       一律拒绝，不默认放行。

    Args:
        run_context: agno 运行上下文（框架按参数名注入）。
        fc: agno ``FunctionCall`` 对象（框架按参数名注入），工具名取自
            ``fc.function.name``。
    """
    try:
        tool_name = fc.function.name
        session_state = getattr(run_context, "session_state", None)
        if run_context is None or session_state is None:
            raise CapabilityStateError("缺少运行期上下文（run_context/session_state）")
        if not is_tool_allowed(tool_name, session_state):
            raise AgentRunException(rejection_reason(tool_name))
    except AgentRunException:
        raise
    except Exception as exc:  # noqa: BLE001
        # fail-closed：任何意外异常（如 fc 结构不符合预期）都转换为拒绝。
        raise AgentRunException(
            f"{REJECTION_PREFIX} 无法判定能力状态：{exc}"
        ) from exc


# ── 判定日志辅助 ──


def log_capability_decision(
    *,
    capability: str,
    tool: str | None,
    session_id: str | None,
    run_id: str | None,
    previous: bool,
    current: bool,
    source: str,
    action: str,
) -> None:
    """记录一次能力判定（结构化字段；变化记 WARNING，未变化记 DEBUG）。

    字段足以事后判定同一会话并发 run 的交叉覆盖（last-writer-wins 语义下
    依靠 previous/current/source 留痕）。

    Args:
        capability: 能力 key。
        tool: 相关受控工具名（能力级判定时可多个，取其一或为 None）。
        session_id: 会话标识。
        run_id: 运行标识。
        previous: 上一轮取值。
        current: 本轮取值。
        source: 判定来源（请求参数 / 会话态 / 默认）。
        action: 本轮装配动作（移除工具 / 注入指引 / 追加声明 / 无）。
    """
    fields = (
        f"capability={capability}",
        f"tool={tool}",
        f"session_id={session_id}",
        f"run_id={run_id}",
        f"previous={previous}",
        f"current={current}",
        f"source={source}",
        f"action={action}",
    )
    message = "能力开关判定: " + " ".join(fields)
    if previous != current:
        log_warning(message)
    else:
        log_debug(message)
