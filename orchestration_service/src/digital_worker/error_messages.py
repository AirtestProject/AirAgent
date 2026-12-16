# coding=utf-8
"""数字员工执行错误的人类可读文案模块。

把 ``digital_worker.recovery.ErrorKind`` 映射为"人可读的错误原因 + 简明应对方案"，
供直连（``digital_worker_proxy_agent``）与编排（``tools.task_tools``）两条路径统一
透传给调用方，避免各自维护文案导致漂移。文案面向用户，不暴露内部堆栈；原始异常
以 ``detail`` 注入兜底，保证不流失定位信息。

设计考量：
- 文案集中在单一模块（本模块），两条路径共用同一 ``describe_error``，保证一致性。
- 对每个 ``ErrorKind``（含 ``OTHER`` 兜底）都返回非空可读文案，MUST NOT 出现空文案。
- 只依赖 ``recovery.ErrorKind``，单向依赖，无循环 import。
"""

from __future__ import annotations

from typing import Any

from digital_worker.recovery import ErrorKind


# ---------------------------------------------------------------------------
# 内部辅助
# ---------------------------------------------------------------------------


def _agent_label(agent_info: Any) -> str:
    """提取数字员工的用户可见名称（name 优先，回退 agent_id，再无则为兜底文案）。"""
    if agent_info is None:
        return "该数字员工"
    return (
        getattr(agent_info, "name", None)
        or getattr(agent_info, "agent_id", None)
        or "该数字员工"
    )


def _endpoint_text(agent_info: Any) -> str:
    """提取 endpoint 用于拼装定位信息；空则返回空串。"""
    if agent_info is None:
        return ""
    endpoint = str(getattr(agent_info, "endpoint", "") or "")
    return f"(endpoint={endpoint})" if endpoint else ""


def _detail_suffix(detail: Any) -> str:
    """把 detail（原始异常或文本）规整为适合附在原因末尾的后缀。

    对 ``httpx.HTTPStatusError`` 额外提取状态码，让用户区分 4xx（配置/鉴权）与
    5xx（远端异常）；其余情况用异常文本或字符串原文。
    """
    if detail is None:
        return ""
    if isinstance(detail, BaseException):
        response = getattr(detail, "response", None)
        status_code = getattr(response, "status_code", None) if response is not None else None
        text = str(detail).strip()
        code_part = f"(HTTP {status_code})" if status_code else ""
        return f"：{code_part} {text}".strip("： ") if (code_part or text) else ""
    text = str(detail).strip()
    return f"：{text}" if text else ""


# ---------------------------------------------------------------------------
# 每类错误的原因与建议
# ---------------------------------------------------------------------------

# 建议：面向用户的应对方案，不含技术细节堆栈。
_SUGGESTIONS: dict[ErrorKind, str] = {
    ErrorKind.CONNECT_ERROR: "请确认数字员工地址正确且服务可用后重试。",
    ErrorKind.CONNECT_TIMEOUT: "请检查网络连接或稍后重试；若持续超时，请联系数字员工负责人。",
    ErrorKind.READ_TIMEOUT: "数字员工可能已卡死，请重新发起或联系其负责人处理。",
    ErrorKind.STREAM_INTERRUPT: "远程可能已开始执行，重试可能产生重复结果；请确认执行状态后再决定是否重试。",
    ErrorKind.HTTP_4XX: "请检查数字员工配置（鉴权/参数）或联系其负责人。",
    ErrorKind.CONFIG_ERROR: "请检查数字员工地址是否包含 agent/team/workflow 类型段，或确认远端已注册该员工后重试。",
    ErrorKind.HTTP_429: "请求过于频繁，请稍后重试或降低调用频率。",
    ErrorKind.HTTP_5XX: "远端可能已接受任务，重试可能重复执行；请先确认执行状态，必要时联系其负责人。",
    ErrorKind.WORKER_ERROR: "数字员工执行过程中出错，请根据下方详情修正任务或联系其负责人处理。",
    ErrorKind.EMPTY_STREAM: "数字员工未产出任何结果，请确认任务输入正确或联系其负责人。",
    ErrorKind.UNAVAILABLE: "数字员工当前不可用，请稍后重试或联系其负责人。",
    ErrorKind.CANCELLED: "任务已被取消，如有需要可重新发起。",
    ErrorKind.OTHER: "数字员工执行失败，请稍后重试或联系数字员工负责人。",
}


def _reason(kind: ErrorKind, label: str, endpoint: str, detail_suffix: str) -> str:
    """构造某类错误的"原因"描述。"""
    name_part = f"『{label}』"
    ep_part = f" {endpoint}" if endpoint else ""
    reasons: dict[ErrorKind, str] = {
        ErrorKind.CONNECT_ERROR: f"无法连接到数字员工{name_part}{ep_part}，请求未送达远端{detail_suffix}",
        ErrorKind.CONNECT_TIMEOUT: f"连接数字员工{name_part}{ep_part}超时，网络或服务可能不稳定{detail_suffix}",
        ErrorKind.READ_TIMEOUT: f"数字员工{name_part}{ep_part}长时间未返回运行事件，可能已卡死{detail_suffix}",
        ErrorKind.STREAM_INTERRUPT: f"数字员工{name_part}{ep_part}运行过程中连接中断，远端可能已执行到一半{detail_suffix}",
        ErrorKind.HTTP_4XX: f"调用数字员工{name_part}{ep_part}失败，请求被服务端拒绝{detail_suffix}",
        ErrorKind.CONFIG_ERROR: f"数字员工{name_part}{ep_part}的远端类型配置无法解析{detail_suffix}",
        ErrorKind.HTTP_429: f"数字员工{name_part}{ep_part}触发限流{detail_suffix}",
        ErrorKind.HTTP_5XX: f"数字员工{name_part}{ep_part}服务端异常{detail_suffix}",
        ErrorKind.WORKER_ERROR: f"数字员工{name_part}{ep_part}执行过程中出错{detail_suffix}",
        ErrorKind.EMPTY_STREAM: f"数字员工{name_part}{ep_part}未返回任何输出结果{detail_suffix}",
        ErrorKind.UNAVAILABLE: f"数字员工{name_part}{ep_part}当前不可用{detail_suffix}",
        ErrorKind.CANCELLED: f"数字员工{name_part}{ep_part}的任务已被取消{detail_suffix}",
        ErrorKind.OTHER: f"数字员工{name_part}{ep_part}执行失败{detail_suffix}",
    }
    return reasons.get(kind, reasons[ErrorKind.OTHER])


# ---------------------------------------------------------------------------
# 对外 API
# ---------------------------------------------------------------------------


def suggest_action(kind: ErrorKind | str) -> str:
    """返回某类错误的简明应对方案（不含原因）。"""
    kind = ErrorKind(kind) if not isinstance(kind, ErrorKind) else kind
    return _SUGGESTIONS.get(kind, _SUGGESTIONS[ErrorKind.OTHER])


def describe_error(
    kind: ErrorKind | str,
    *,
    agent_info: Any = None,
    detail: Any = None,
) -> str:
    """构造某类错误的人可读说明：一句原因 + 一句建议。

    Args:
        kind: ``ErrorKind``（或其字符串值）。
        agent_info: ``AgentInfo``，用于注入名称 / endpoint 定位信息；为 None 时用
            通用称谓语。
        detail: 原始异常或文本，作为原因兜底注入定位信息；可为 None。

    Returns:
        str: 非空的人可读错误说明，格式为"<原因>\n建议：<建议>"。
    """
    kind = ErrorKind(kind) if not isinstance(kind, ErrorKind) else kind
    label = _agent_label(agent_info)
    endpoint = _endpoint_text(agent_info)
    detail_suffix = _detail_suffix(detail)
    reason = _reason(kind, label, endpoint, detail_suffix)
    suggestion = suggest_action(kind)
    return f"{reason}\n建议：{suggestion}"
