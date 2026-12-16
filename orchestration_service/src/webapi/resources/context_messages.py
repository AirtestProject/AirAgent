# coding=utf-8
"""用户干预上下文消息端点资源（``/agent/context-messages/*``）。

本端点承载"用户在模型运行中提交的干预（steer）"：后端按会话排队，消费一次即出队。
正文的事实源在后端而不在 mailbox，故由模型层在流式响应的安全点上经本资源回源拉取。
"""

from __future__ import annotations

from typing import Any

import httpx
from agno.utils.log import log_warning

from webapi.transport import WebPlatformTransport

# 消费端点：GET 一次即消费掉该会话当前全部待处理干预（consume-once 由后端保证）
CONSUME_ENDPOINT = "/agent/context-messages/consume"

# 拉取正文的超时预算。本端点由模型层在流式响应的安全点上同步调用，回源耗时直接变成模型
# 循环上可见的停顿；默认预算（connect 3s / read 10s）在平台不可达时会把一次停顿放大到
# liveness 探针窗口的量级（收紧 connect 的同一动机见 ``WebPlatformTransport.timeout``），
# 故单独收紧到 2s。取值与端点迁入传输层之前一致，不改变调用方的等待上界。
_CONSUME_TIMEOUT = httpx.Timeout(2.0)


class ContextMessagesResource:
    """用户干预上下文消息端点（``/agent/context-messages/*``）。"""

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def consume(
        self, *, session_id: str, run_id: str, agent_id: str
    ) -> list[str]:
        """拉取并消费该会话待处理的用户干预正文（consume-once）。

        一次成功调用即视为消费掉当前全部干预，同一批不会再次返回；因此**形状不符的响应
        也已经被消费掉了**，正文取不到时必须告警（见 :func:`_content_texts`），否则表现为
        "消息被消费了但模型没看到"。

        ``retry=False`` 是刻意的例外（GET 默认会重试）：consume-once 语义下"响应丢失"
        无法靠重放找回——第二次调用只会拿到空数组，干预就此静默丢失；而且传输层退避从 5s
        起，远超本端点 2s 的预算，重试会直接把模型循环拖住。真正的中继重试由调用方在下一个
        安全点重新认领时发起（见 ``agent_mailbox.sources.fetch_steer_messages``）。

        Args:
            session_id: 会话标识（主 Agent 场景已去掉 ``:loop`` 后缀）。
            run_id: 发起本次回源的 run 标识（后端按它与 ``agent_id`` 判定消费归属）。
            agent_id: 消费方标识（主 Agent 为 ``main-agent``，数字员工为各自 agent_id）。

        Returns:
            list[str]: 用户干预原文（按后端返回顺序，已剔除空内容）。

        Raises:
            httpx.HTTPStatusError: 平台返回非 2xx（由 ``raise_for_status`` 抛出，交由调用方
                按"拉取失败"处理，不要在这里吞掉）。
        """
        async with self._transport.request(
            CONSUME_ENDPOINT,
            "GET",
            params={
                "session_id": session_id,
                "run_id": run_id,
                "agent_id": agent_id,
            },
            retry=False,
            timeout=_CONSUME_TIMEOUT,
        ) as response:
            response.raise_for_status()
            payload = response.json()
        return _content_texts(payload)


def _content_texts(payload: Any) -> list[str]:
    """按端点契约从响应载荷中取出非空的 ``content`` 文本。

    契约是 ``[{"content": "..."}]``。形状不符（不是数组 / 元素不是对象 / ``content`` 为空）
    时只记告警并跳过该条目：消费已经发生，此时抛错只会让调用方误以为"没消费、可重试"。

    Args:
        payload: 已解码的响应载荷。

    Returns:
        list[str]: 可注入的干预原文；载荷整体形状不符时为空列表。
    """
    if not isinstance(payload, list):
        log_warning(
            "QA 平台响应形状不符：endpoint=%s 期望 list，实际 %s；expect [{'content': ...}]",
            CONSUME_ENDPOINT,
            type(payload).__name__,
        )
        return []
    texts = [
        str(item.get("content") or "") for item in payload if isinstance(item, dict)
    ]
    kept = [text for text in texts if text]
    if len(kept) != len(payload):
        log_warning(
            "QA 平台响应含无法注入的条目（非对象或 content 为空），已丢弃："
            "endpoint=%s dropped=%d expect [{'content': ...}]",
            CONSUME_ENDPOINT,
            len(payload) - len(kept),
        )
    return kept
