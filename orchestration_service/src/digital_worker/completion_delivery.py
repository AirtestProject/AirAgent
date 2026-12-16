# coding=utf-8
"""完成事件正文的交付判定：完成稿是否带来了流式通道里没有的业务正文。

agno 只把 ``RunContent`` / ``TeamRunContent`` 增量捕获进主 Agent 的 tool result，
目标完成事件的 ``content`` 会被丢弃。远端可能只在完成事件里给出最终正文，或在
完成事件里给出修订后的正文（例如员工自己的后处理删除了私有标记）。runtime 需要
把"完成稿是否超出已流式正文"告诉上游，由上游决定是否附加结果摘要。

判定只比较**已经过记忆反馈门面保护的业务正文**：本次内部报告块在流与完成稿两侧
都已被摘除，因此这里既不按"声明是否相同"代替正文比较，也不使用员工私有的输出
变换（STATUS 等）作为等价证明。显式空串是真实的完成快照，不是"无快照"，必须
参与比较：空串与已流式正文不同时仍属于完成修订。

实现方案取舍：runtime 已超过 3000 行，把比较规则内联进去会继续扩大巨型模块且难以
单测；故集中在本模块，runtime 只做一次窄调用。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable


@dataclass(frozen=True)
class CompletionAssessment:
    """目标完成事件的权威正文与交付判定。

    Attributes:
        text: 归一化后的完成正文；显式空串保留为 ``""``。
        may_exceed_streamed: 完成正文是否不等于任何已流式通道的正文。为真时上游
            需要把完成结果摘要附加给主 Agent，避免工具文本缺稿或停留在旧稿。
    """

    text: str
    may_exceed_streamed: bool


def assess_completion_content(
    content: Any,
    *,
    streamed: str,
    accumulated: str,
    normalize: Callable[[Any], str] | None = None,
) -> CompletionAssessment | None:
    """判定一个目标完成事件的正文是否需要补发摘要。

    完成事件没有 ``content``（``None``）时返回 ``None``：这是"无完成快照"，
    不代表完成正文为空，调用方应保持已有状态由真实终态收口。显式空串则返回
    ``text=""`` 并照常比较。

    Args:
        content: 完成事件的原始 ``content``（可能是结构化输出）。
        streamed: 本轮已流式透传的正文拼接（已由门面保护）。
        accumulated: 已实际交付的正文基线（已由门面保护），通常是暂停前已交付的
            内容加本轮 ``streamed``。调用方必须传**真实交付**的拼接，不能传已被
            上一次完成稿覆盖过的累计值；否则相同修订稿重放会被误判成已交付。
        normalize: 非字符串内容转文本的函数（与 ``RunContent`` 源头同一套
            序列化规则）；缺省退化为 ``str``。

    Returns:
        CompletionAssessment | None: 完成稿正文判定；无快照时为 ``None``。
    """
    if content is None:
        return None
    if isinstance(content, str):
        text = content
    elif normalize is not None:
        text = normalize(content)
    else:
        text = str(content)
    # 只做逐字正文比较：相同即已由流式通道交付，不同（含空串覆盖非空流、
    # 非空修订稿覆盖旧流）都需要让上游补发权威完成稿。
    covered = text == streamed or text == accumulated
    return CompletionAssessment(text=text, may_exceed_streamed=not covered)


__all__ = ["CompletionAssessment", "assess_completion_content"]
