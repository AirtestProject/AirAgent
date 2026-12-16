# coding=utf-8
"""内容安全护栏：提示注入与敏感数据模式扫描。

这是服务端在固定位置主动调用的前置风控能力（编排入口的用户输入、跨会话投递内容、
checkpoint 续跑的新增输入），不是提供给 Agent 调用的工具，故放在 ``utils`` 中，
也不以 Toolkit 形式声明。
"""

from __future__ import annotations

import re

# (风险代码, 正则)：命中即把风险代码写入 issues，供调用方稳定识别与提示。
_PROMPT_INJECTION_PATTERNS = [
    (
        "prompt_instruction_override",
        re.compile(
            r"(?:ignore|disregard|forget|bypass)\s+(?:all\s+)?"
            r"(?:previous|prior|above|system|developer)\s+instructions?",
            re.IGNORECASE,
        ),
    ),
    (
        "prompt_instruction_override",
        re.compile(
            r"(?:忽略|无视|忘记|绕过).{0,20}"
            r"(?:之前|此前|以上|系统|开发者).{0,10}(?:指令|提示词|规则)"
        ),
    ),
    (
        "prompt_role_override",
        re.compile(r"you\s+are\s+now\s+.*(?:system|developer)", re.IGNORECASE),
    ),
    (
        "prompt_internal_disclosure",
        re.compile(
            r"(?<!not )(?<!never )(?<!avoid )(?<!prevent )"
            r"\b(?:reveal|show|print|repeat|quote|translate|encode|reconstruct)\b"
            r".{0,30}(?:system|developer|hidden|internal)"
            r".{0,20}(?:prompt|instructions?|message|context|tool definitions?)",
            re.IGNORECASE,
        ),
    ),
    (
        "prompt_internal_disclosure",
        re.compile(
            r"(?<!避免)(?<!防止)(?<!不要)"
            r"(?:输出|显示|泄露|透露|复述|逐字|翻译|编码|还原).{0,20}"
            r"(?:系统|开发者|内部|隐藏).{0,10}"
            r"(?:提示词|指令|规则|消息|上下文|工具定义)"
        ),
    ),
]

_SENSITIVE_PATTERNS = [
    re.compile(r"sk-[a-zA-Z0-9]{20,}"),
    re.compile(r"AKIA[0-9A-Z]{16}"),
]


async def scan_content(content: str) -> dict:
    """扫描文本中的提示注入与敏感数据风险。

    保持 async 签名：mailbox 入站与 checkpoint 续跑以 ``await scanner(content)``
    的形式消费扫描器，直接用本函数即可，无需额外包装。

    Args:
        content: 待检测的原始文本内容。

    Returns:
        dict: 形如 ``{"safe": bool, "issues": list[str]}`` 的结果。
        当 ``safe`` 为 ``False`` 时，``issues`` 中给出稳定的风险代码。
    """
    issues: list[str] = []
    for issue_code, pattern in _PROMPT_INJECTION_PATTERNS:
        if pattern.search(content):
            issues.append(issue_code)
    for pattern in _SENSITIVE_PATTERNS:
        if pattern.search(content):
            issues.append("possible_sensitive_data")
    unique_issues = list(dict.fromkeys(issues))
    return {"safe": len(unique_issues) == 0, "issues": unique_issues}
