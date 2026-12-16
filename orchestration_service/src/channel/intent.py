"""渠道意图的目录契约、判定结果模型与解析规范化（不调用模型）。

两部分同属"IM 入口意图理解"一个职责、且只被 ``tools.intent_think_toolkit``
一处消费，故合并为单模块：

- 目录：用户配置意图的扩展槽位，会话态 ``_intent_catalog`` 取值为裸列表
  （``[{"id": ..., "description": ...}]``），只提供标签与描述，不涉及权限或执行；
- 结果：意图判定模型 ``IntentResolution``、子 Agent 文本输出解析与规范化
  （去空白、去空项、限长）。

不做确定性内容校验：事实保真与目录命中由子 Agent 的 prompt 约束与主 Agent 判断
承担（2026-10 起移除强实体/目录白名单校验，避免误杀合理的归一化改写、保持
模型灵活性）。
"""

from __future__ import annotations

import json
import re
from typing import Any, Literal, Sequence

from agno.utils.log import log_warning
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

InputType = Literal["task", "chat", "follow_up", "noise"]

# 单轮用户输入的长度上限：只用于约束意图改写结果长度，不截断原话。
MAX_USER_INPUT_CHARS = 4000

# 会话态键：本轮意图判定（带 workflow run 标识），只对本轮有效。
INTENT_STATE_KEY = "_intent"

# 列表字段的上限：够模型表达疑点与对象，又不至于把工具结果撑大。
MAX_ITEMS = 5
MAX_ITEM_CHARS = 200


class IntentDefinition(BaseModel):
    """目录中的稳定意图标签；描述只供模型理解，不是执行指令。"""

    model_config = ConfigDict(frozen=True)

    id: str = Field(min_length=1)
    description: str = Field(min_length=1)


# 裸列表契约的解析器：会话态取值直接就是一组标签。
_CATALOG_ADAPTER = TypeAdapter(list[IntentDefinition])


def resolve_intent_catalog(raw: Any) -> list[IntentDefinition] | None:
    """从会话态原始值还原扩展意图目录。

    目录由请求方按需写入会话态，属于不可信输入：未配置、形状不符或校验失败
    一律视为"未配置扩展意图"，不抛异常、不中断 run。

    Args:
        raw: 会话态 ``_intent_catalog`` 原始值（标签列表，或任何脏值）。

    Returns:
        list[IntentDefinition] | None: 合法时返回标签列表（可能为空列表）；
        否则为 None（提示词保持原样）。
    """
    if raw is None:
        return None
    if not isinstance(raw, list):
        log_warning(
            f"会话态 _intent_catalog 不是数组（得到 {type(raw).__name__}），"
            "按未配置扩展意图处理"
        )
        return None
    try:
        return _CATALOG_ADAPTER.validate_python(raw)
    except ValidationError as exc:
        log_warning(f"会话态 _intent_catalog 校验失败，按未配置扩展意图处理: {exc}")
        return None


def render_intent_catalog(definitions: Sequence[IntentDefinition] | None) -> str:
    """把扩展意图标签渲染成提示词片段。

    Args:
        definitions: 已校验的标签列表；None 或空列表视为未配置。

    Returns:
        str: 每行 ``  - id：description``；无标签时为空字符串。
    """
    return "\n".join(
        f"  - {item.id}：{item.description}" for item in definitions or ()
    )


class IntentResolution(BaseModel):
    """一次输入理解的结构化结果；只描述理解，不授予任何执行权限。"""

    model_config = ConfigDict(frozen=True)

    input_type: InputType = "task"
    rewritten_intent: str = Field(min_length=1, max_length=MAX_USER_INPUT_CHARS)
    uncertainties: list[str] = Field(default_factory=list)
    matched_intent_ids: list[str] = Field(default_factory=list)


def parse_resolution(text: Any) -> IntentResolution | None:
    """从子 Agent 的文本输出中解析结果。

    子 Agent 被要求只输出 JSON，但模型仍可能包裹代码块或补充说明，所以先剥掉
    代码块围栏再取首个 ``{`` 到末个 ``}`` 的片段。解析失败不抛异常，由调用方
    降级为"未改写"。

    Args:
        text: 子 Agent 的最终输出（非字符串视为无法解析）。

    Returns:
        IntentResolution | None: 解析并校验成功的结构化结果；否则为 None。
    """
    if not isinstance(text, str) or not text.strip():
        return None
    body = text.strip()
    if body.startswith("```"):
        body = re.sub(r"^```[a-zA-Z]*\s*", "", body)
        body = re.sub(r"\s*```$", "", body)
    start = body.find("{")
    end = body.rfind("}")
    if start < 0 or end <= start:
        return None
    raw: Any
    try:
        raw = json.loads(body[start : end + 1])
    except json.JSONDecodeError:
        return None
    if not isinstance(raw, dict):
        return None
    try:
        return IntentResolution.model_validate(raw)
    except ValidationError:
        return None


def normalize_resolution(resolution: IntentResolution) -> IntentResolution:
    """去除空白项并限制列表规模，返回规范化后的副本。

    Args:
        resolution: 子 Agent 解析出的原始结果。

    Returns:
        IntentResolution: 文本去空白、列表去空项并截断后的结果。
    """
    return resolution.model_copy(
        update={
            "rewritten_intent": resolution.rewritten_intent.strip(),
            "uncertainties": _clean_items(resolution.uncertainties),
            "matched_intent_ids": _clean_items(resolution.matched_intent_ids),
        }
    )


def _clean_items(items: Sequence[str]) -> list[str]:
    """去空白、去空项、去重并限制条数与长度。"""
    cleaned: list[str] = []
    for item in items:
        value = str(item).strip()[:MAX_ITEM_CHARS]
        if value and value not in cleaned:
            cleaned.append(value)
    return cleaned[:MAX_ITEMS]
