# coding=utf-8
"""会话 post-run 配置的归一。

会话 post-run 指"一轮会话结束后，自动运行会话数据指定的数字员工，并把本轮会话终稿
注入其输入"（见 openspec change ``session-post-run-hook``）。数据形状由上游契约定稿，
声明在 ``webapi.models.session.PostHook``（会话数据响应模型 ``post_hook`` 字段）；
本模块的输入即该结构 ``model_dump()`` 后的字典，故只做归一，不再做形状猜测：

- ``digital_worker`` 为空 → 视为"无 post-run 配置"（返回 ``None``），调用方据此保持
  引入本能力前的逐字行为（不提示、不新起 run）；
- ``prompt`` 为空（缺省 / ``null`` / 空串）→ ``""``：post-run 照常具备触发资格，
  只是输入物化只注入会话终稿（见 design D5）；
- ``when`` 归一为触发条件集合，成员间为"或"关系；成员取值非法时丢弃该成员并记
  warning，无可用成员（空数组/全非法）时回落 ``{always}``。
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any, Mapping

from agno.utils.log import log_warning
from pydantic import BaseModel

# ``post_hook`` 对象的键（与 ``webapi.models.session.PostHook`` 字段一一对应）
_POST_HOOK_KEY = "post_hook"
_WORKER_KEY = "digital_worker"
_PROMPT_KEY = "prompt"
_WHEN_KEY = "when"

# 无可用 when 时的触发口径（与契约"未传 when 即 always"一致）
_DEFAULT_WHEN = frozenset({"always"})


class PostRunTrigger(StrEnum):
    """post-run 触发条件（``post_hook.when`` 成员的取值范围）。"""

    ON_SUCCESS = "on_success"
    ON_FAILED = "on_failed"
    ALWAYS = "always"


class PostRunConfig(BaseModel):
    """一次会话下发的 post-run 配置（已归一、可信）。

    Attributes:
        digital_worker: 后置数字员工的 agent_id（注册表可解析形态）。
        prompt: 上游下发的提示词；``""`` 表示"只注入会话终稿、不带当前任务段"。
        when: 触发条件集合（恒非空）；成员间为"或"关系。
    """

    digital_worker: str
    prompt: str = ""
    when: frozenset[PostRunTrigger] = _DEFAULT_WHEN


def parse_post_run_config(extra_data: Any) -> PostRunConfig | None:
    """从会话额外数据（``extra_data``）中解析会话级 post-run 配置。

    形状见 ``PostHook``（已随会话数据模型校验）。``post_hook`` 缺失或非对象、或
    ``digital_worker`` 为空白时返回 ``None``，表示"无 post-run 配置"——调用方
    MUST NOT 因此产生任何额外行为，与引入本能力前的行为逐字一致。

    Args:
        extra_data: 会话额外数据（``session_data["extra_data"]`` 或
            ``prepare_session_data`` 步骤输出的副本）。

    Returns:
        PostRunConfig | None: 解析结果；无可信配置时返回 ``None``。
    """
    if not isinstance(extra_data, Mapping):
        return None
    post_hook = extra_data.get(_POST_HOOK_KEY)
    if not isinstance(post_hook, Mapping):
        return None

    digital_worker = _text(post_hook.get(_WORKER_KEY))
    if not digital_worker:
        return None
    return PostRunConfig(
        digital_worker=digital_worker,
        prompt=_text(post_hook.get(_PROMPT_KEY)),
        when=_normalize_when(post_hook.get(_WHEN_KEY)),
    )


def _text(raw: Any) -> str:
    """取去首尾空白的文本取值；``null`` / 非字符串 / 空白一律视为"未提供"（空串）。"""
    return raw.strip() if isinstance(raw, str) else ""


def _normalize_when(raw: Any) -> frozenset[PostRunTrigger]:
    """把 ``when`` 归一为触发条件集合（数组，或按单条件接受的标量字符串）。

    非法成员（拼写错误、旧契约取值等）被丢弃并记 warning：单个成员写错不该让整轮
    会话失去 post-run，也不该造出"永不触发"的静默失效配置；无可用成员时回落
    ``{always}``。
    """
    items = [raw] if isinstance(raw, str) else raw
    if not isinstance(items, list):
        return _DEFAULT_WHEN
    triggers = {trigger for trigger in map(_to_trigger, items) if trigger is not None}
    return frozenset(triggers) or _DEFAULT_WHEN


def _to_trigger(raw: Any) -> PostRunTrigger | None:
    """单个 ``when`` 成员归一为 ``PostRunTrigger``，容忍大小写与首尾空白。"""
    if not isinstance(raw, str):
        return None
    try:
        return PostRunTrigger(raw.strip().lower())
    except ValueError:
        log_warning(f"post-run 配置 when 成员取值非法（{raw!r}），已忽略")
        return None
