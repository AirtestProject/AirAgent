"""IM 渠道适配器、渠道上下文、意图目录与群聊感知执行上下文的公开门面。"""

from channel.adapter import (
    ChannelAdapter, ResultTargetTypes, get_adapter, register_adapter, reset_adapters,
    resolve_result_target_type,
)
from channel.awareness import (
    MAX_RECENT_CONTEXT_ITEMS,
    STATE_KEY_AWARENESS,
    STATE_KEY_AWARENESS_ORIGIN,
    AwarenessContext,
    is_awareness_enabled,
    render_awareness_task_tail,
    resolve_awareness_context,
    validate_awareness_state,
)
from channel.context import (
    is_channel_entry_enabled,
    render_channel_context_block,
    render_channel_guidance,
    resolve_channel_adapter,
)
from channel.intent import (
    INTENT_STATE_KEY,
    MAX_USER_INPUT_CHARS,
    IntentDefinition,
    IntentResolution,
    normalize_resolution,
    parse_resolution,
    render_intent_catalog,
    resolve_intent_catalog,
)

__all__ = [
    "AwarenessContext",
    "ChannelAdapter",
    "ResultTargetTypes",
    "INTENT_STATE_KEY",
    "MAX_RECENT_CONTEXT_ITEMS",
    "MAX_USER_INPUT_CHARS",
    "STATE_KEY_AWARENESS",
    "STATE_KEY_AWARENESS_ORIGIN",
    "IntentDefinition",
    "IntentResolution",
    "get_adapter",
    "is_awareness_enabled",
    "is_channel_entry_enabled",
    "normalize_resolution",
    "parse_resolution",
    "register_adapter",
    "render_awareness_task_tail",
    "render_channel_context_block",
    "render_channel_guidance",
    "render_intent_catalog",
    "reset_adapters",
    "resolve_channel_adapter",
    "resolve_result_target_type",
    "resolve_awareness_context",
    "resolve_intent_catalog",
    "validate_awareness_state",
]
