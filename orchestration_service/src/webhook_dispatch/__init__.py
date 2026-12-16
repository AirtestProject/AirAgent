"""Webhook 来源扩展门面；导入时不读取部署配置或加载具体来源。"""

from webhook_dispatch.contracts import (
    TaskDispatchDecision,
    TaskDispatchItem,
    WebhookAdapter,
    WebhookDispatchRequest,
    WebhookEvent,
    WebhookSource,
    WebhookSourceSpec,
)
from webhook_dispatch.registration import build_webhook_bindings, load_webhook_sources

__all__ = [
    "TaskDispatchDecision",
    "TaskDispatchItem",
    "WebhookAdapter",
    "WebhookDispatchRequest",
    "WebhookEvent",
    "WebhookSource",
    "WebhookSourceSpec",
    "build_webhook_bindings",
    "load_webhook_sources",
]
