#!/usr/bin/env
# -*- coding: utf-8 -*-
from django.urls import path
from django.core.asgi import get_asgi_application
from channels.auth import AuthMiddlewareStack
from channels.routing import ProtocolTypeRouter, URLRouter
from channels.security.websocket import AllowedHostsOriginValidator
from django.conf import settings

from agent.consumers.chat_consumers import ChatSessionConsumer
from agent.consumers.dashboard_consumers import (
    TaskDashboardConsumer,
    DataDashboardConsumer,
    DigitalWorkerConsumer,
)

application = ProtocolTypeRouter({
    'http': get_asgi_application(),

    'websocket': AuthMiddlewareStack(AllowedHostsOriginValidator(
        URLRouter([
            path('ws/agent/<str:group_name>/chat/', ChatSessionConsumer.as_asgi()),
            # 旧路径保留，兼容前端旧版 URL
            path('ws/agent/chat/<str:group_name>/', ChatSessionConsumer.as_asgi()),
            # path('ws/agent/<str:group_name>/task/', TaskDashboardConsumer.as_asgi()),
            path('ws/agent/<str:group_name>/stats/', DataDashboardConsumer.as_asgi()),
            # path('ws/agent/<str:group_name>/dw/', DigitalWorkerConsumer.as_asgi()),
        ])
    )),
})
