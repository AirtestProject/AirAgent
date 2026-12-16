"""aiplatform URL Configuration

The `urlpatterns` list routes URLs to views. For more information please see:
    https://docs.djangoproject.com/en/3.2/topics/http/urls/
Examples:
Function views
    1. Add an import:  from my_app import views
    2. Add a URL to urlpatterns:  path('', views.home, name='home')
Class-based views
    1. Add an import:  from other_app.views import Home
    2. Add a URL to urlpatterns:  path('', Home.as_view(), name='home')
Including another URLconf
    1. Import the include() function: from django.urls import include, path
    2. Add a URL to urlpatterns:  path('blog/', include('blog.urls'))
"""

from django.apps import apps
from django.conf import settings
from django.contrib import admin
from django.urls import path, include
from drf_yasg.views import get_schema_view
from drf_yasg import openapi
from rest_framework.permissions import AllowAny
from django.contrib.auth.views import LogoutView
from django.urls import re_path
from api import views as api_views

# ---------------------------------------------------------------------------
# 【上线前请注释】Swagger / ReDoc（本地调试用）
# - 暴露完整接口清单有信息泄露风险；正式环境应注释下方 schema_view 三处 path，
#   并可将 public=True 改回不传或 False。
# - public=True 只影响文档是否按登录态过滤接口列表，不改变业务 API 鉴权。
# - 路由必须写在末尾 catch-all（api_views.index）之前，否则会被 SPA 兜底吃掉。
# ---------------------------------------------------------------------------
schema_view = get_schema_view(
   openapi.Info(
      title="multi-agent API",
      default_version='v1',
      description="multi-agent API",
   ),
   public=False,  # 【上线前】改为 False，或随 swagger 路由一并注释
   #permission_classes=(AllowAny, ),  # 【上线前】随 swagger 路由一并注释
)

urlpatterns = [
    # admin 不启用
]

# ---------------------------------------------------------------------------
# IM 集成路由
#   - 完整形态（安装全部 IM app）按原 URL/名称/优先级挂载，等价于搬迁前；
#   - 核心形态完全不挂载，核心 URLconf 里也没有任何 IM import。
# 必须在核心 api/ 与 agent/ include 之前解析，并早于末尾 SPA catch-all。
# ---------------------------------------------------------------------------
_IM_INTEGRATION_APPS = ('bots', 'im_card', 'im_chat', 'im_worker')
IM_INTEGRATION_INSTALLED = all(app in settings.INSTALLED_APPS for app in _IM_INTEGRATION_APPS)

if IM_INTEGRATION_INSTALLED:
    from django.urls import re_path

    from im_card.callback_view import (
        SendHitlReviewCardView, im_card_callback)
    from bots.views.im_views import ImViewSet

    urlpatterns += [
        # IM 开放平台 Blitz Card 回调（GET=URL 验证握手；POST=按钮点击事件）
        path('api/im-card/callback', im_card_callback,
             name='im-card-callback'),
        # 外部触发发送 HITL Review IM 卡片
        path('api/im-card/send-hitl-review',
             SendHitlReviewCardView.as_view(),
             name='im-card-send-hitl-review'),
        # 主 Agent / 平台内部调用 IM 发送能力（原 DRF router 生成的两条等价路由）
        path('agent/im/send-message',
             ImViewSet.as_view({'post': 'send_message'}),
             name='im-send-message'),
        re_path(r'^agent/im/send-message\.(?P<format>[a-z0-9]+)/?$',
                ImViewSet.as_view({'post': 'send_message'}),
                name='im-send-message'),
    ]

urlpatterns += [
    path('api/', include('api.urls')),
    path('agent/', include('agent.urls')),
    # 【上线前请注释】本地 Swagger JSON / UI
    # path('swagger<format>/', schema_view.without_ui(cache_timeout=0), name='schema-json'),
    # path('swagger/', schema_view.with_ui('swagger', cache_timeout=0), name='schema-swagger-ui'),
    *([path('knowledge/', include('knowledge.urls'))] if apps.is_installed('knowledge') else []),
    path('evaluate/', include('evaluate.urls')),
    # 【上线前请注释】本地 ReDoc
    # path('redoc/', schema_view.with_ui('redoc', cache_timeout=0), name='schema-redoc'),
    path('social/', include('social_django.urls', namespace='social')),
    re_path(r'^logout/?$', LogoutView.as_view(next_page='/')),
]

if IM_INTEGRATION_INSTALLED:
    urlpatterns += [
        path('bots/', include('bots.urls')),
        path('im-chat/', include('im_chat.urls')),
        path('im-worker/', include('im_worker.urls')),
        # 平台 MVP 接口（platform-mvp-interfaces，主持 Agent 独立项目接口契约 §6）：
        # 主持 Agent 相关 v1 路由，Bearer MODERATOR_API_KEY 鉴权。
        path('v1/', include('bots.urls_v2')),
    ]

urlpatterns += [
    # SPA catch-all 必须在最后（既有行为保留）
    re_path(r'^[\s\S]*$', api_views.index),
]
