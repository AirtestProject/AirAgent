"""记忆回显的**用户鉴权详情端点**（D7）。

与 `memory_provisioning_views`（服务间 API Key 身份）刻意分开：本端点只认**真实登录
用户**，权限判据是「当前 User 是否该范围的不可变 owner」——

- 缺登录 ⇒ 401；
- 范围不存在 / 非原 owner ⇒ **统一 404**（不区分「不存在」与「无权限」，不给
  locator 枚举面）；
- `scope_id` 只是 opaque locator，**不是** bearer capability；打开时逐次重新鉴权；
- 响应 `Cache-Control: private, no-store`，不进任何共享缓存；
- 不接受 caller body 指定 owner / email，也不按 email 认领历史（账号删除后同邮箱
  新建账号拿不到旧详情）。

群卡只下发计数与入口 URL；**正文只从这里**返回给原属主本人。

同文件的 `BaseMemoryFeedbackServiceView` 承载**服务间**的 register/delivery/report：
身份来自专用 header 的实际认证结果，body 永远不能指定 principal；响应形状是
contract-v1 §3 的 `{schema_version,status,outbox_id,...}`（与提供链的 `outcome`
信封不同，不可混用）。
"""

import logging

from django.core.exceptions import RequestDataTooBig
from django.http import JsonResponse
from django.utils.decorators import method_decorator
from django.views import View
from django.views.decorators.csrf import csrf_exempt
from rest_framework import status
from rest_framework.authentication import (
    SessionAuthentication, TokenAuthentication,
)
from rest_framework.exceptions import AuthenticationFailed, NotAuthenticated
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from api.authentication import BearerTokenAuthentication, CookieTokenAuthentication
from agent.all_views.memory_provisioning_views import _api_key_header_name
from memory import feedback, feedback_service, provisioning

logger = logging.getLogger(__name__)


class MemoryFeedbackScopeDetailsView(APIView):
    """`GET /api/agent/memory/feedback/scopes/<scope_id>/details`（原 owner 限定）。"""

    authentication_classes = (
        SessionAuthentication, CookieTokenAuthentication,
        TokenAuthentication, BearerTokenAuthentication,
    )
    permission_classes = (IsAuthenticated,)

    def handle_exception(self, exc):
        # DRF 的 SessionAuthentication 没有 WWW-Authenticate 头 ⇒ NotAuthenticated
        # 会被渲染成 403。本契约要求「缺登录 401」，在此显式收口。
        if isinstance(exc, (NotAuthenticated, AuthenticationFailed)):
            return Response({'detail': 'unauthenticated'},
                            status=status.HTTP_401_UNAUTHORIZED)
        return super().handle_exception(exc)

    def get(self, request, scope_id):
        scope = feedback.get_scope_for_user(scope_id, request.user)
        if scope is None:
            # 不存在与无权**同形**；不泄露该 locator 是否对应真实范围。
            return Response({'detail': 'not_found'},
                            status=status.HTTP_404_NOT_FOUND)
        page = _positive_int(request.query_params.get('page'), 1)
        page_size = _positive_int(
            request.query_params.get('page_size'),
            feedback.DETAILS_PAGE_SIZE, maximum=feedback.DETAILS_MAX_PAGE_SIZE)
        data = feedback.details(scope, page=page, page_size=page_size)
        response = Response(data, status=status.HTTP_200_OK)
        response['Cache-Control'] = 'private, no-store'
        response['Pragma'] = 'no-cache'
        return response


def _positive_int(raw, default, *, maximum=None):
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return default
    if value <= 0:
        return default
    if maximum is not None:
        value = min(value, maximum)
    return value


# --------------------------------------------------------------------------- #
# 服务间反馈端点（register / delivery / report）
# --------------------------------------------------------------------------- #
@method_decorator(csrf_exempt, name='dispatch')
class BaseMemoryFeedbackServiceView(View):
    """三端点共用的鉴权 / 解析 / 错误映射。

    401 只由**实际认证结果**触发（专用 header 的 key 摘要 + 配置主体）；解析失败
    是 400 `malformed_request`；内部异常 503 `temporarily_unavailable`（上游有限
    退避）。三者在 body 上**不混用**：非 200 body 只含 ``schema_version`` 与
    ``reason_code``。
    """

    http_method_names = ['post']

    def post(self, request, *args, **kwargs):
        principal = self._principal(request)
        if not principal:
            return _service_error(feedback_service.FEEDBACK_ERROR_SERVICE_AUTH,
                                  401)
        body, error = self._body(request)
        if error is not None:
            return _service_error(error, 400)
        try:
            resp = self.handle(principal, body)
        except Exception as exc:  # noqa: BLE001
            # 平台基础设施不可用 ⇒ 503；不把内部异常细节回给调用方。
            logger.error('[memory] feedback %s 异常: %s',
                         self.__class__.__name__, exc, exc_info=True)
            return _service_error(feedback_service.FEEDBACK_ERROR_UNAVAILABLE,
                                  503)
        return JsonResponse(resp.body, status=resp.status_code)

    def _principal(self, request):
        try:
            header = request.headers.get(_api_key_header_name(), '') or ''
        except Exception:  # pragma: no cover - 防御式
            header = ''
        return provisioning.service.authorize_principal(header)

    def _body(self, request):
        try:
            raw = request.body or b''
        except RequestDataTooBig:
            # 超过 DATA_UPLOAD_MAX_MEMORY_SIZE：同样是调用方协议错误（本协议上限
            # 32768，超限一律 400，不走 Django 技术 400 页）。
            return None, feedback_service.FEEDBACK_ERROR_MALFORMED
        return feedback_service.parse_body(raw)

    def handle(self, principal, body):  # pragma: no cover - 子类实现
        raise NotImplementedError


class MemoryFeedbackRegisterView(BaseMemoryFeedbackServiceView):
    """`POST /api/agent/memory/feedback/register`（登记一次真实调用的采集计划）。"""

    def handle(self, principal, body):
        return feedback_service.service.register(principal=principal, body=body)


class MemoryFeedbackDeliveryView(BaseMemoryFeedbackServiceView):
    """`POST /api/agent/memory/feedback/delivery`（不可变发送证据事件）。"""

    def handle(self, principal, body):
        return feedback_service.service.delivery(principal=principal, body=body)


class MemoryFeedbackReportView(BaseMemoryFeedbackServiceView):
    """`POST /api/agent/memory/feedback/report`（每 collection 唯一的最终结果）。"""

    def handle(self, principal, body):
        return feedback_service.service.report(principal=principal, body=body)


def _service_error(reason: str, status_code: int) -> JsonResponse:
    return JsonResponse({'schema_version': 1, 'reason_code': reason},
                        status=status_code)
