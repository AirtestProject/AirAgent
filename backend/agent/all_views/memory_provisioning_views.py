"""记忆提供链的**服务间只读端点**（design D5）。

三个操作各自鉴权，**不依赖任何用户 token**：

- ``POST /api/agent/memory/provisioning/prepare`` —— 读授权（capability）+ 服务主体；
- ``POST /api/agent/memory/provisioning/renew``   —— 绑定的服务主体 + report_binding +
  历史运行绑定（**不用**过期读令牌）；
- ``POST /api/agent/memory/provisioning/report``  —— 绑定的服务主体 + report_binding
  （**不要求**有效读 capability；终态后 30 天内仍可补交）。

传输层鉴权机制（D5 二选一）本仓实现**服务间 HTTPS 专用 API Key**：
固定 header（默认 ``X-Memory-Service-Key``）、平台只存 sha256 摘要、可轮换、密钥材料
**一律不进 body**。部署时另一路可选 mTLS 由网关侧终止，本视图不改。

这里**没有**通用列库 / 修改 / 删除端点——本能力只有「按员工取包」与「回报事实」两个面。
"""

import json
import logging

from django.core.exceptions import RequestDataTooBig
from django.http import JsonResponse
from django.utils.decorators import method_decorator
from django.views import View
from django.views.decorators.csrf import csrf_exempt

from memory import provisioning

logger = logging.getLogger(__name__)

# capability 走**专用头**而非 body：它是服务间 HTTP 专用的读授权材料，body 里出现
# 只会更容易被顺手落进日志 / 诊断。
CAPABILITY_HEADER = 'X-Memory-Capability'


@method_decorator(csrf_exempt, name='dispatch')
class BaseMemoryProvisioningView(View):
    """三个端点共用的解析 / 鉴权 / 错误映射。"""

    http_method_names = ['post']

    def _header(self, request, name: str) -> str:
        try:
            return request.headers.get(name, '') or ''
        except Exception:  # pragma: no cover - 防御式
            return ''

    def _api_key(self, request) -> str:
        return self._header(request, _api_key_header_name())

    def _principal(self, request):
        """从**实际认证结果**取服务主体；认证不过返回 ``None``（视图据此 401）。"""
        return provisioning.service.authorize_principal(self._api_key(request))

    def _body(self, request):
        try:
            raw = request.body or b''
            if not raw:
                return {}
            return json.loads(raw.decode('utf-8'))
        except (ValueError, UnicodeDecodeError):
            return None
        except RequestDataTooBig:
            # 超大请求体（DATA_UPLOAD_MAX_MEMORY_SIZE）：同样是调用方协议错误——按
            # 400 协议信封返回，不走 Django 默认技术 400 页（那不是本协议的 JSON）。
            return None

    def _respond(self, resp: provisioning.ProvisionResponse) -> JsonResponse:
        return JsonResponse(resp.body, status=resp.status_code)

    def post(self, request, *args, **kwargs):
        principal = self._principal(request)
        if not principal:
            # 不返回任何关于「配置里有没有 key」的细节——鉴权失败的诊断价值远小于泄露面。
            return JsonResponse({'outcome': 'denied', 'reasons': ['unauthenticated']},
                                status=401)
        body = self._body(request)
        if body is None:
            return JsonResponse({'outcome': 'denied', 'reasons': ['bad_json']},
                                status=400)
        try:
            resp = self.handle(request, principal, body)
        except Exception as exc:  # noqa: BLE001
            # 平台基础设施不可用 ⇒ 503；上游按无记忆继续，不重试循环。
            logger.error('[memory] provisioning %s 异常: %s',
                         self.__class__.__name__, exc, exc_info=True)
            return JsonResponse({'outcome': 'unavailable',
                                 'reasons': ['internal_error']}, status=503)
        return self._respond(resp)

    def handle(self, request, principal, body):  # pragma: no cover - 子类实现
        raise NotImplementedError


class MemoryProvisionPrepareView(BaseMemoryProvisioningView):
    """`POST prepare`：读授权 + 身份核验 + 预算内确定性选择 + 原子快照。"""

    def handle(self, request, principal, body):
        capability = self._header(request, CAPABILITY_HEADER)
        return provisioning.service.prepare(
            principal=principal, body=body, capability=capability)


class MemoryProvisionRenewView(BaseMemoryProvisioningView):
    """`POST renew`：非终态运行的读授权续发（幂等、旧代撤销）。"""

    def handle(self, request, principal, body):
        return provisioning.service.renew(principal=principal, body=body)


class MemoryProvisionReportView(BaseMemoryProvisioningView):
    """`POST report`：终态窗口内的可信凭据补交（不要求有效读 capability）。"""

    def handle(self, request, principal, body):
        return provisioning.service.report(principal=principal, body=body,
                                           source='report')


def _api_key_header_name() -> str:
    """部署配置的 header 名 → Django ``request.headers`` 用的规范名。

    配置项存的是 ``HTTP_X_MEMORY_SERVICE_KEY`` 形态（与 ``request.META`` 一致），
    ``request.headers`` 用 ``X-Memory-Service-Key`` 形态；此处做单点转换，避免
    在多个端点里各写一遍。
    """
    raw = provisioning.api_key_header() or 'HTTP_X_MEMORY_SERVICE_KEY'
    key = raw[5:] if raw.upper().startswith('HTTP_') else raw
    return '-'.join(part.capitalize() for part in key.split('_') if part)
