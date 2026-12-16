# coding=utf-8
"""平台 HTTP 传输层。

集中 base URL、鉴权 token、超时策略、**失败重试**与请求发起，供各资源模块复用：
资源模块只拼接相对路径，不直接依赖 httpx、环境变量或其他资源模块。

平台地址的**唯一事实源**是 ``WEB_PLATFORM_BASE_URL``（或构造期显式传入的 ``base_url``），
代码里不内置默认域名——否则部署配置与代码默认值会形成两个互相漂移的地址来源。同理，
任何模块都不应自行读这个环境变量、拼 URL 或自建 httpx 客户端：那样会绕过本层的重试、
超时与日志脱敏。

重试口径（本层是唯一出网入口，重试因此只需在这一处实现）：

- **只重试瞬时失败**：httpx 传输类异常（连接失败 / 各类超时 / 流中断）与
  ``RETRYABLE_STATUS_CODES``（429 与服务端 5xx）。4xx 属于配置或鉴权问题，重试无意义；
  永久性协议错误（``NON_RETRYABLE_TRANSPORT_ERRORS``）虽属传输类异常也不重试。
- **只重试幂等请求**：默认只重试 GET / HEAD（``IDEMPOTENT_METHODS``）；写端点必须由调用方
  显式 ``retry=True`` **声明幂等**（见 ``request`` 的 ``retry`` 参数），未声明的写请求一次
  失败即上抛——超时重放可能重复建会话 / 重复起 run / 重复建定时任务。
- **次数与退避**：最多 ``HTTP_RETRY_MAX_ATTEMPTS``（默认 3）次**重试**（合计最多 4 次请求，
  日志按 ``attempt=n/4`` 打印），退避自 ``HTTP_RETRY_BACKOFF``（默认 5）秒起按 2 倍指数增长
  （5s / 10s / 20s）；置 0 即关闭重试。单次请求最坏墙钟 ≈ (1 + 重试次数) × (connect + read)
  + 退避之和 = 4 × (3 + 10) + 35 ≈ 87s；重试期间的 ``asyncio.sleep`` 不阻塞事件循环，
  liveness 探针不受影响。注意**调用方自带重试时会叠加**（历史上 ``workflow.task_activity``
  自带 3 次重试，故该端点已改为 ``retry=False``，只保留一层重试）。
- **用尽重试后**：异常原样上抛；状态码类失败把**最后一次响应**原样交给调用方，因此调用方
  ``raise_for_status()`` 的既有契约（含异常类型）不变。
- **日志**：传输失败与非 2xx 都记日志（4xx 记 warning、5xx 记 error），响应体只回显截断且
  脱敏后的摘要；请求体与鉴权头绝不入日志（请求体可能承载凭据，鉴权头是凭据本身）。
  唯一的例外是调用方用 ``expected_statuses`` 声明的**预期业务结果**（如标题已被第三方
  指定时的 403）：预期结果不是故障，记成失败只会把真正的故障淹掉。

``auth_token`` 覆盖语义的历史原因见 ``request`` 的 docstring；超时的收紧原因见
``timeout`` 的 docstring（liveness 探针相关事故）。

两条硬约束：**所有出网都必须经过 ``request``**（直链下载走 :meth:`download`，它复用
``request``）；**本类不得缓存 ``httpx.AsyncClient`` / 锁等运行期对象**——原因见
:meth:`__deepcopy__`。

第三条：**不跟随重定向**（``follow_redirects=False``，显式写死）。跟随重定向会把请求
连同鉴权头 / 端点附加头带到调用方没有指定的目标上去；需要跳转的直链由调用方在
:meth:`download` 之前自行解析。
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Iterable, Mapping
from contextlib import asynccontextmanager
from os import getenv
from settings import get_settings
from settings.schema import PlatformHttpSettings
from typing import Any, AsyncGenerator
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx
from agno.utils.log import log_error, log_warning

# ── 重试策略 ──

# 默认最多重试 3 次（含首次共最多 4 次请求），退避 5s 起、逐次翻倍：5s / 10s / 20s
DEFAULT_RETRY_MAX_ATTEMPTS = PlatformHttpSettings().retry_max_attempts
DEFAULT_RETRY_BACKOFF_SECONDS = PlatformHttpSettings().retry_backoff
RETRY_BACKOFF_MULTIPLIER = 2.0

# 幂等方法：默认只对它们开启重试；写端点须由调用方显式声明幂等
IDEMPOTENT_METHODS = frozenset({"GET", "HEAD"})

# 可重试状态码：限流与服务端瞬时故障。4xx（含 400/401/403/404）一律不重试
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})

# 传输类异常里的**永久性**错误：协议不支持 / 本地协议错误属于配置或调用方 bug，重试只是白等。
# 二者都是 ``httpx.TransportError`` 的子类，必须显式排除（``DecodingError`` /
# ``TooManyRedirects`` / ``InvalidURL`` 本就不在 ``TransportError`` 下，无需列出）。
NON_RETRYABLE_TRANSPORT_ERRORS = (httpx.UnsupportedProtocol, httpx.LocalProtocolError)

# 日志里最多回显的响应体长度：够看出"网关 HTML 错误页 / 平台的 detail 文案"，又不刷屏
_RESPONSE_EXCERPT_LIMIT = 300

# 响应体 / 文本里可能出现的凭据字段：回显前统一打码。
# 三种形态都要覆盖（日志里的文本不一定是规范 JSON）：
#   ① JSON 引号值      ``"access_token": "xxx"``
#   ② 裸值 / 表单写法   ``access_token=xxx`` / ``"token": xxx``
#   ③ Authorization 头  ``Bearer xxx``
_SECRET_FIELD_NAMES = (
    "access_token|auth_token|refresh_token|id_token|token|"
    "api_key|apikey|client_secret|secret|credential|private_key|signing_key|password"
)
_SECRET_QUOTED_PATTERN = re.compile(
    rf'("(?:{_SECRET_FIELD_NAMES})"\s*:\s*)"[^"]*"',
    re.IGNORECASE,
)
_SECRET_BARE_PATTERN = re.compile(
    rf"\b({_SECRET_FIELD_NAMES})\b\s*[=:]\s*\"?([^\s,;&\"'}}]+)",
    re.IGNORECASE,
)
# 鉴权头单独处理：``Authorization: Bearer xxx`` 与 ``Authorization: xxx`` 都要整体打码
# （前者若交给裸值正则，只会打码 ``Bearer`` 这个词、把真正的 token 留在后面）。
_AUTH_HEADER_PATTERN = re.compile(
    r"\b(authorization|proxy-authorization)\b\s*[:=]\s*(?:bearer\s+)?([^\s,;&\"'}]+)",
    re.IGNORECASE,
)
_BEARER_PATTERN = re.compile(r"\bBearer\s+[A-Za-z0-9._\-]+", re.IGNORECASE)

# 日志里的 URL 需要打码的查询参数（直链下载由 S3 带签名，签名就在 query 上）；
# 其余参数（如 ``session_id``）保留，保证日志仍可定位。
_SECRET_QUERY_KEYS = frozenset(
    {
        "token",
        "access_token",
        "auth_token",
        "refresh_token",
        "signature",
        "sig",
        "sign",
        "exp",
        "expires",
        "key",
        "api_key",
        "apikey",
        "secret",
        "credential",
        "password",
        "policy",
        "x-amz-signature",
        "x-amz-credential",
        "x-amz-security-token",
    }
)


def _retry_max_attempts() -> int:
    """本次运行允许的最大重试次数（``HTTP_RETRY_MAX_ATTEMPTS``，0 表示关闭重试）。"""
    return max(0, get_settings().http.platform.retry_max_attempts)


def _retry_backoff_seconds(retry_number: int) -> float:
    """第 ``retry_number``（从 1 起）次重试前的等待秒数：``base * 2 ** (n - 1)``。"""
    base = get_settings().http.platform.retry_backoff
    return max(0.0, base * (RETRY_BACKOFF_MULTIPLIER ** (retry_number - 1)))


def _resolve_max_retries(method: str, retry: bool | None) -> int:
    """解析本次请求的最大重试次数：``None`` 按方法幂等性决定，0 表示不重试。"""
    enabled = method.upper() in IDEMPOTENT_METHODS if retry is None else retry
    return _retry_max_attempts() if enabled else 0


# 附加头里**不允许**被覆盖的名字：鉴权身份与请求框架头。
#
# - ``authorization`` / ``proxy-authorization``：覆盖它们等于让端点参数顶掉本层的
#   调用身份，是"客户端伪造 host 或授权"这类问题的入口；
# - ``host``：跨 host 重定向与请求走私相关的经典载体；
# - ``content-length`` / ``content-type`` / ``transfer-encoding`` / ``connection``：
#   由 httpx 依 body 与实际连接生成，手工指定会与框架的取值打架（如 JSON body
#   配上错的 Content-Type），让对端按畸形请求处理。
_RESERVED_HEADER_NAMES = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "host",
        "content-length",
        "content-type",
        "transfer-encoding",
        "connection",
    }
)


def _filter_extra_headers(extra_headers: Mapping[str, str] | None) -> dict[str, str]:
    """过滤端点附加头：剔除保留名与非字符串取值，其余原样保留。

    保留名被丢弃而不是让调用方报错，是为了让"传了不该传的头"退化成一次普通请求，
    而不是让整条业务链失败；但必须记日志——它是调用方的编程错误，静默丢弃会让
    后续"为什么鉴权头没生效"无从查起。**头取值绝不进日志**（它们可能是服务密钥）。
    """
    if not extra_headers:
        return {}
    filtered: dict[str, str] = {}
    for name, value in extra_headers.items():
        key = str(name)
        if key.lower() in _RESERVED_HEADER_NAMES:
            log_warning("附加请求头命中保留名，已忽略：header=%s", key)
            continue
        if not isinstance(value, str):
            log_warning("附加请求头取值非字符串，已忽略：header=%s", key)
            continue
        filtered[key] = value
    return filtered


def redact_secrets(text: str) -> str:
    """把文本里可能出现的凭据取值替换成 ``***``（尽力而为，不解析响应体）。

    覆盖三类形态：JSON 引号值、裸值 / 表单写法（``access_token=xxx``）、鉴权头
    （``Authorization: Bearer xxx`` / ``Bearer xxx``）。字段名白名单见 ``_SECRET_FIELD_NAMES``。
    **顺序敏感**：引号形态先替换（避免裸值正则去匹配已被打码的 ``"***"``），鉴权头先于裸值
    处理（否则只会打码 ``Bearer`` 这个词、把 token 留在后面）；调用方必须先脱敏再截断
    （截断会把值的闭合引号切掉，使引号形态失配），见 :func:`response_excerpt`。
    """
    redacted = _SECRET_QUOTED_PATTERN.sub(r'\1"***"', text)
    redacted = _BEARER_PATTERN.sub("Bearer ***", redacted)
    redacted = _AUTH_HEADER_PATTERN.sub(r"\1=***", redacted)
    return _SECRET_BARE_PATTERN.sub(r"\1=***", redacted)


def sanitize_url_for_log(url: str) -> str:
    """把 URL 里敏感查询参数的取值替换成 ``***``（其余原样保留）。

    直链下载（技能包 / 工作区文件）由 S3 带签名，签名通常在 query 上；日志只做
    定位用途，不能把可复用的签名写进日志。非 URL 形态（替身对象传进来的任意字符串、相对路径）
    按原样返回，不做猜测。
    """
    try:
        parts = urlsplit(str(url))
        if not parts.query:
            return str(url)
        query = urlencode(
            [
                (key, "***" if key.lower() in _SECRET_QUERY_KEYS else value)
                for key, value in parse_qsl(parts.query, keep_blank_values=True)
            ],
            # ``*`` 在 query 里是合法字符：不转义，日志里才看得出"这里被打码了"
            safe="*",
        )
    except Exception:  # noqa: BLE001 - 日志辅助，解析失败按原样返回
        return str(url)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))


def response_excerpt(response: Any) -> str:
    """取响应的文本摘要用于日志：单行、脱敏、截断；取不到时返回空串。

    必须**先脱敏后截断**：先截断会把跨边界的凭据取值从中间切断，闭合引号丢失后引号形态的
    脱敏正则匹配不到，反而把明文写进日志。
    """
    try:
        text = response.text
    except Exception:  # noqa: BLE001 - 日志辅助，取用失败不该影响主流程
        return ""
    return redact_secrets(" ".join(str(text).split()))[:_RESPONSE_EXCERPT_LIMIT]


def _log_transport_failure(
    method: str,
    url: str,
    exc: BaseException,
    *,
    attempt: int,
    max_retries: int,
    retry_number: int | None,
    retry_delay: float,
) -> None:
    """记录一次传输类失败；``retry_number`` 非 None 表示后面还会重试（记 warning）。

    带异常类型名是必需的：httpx 的超时类异常 ``str()`` 为空串，只记 message 会得到
    ``error=`` 这样的空信息。

    Args:
        attempt: 刚失败的是第几次请求（从 1 起）；总次数上限是 ``1 + max_retries``。
        retry_number: 即将进行的第几次重试（从 1 起）；None 表示已用尽重试（不再重试）。
        retry_delay: 后续重试的等待秒数（退避可配为 0，故不能用它判断是否还有重试）。
    """
    detail = (
        f"method={method} url={sanitize_url_for_log(url)} error={type(exc).__name__}: {exc}"
        f" attempt={attempt}/{max_retries + 1}"
    )
    if retry_number is not None:
        log_warning(
            "QA 平台请求失败，%.1fs 后重试（第 %d/%d 次）：%s",
            retry_delay,
            retry_number,
            max_retries,
            detail,
        )
    else:
        # 覆盖两种终止原因：重试用尽、以及永久性协议错误（不重试）
        log_error("QA 平台请求失败，不再重试：%s", detail)


def _log_status_failure(
    method: str,
    url: str,
    response: Any,
    status: int,
    *,
    retry_number: int | None = None,
    retry_delay: float = 0.0,
) -> None:
    """记录非 2xx 响应。

    ``retry_number`` 非 None 表示后面还会重试：此时统一记 warning（5xx 也只是"暂时失败"）。
    为 None 表示这是最终结果：4xx 记 warning（配置 / 鉴权问题）、5xx 记 error（服务端故障）。
    """
    detail = (
        f"method={method} url={sanitize_url_for_log(url)} status={status}"
        f" body={response_excerpt(response)!r}"
    )
    if retry_number is not None:
        log_warning(
            "QA 平台请求返回可重试状态，%.1fs 后重试（第 %d 次）：%s",
            retry_delay,
            retry_number,
            detail,
        )
    elif status >= 500:
        log_error("QA 平台请求返回错误状态：%s", detail)
    else:
        log_warning("QA 平台请求返回错误状态：%s", detail)


async def _aclose_response(response: Any) -> None:
    """重试前关闭本次响应，把连接还回连接池（替身对象无 ``aclose`` 时跳过）。"""
    close = getattr(response, "aclose", None)
    if close is None:
        return
    try:
        await close()
    except Exception:  # noqa: BLE001 - 只为释放连接，失败不影响重试
        pass


class WebPlatformTransport:
    """平台 HTTP 传输层。

    由于在 AgentOS 模式下运行，所有请求都是异步的。

    Args:
        base_url: 显式指定平台地址；为 None 时读取环境变量 ``WEB_PLATFORM_BASE_URL``
            （**没有内置默认域名**，未配置时在发请求前抛错，见 :attr:`base_url`）。
        token: 显式指定鉴权 token；为 None 时读取 ``WEB_PLATFORM_TOKEN``。
        timeout: 显式指定超时；为 None 时按环境变量构造（见 :meth:`timeout`）。
    """

    def __init__(
        self,
        base_url: str | None = None,
        token: str | None = None,
        timeout: httpx.Timeout | None = None,
    ) -> None:
        self._base_url = base_url
        self._token = token
        self._timeout = timeout

    @property
    def base_url(self) -> str:
        """本次运行使用的平台地址（**唯一事实源**：构造参数或 ``WEB_PLATFORM_BASE_URL``）。

        **代码里不内置默认域名**：平台地址属于部署配置，硬编码的默认值会让未配置的部署
        静默打到某个固定环境上去，且一旦与部署配置漂移就极难发现。未配置即按配置错误抛出，
        而不是先发一次注定打错目标（或打不出去）的请求。

        Returns:
            str: 平台地址；已去掉末尾斜杠——调用方拼的都是以 ``/`` 开头的相对路径，
                ``//agent/...`` 这类双斜杠会被网关当成另一个路径并回 301，而本层不跟随
                重定向（见模块 docstring）。

        Raises:
            RuntimeError: 既未显式传入 ``base_url``，也未配置 ``WEB_PLATFORM_BASE_URL``
                （或配置为空串 / 全空白）。
        """
        if self._base_url:
            return self._base_url.rstrip("/")
        configured = (getenv("WEB_PLATFORM_BASE_URL") or "").strip()
        if not configured:
            raise RuntimeError(
                "平台地址未配置：请设置环境变量 WEB_PLATFORM_BASE_URL"
                "（形如 https://platform.example.com，末尾不带 /）"
            )
        return configured.rstrip("/")

    def resolve_token(self, auth_token: str | None = None) -> str:
        """解析本次请求使用的鉴权 token。

        Args:
            auth_token: 调用方显式传入的鉴权 token（如 webhook 端点的 request_token）。

        Returns:
            str: 显式传入的 token 优先，其次构造期 token，最后回退环境变量
                ``WEB_PLATFORM_TOKEN``；都没有时为空串（不带 Authorization 头）。
        """
        if auth_token:
            return auth_token
        if self._token:
            return self._token
        return getenv("WEB_PLATFORM_TOKEN", "")

    def timeout(self) -> httpx.Timeout:
        """读取平台接口请求超时配置，返回结构化 httpx.Timeout。

        connect 单独收紧到 ``HTTP_CONNECT_TIMEOUT``（默认 3s），read/write/pool
        走 ``HTTP_TIMEOUT``（默认 10s，历史上是 60s）。

        收紧 connect 的原因：本服务的 liveness 探针与所有后台任务共享单
        worker 事件循环（Dockerfile 强制 ``--workers 1``，事件缓存需进程亲和）。
        当端点不可达时，connect 会黑洞到 connect 超时；若该超时
        为 60s，单次 ``agent_sync`` 调用即可把事件循环占满多个探针窗口，导致
        kubelet 连续 3 次 liveness 超时后重启 pod（线上 traceback 即
        ``httpx.ConnectTimeout @ registry/sync._sync_once``，整段窗口内无一条
        /health/live 被服务）。把 connect 收到 3s 后，即便发生黑洞，单次阻塞
        也远小于一个探针窗（10s），凑不到连续 3 次失败阈值。

        备选方案：保留标量 ``timeout=HTTP_TIMEOUT``，但无法对 connect 与 read
        分别设值，黑洞型 connect 仍会被 60s 拖满，故不采用。
        """
        if self._timeout is not None:
            return self._timeout
        # connect 独立配置：黑洞型 connect 超时是 liveness 失败的直接放大器，
        # 必须短到不跨越探针窗。
        connect_timeout = get_settings().http.platform.connect_timeout
        # read/write/pool：内部 Agent 列表接口响应通常毫秒级，10s 足够；历史
        # 默认 60s 是事故根因之一，收敛到 10s。如确有慢端点，可经
        # ``HTTP_TIMEOUT`` 调大，但不影响 connect 的收紧。
        rest_timeout = get_settings().http.platform.timeout
        return httpx.Timeout(
            connect=connect_timeout,
            read=rest_timeout,
            write=rest_timeout,
            pool=connect_timeout,
        )

    @asynccontextmanager
    async def request(
        self,
        url: str,
        method: str = "GET",
        params: Any = None,
        jsondata: Any = None,
        formdata: Any = None,
        files: Any = None,
        auth_token: str | None = None,
        *,
        absolute: bool = False,
        auth: bool = True,
        retry: bool | None = None,
        timeout: httpx.Timeout | float | None = None,
        extra_headers: Mapping[str, str] | None = None,
        expected_statuses: Iterable[int] | None = None,
    ) -> AsyncGenerator[httpx.Response, None]:
        """发起一次交互并产出响应（本类**唯一**的出网入口）。

        平台 API 请求与直链下载都走这里，因此重试 / 埋点 / 熔断都只需在这一处实现。
        瞬时失败按模块 docstring 的口径重试（次数 + 指数退避）。

        ``raise_for_status`` 仍由调用方执行（各端点对非 2xx 的处理不同）；本缝只把状态码
        检查**提前**用于重试判定，用尽重试后仍把最后一次响应原样交出，故调用方的异常类型与
        处理路径不变（4xx 与不可重试状态码只记日志、不重放）。

        Args:
            url: 接口路径（默认相对平台地址）或完整直链（``absolute=True``）。
            method: 请求方法。
            params: 查询参数。
            jsondata: JSON 请求体（传 dict，**不要**传 ``model_dump_json()`` 字符串，
                否则 httpx 会再序列化一次，后端收到字符串字面量）。
            formdata: 表单请求体。
            files: 多部分上传内容。**带 files 的请求不应开启重试**：上传是无幂等键的写操作，
                重放会在平台侧产生重复上传（httpx 会为可 seek 的文件句柄回绕读取位置，故
                "重试送出空文件"的说法不成立；真正不可重试的理由是幂等性，以及非 seekable
                数据流确实无法重放）。
            auth_token: 调用方显式传入的鉴权 token（如 webhook 端点的 request_token）。
                传入时优先使用，覆盖环境变量 ``WEB_PLATFORM_TOKEN``；为 None 时回退到环境变量。
            absolute: URL 是否已是完整地址（直链下载用，不再拼 base_url）。
            auth: 是否携带平台鉴权头（直链由 S3 侧带签名，不需要）。
            retry: 是否重试本次请求。``None``（默认）按方法幂等性决定——GET / HEAD 自动重试；
                ``True`` 用于调用方**显式声明幂等**的写端点（如按 ``(session_id, timestamp)``
                去重的状态上报、只回调一次语义的创建回调、只读查询类 POST）；``False`` 显式
                关闭（非幂等写端点必须用它：创建会话 / 创建定时任务 / 上报报告，超时重放会
                重复建会话、重复起 run 或重复计数）。
            timeout: 本次请求的超时预算；None（默认）用传输层统一配置（见 :meth:`timeout`）。
                只有**确有更紧的端到端预算**的端点才显式传值（如模型流式响应安全点上的
                回源请求，见 ``webapi.resources.context_messages``），避免各端点自建一套
                超时口径。注意它是**单次尝试**的预算，退避等待不计入其中。
            extra_headers: 端点专用的附加请求头（如服务间记忆提供链的服务密钥与读凭据头）。
                取值会被逐项**过滤**：见 ``_filter_extra_headers``——``Authorization`` 一类的
                保留头不允许被覆盖，否则调用方（或其参数）能顶掉本层的鉴权身份。头取值不进
                任何日志（本层只回显 URL 与响应体摘要）。
            expected_statuses: 调用方声明为**预期业务结果**的状态码（如标题接口的 403 表示
                "标题已被第三方指定"，无需再创建）。命中时不再记失败日志——预期结果记成
                接口失败只会把真正的故障淹掉；响应仍原样交由此处的调用方自行判定。只影响
                日志口径：不改变重试判定，也不改变调用方 ``raise_for_status()`` 的契约。

        Returns:
            AsyncGenerator[httpx.Response, None]: 异步响应生成器。
        """
        headers = {}
        if auth:
            # request_token 优先：调用方显式传入时覆盖环境变量 token
            token = self.resolve_token(auth_token)
            if token:
                headers["Authorization"] = f"Token {token}"
            # 显式声明 JSON：对端 DRF 按 Accept 协商响应格式，缺省 ``*/*`` 时可能
            # 命中 BrowsableAPIRenderer 返回 200 + HTML 浏览页，调用方 json() 解析即崩。
            # 只在携带平台鉴权（``auth=True``）时声明；直链下载等 ``auth=False`` 的
            # 请求沿用原行为，不受平台内容协商策略影响。
            headers["Accept"] = "application/json"
        # 附加头在鉴权分支之外合并：记忆提供链的 ``auth=False`` 请求同样需要服务密钥头。
        headers.update(_filter_extra_headers(extra_headers))

        target = url if absolute else f"{self.base_url}{url}"
        max_retries = _resolve_max_retries(method, retry)
        # 调用方声明的预期状态码：命中时不记失败日志（预期结果不是故障）
        expected = frozenset(expected_statuses or ())
        # 一次 request() 复用一个客户端：重试可复用连接池，且本类不缓存任何运行期对象
        # （见 __deepcopy__），符合"按配置重建副本"的约定。
        #
        # ``follow_redirects=False`` 是 httpx 的既有默认值，这里显式写出来是为把
        # 「本层不跟随重定向」钉成不变量：跟随重定向会让 Authorization 与
        # extra_headers 被带到跨 host 目标上去（httpx 对跨源重定向本会剥掉鉴权头，
        # 但相对路径 / 同源到别的服务的跳转仍可能把请求引到非预期端点）。
        async with httpx.AsyncClient(
            timeout=self.timeout() if timeout is None else timeout,
            follow_redirects=False,
        ) as client:
            for attempt in range(max_retries + 1):
                is_last_attempt = attempt == max_retries
                # 第 attempt+1 次重试前的等待；最后一次没有后续重试，退避为 0
                delay = 0.0 if is_last_attempt else _retry_backoff_seconds(attempt + 1)
                try:
                    response = await client.request(
                        method,
                        target,
                        params=params,
                        data=formdata,
                        json=jsondata,
                        files=files,
                        headers=headers,
                    )
                except httpx.TransportError as exc:
                    # 永久性协议错误（UnsupportedProtocol / LocalProtocolError）不重试：
                    # 它们是配置或调用方 bug，重放只是白等退避时间
                    permanent = isinstance(exc, NON_RETRYABLE_TRANSPORT_ERRORS)
                    can_retry = not is_last_attempt and not permanent
                    _log_transport_failure(
                        method,
                        target,
                        exc,
                        attempt=attempt + 1,
                        max_retries=max_retries,
                        retry_number=attempt + 1 if can_retry else None,
                        retry_delay=delay,
                    )
                    if not can_retry:
                        raise
                    await asyncio.sleep(delay)
                    continue

                status = getattr(response, "status_code", None)
                if status is None:
                    # 真实 httpx 响应恒有该属性；拿不到时按成功处理（与引入重试前一致），
                    # 但要留一条线索，避免"5xx 静默通过"无从查起
                    log_warning(
                        "响应缺少 status_code，按成功处理（不影响重试判定）：method=%s url=%s",
                        method,
                        sanitize_url_for_log(target),
                    )
                    status = 0
                if not is_last_attempt and status in RETRYABLE_STATUS_CODES:
                    # 先记日志再关响应：关闭后不再依赖响应对象上的任何属性
                    _log_status_failure(
                        method,
                        target,
                        response,
                        status,
                        retry_number=attempt + 1,
                        retry_delay=delay,
                    )
                    # 关掉本次响应再退避重试：否则连接会被压在池里直到退避结束
                    await _aclose_response(response)
                    await asyncio.sleep(delay)
                    continue

                if status >= 400 and status not in expected:
                    _log_status_failure(method, target, response, status)
                yield response
                return

    async def download(self, url: str) -> bytes:
        """下载任意 URL 的字节内容（技能包 / 工作区文件直链）。

        复用 :meth:`request`（具体方法是 GET，故自动享受传输层的瞬时失败重试；绝对地址 +
        不带平台鉴权头），与平台 API 请求共用同一套超时策略，因此直链下载同样被传输层的
        统一埋点 / 熔断 / 重试覆盖。

        Args:
            url: 完整下载地址（非平台相对路径）。

        Returns:
            bytes: 下载到的文件内容。
        """
        async with self.request(url, "GET", absolute=True, auth=False) as response:
            response.raise_for_status()
            return response.content

    def __deepcopy__(self, memo: dict) -> "WebPlatformTransport":
        """按配置重建副本，绝不共享运行期对象。

        必须显式实现：``src/tools/workspace_tools.py`` 等 Toolkit 持有客户端，而
        AgentOS 下 ``/runs`` 每个请求都会 ``Workflow.deep_copy()``；agno 对深拷贝失败
        的字段是**静默回落为共享原对象**（``agno/agent/_utils.py``）。若本类将来缓存
        共享 ``httpx.AsyncClient`` 或任何带锁对象，默认深拷贝会抛
        ``TypeError: cannot pickle '_thread.RLock'``，进而静默退化为"跨请求共享同一
        连接"，破坏"per-run 副本"约定。此处按配置重建，缓存类字段不会随副本带走。
        """
        return WebPlatformTransport(
            base_url=self._base_url, token=self._token, timeout=self._timeout
        )
