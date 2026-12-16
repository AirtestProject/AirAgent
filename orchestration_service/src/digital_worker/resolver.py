from __future__ import annotations

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from json import JSONDecodeError
from settings import get_settings
from settings.schema import DigitalWorkerHttpSettings
from time import monotonic
from typing import Any, Literal
from urllib.parse import unquote, urlparse, urlunparse

import httpx
from agno.agent import RemoteAgent
from agno.client.os import AgentOSClient
from agno.team import RemoteTeam
from agno.workflow import RemoteWorkflow

from schema.agent_info import AgentInfo
from digital_worker.events import resolve_target_event_names as resolve_target_event_names


@dataclass(frozen=True)
class AgnoRemoteTarget:
    """Agno 远程 Agent、Team 或 Workflow 的解析结果。

    进程内值对象，不用于跨进程持久化；``kind`` / ``base_url`` / ``remote_id``
    是构造 Remote* 运行体与拼接远端取消路径所需的完整定位信息。
    """

    kind: Literal["agent", "team", "workflow"]
    base_url: str
    remote_id: str


# 运行体类型与 endpoint 路径标记词的唯一映射，解析、剥离与取消通知共用。
KIND_MARKERS: dict[str, str] = {"agent": "agents", "team": "teams", "workflow": "workflows"}
_MARKER_KINDS = {marker: kind for kind, marker in KIND_MARKERS.items()}


def strip_remote_endpoint_kind_segment(endpoint: str, kind: str) -> str:
    """从可能带 ``/{kind 标记}/{id}`` 尾段的 endpoint 剥离出远程 base_url。

    快照与运行体上保存的 endpoint 有两种形态：裸 base_url，或带
    ``/agents/{id}`` / ``/teams/{id}`` / ``/workflows/{id}`` 尾段的完整路径。
    ``RemoteAgent`` / ``RemoteTeam`` / ``RemoteWorkflow`` 需要裸 base_url；
    拼接 cancel 路径时也必须先剥离尾段，否则会出现
    ``/agents/{id}/agents/{remote_id}/runs/{run_id}/cancel`` 双段错误。

    无尾段时原样返回（仅去掉末尾斜杠，保留 query）；命中尾段时连同
    query / fragment / params 一起剥离。

    Args:
        endpoint: 远程 endpoint，可能已带 kind 尾段。
        kind: 运行体类型（``agent`` / ``team`` / ``workflow``）；未知类型不剥离。

    Returns:
        str: 可直接交给 ``Remote*`` 使用的 base_url。
    """
    marker = KIND_MARKERS.get(kind)
    if marker is None:
        return endpoint.rstrip("/")
    try:
        parsed = urlparse(endpoint)
        segments = [segment for segment in parsed.path.split("/") if segment]
        if len(segments) >= 2 and segments[-2] == marker:
            base_path = "/" + "/".join(segments[:-2]) if len(segments) > 2 else ""
            return urlunparse(
                parsed._replace(path=base_path, params="", query="", fragment="")
            ).rstrip("/")
    except Exception:  # noqa: BLE001 - 非法 URL 退化为原值，由调用方兜底
        pass
    return endpoint.rstrip("/")


def resolve_remote_target_from_endpoint(
    endpoint: str,
) -> AgnoRemoteTarget | None:
    """尝试从 endpoint 中解析远程对象类型。

    仅当路径以 ``/{kind 标记}/{id}`` 结尾时解析成功；返回的 ``base_url`` 复用
    ``strip_remote_endpoint_kind_segment`` 的同一份剥离实现。实体 ID 只取 URL
    路径段，不回退用户填写的 ``agent_id``。
    """
    parsed = urlparse(endpoint)
    segments = [segment for segment in parsed.path.split("/") if segment]
    if len(segments) < 2:
        return None

    kind = _MARKER_KINDS.get(segments[-2])
    if kind is None:
        return None

    return AgnoRemoteTarget(
        kind=kind,
        base_url=strip_remote_endpoint_kind_segment(endpoint, kind),
        remote_id=segments[-1],
    )


# 类型探测的单次请求超时：仅用于少量不符合 endpoint 约定的历史员工，远端挂起时
# 不应长时间拖住 run 启动。
_PROBE_TIMEOUT_SECONDS = 3.0

# 探测结果缓存：只有"GET endpoint 探测类型"才需要网络；URL 直接声明类型的解析是
# 纯字符串操作，不缓存（缓存它只会引入陈旧风险）。以 endpoint 为键——它决定
# kind / base_url / remote_id，且同一员工的 endpoint 会因 skills 预检换成沙箱
# 地址；不用 agent_id，注册标识与 URL 无关。
# 选进程级 TTL + 有界 LRU 而不是缓存 DigitalWorker 实例：后者需要共享可变配置，
# 会破坏"实例只读同一份 AgentInfo、可并发调用"的契约。
# TTL 与站点全量同步周期（默认 60s）同为分钟级：足以覆盖一轮会话内的多次执行，
# 又让远端配置变更在到期后重新探测，不被长期钉住。
_PROBED_TARGET_TTL_SECONDS = 300.0
_PROBED_TARGET_MAX_ENTRIES = 1024
_PROBED_TARGETS: OrderedDict[str, tuple[float, AgnoRemoteTarget]] = OrderedDict()


def _probe_cache_key(endpoint: str) -> str:
    """探测缓存键：与探测请求一致地去掉末尾斜杠。"""
    return endpoint.rstrip("/")


def _resolve_declared_remote_target(endpoint: str) -> AgnoRemoteTarget | None:
    """不发起网络的远端目标解析。

    先按 ``{base_url}/{agents|teams|workflows}/{id}`` 约定从路径段解析；不符合
    约定时复用仍有效的探测缓存。未命中返回 None，由调用方决定是否探测。

    Args:
        endpoint: 数字员工 endpoint。

    Returns:
        可同步确定的远端目标；需要探测且缓存未命中时为 None。
    """
    target = resolve_remote_target_from_endpoint(endpoint)
    if target is not None:
        return target

    key = _probe_cache_key(endpoint)
    cached = _PROBED_TARGETS.get(key)
    if cached is None:
        return None
    expires_at, target = cached
    if expires_at <= monotonic():
        _PROBED_TARGETS.pop(key, None)
        return None
    _PROBED_TARGETS.move_to_end(key)
    return target


def _remember_probed_target(endpoint: str, target: AgnoRemoteTarget) -> None:
    """记录一次探测成功的远端目标，并按 LRU 上限淘汰最久未使用的条目。

    只记录成功结果：404 / 非 JSON / 缺少类型或 ID 都视为探测不到，不写缓存，
    保持"探测失败下次重试"的既有语义。
    """
    key = _probe_cache_key(endpoint)
    _PROBED_TARGETS[key] = (monotonic() + _PROBED_TARGET_TTL_SECONDS, target)
    _PROBED_TARGETS.move_to_end(key)
    while len(_PROBED_TARGETS) > _PROBED_TARGET_MAX_ENTRIES:
        _PROBED_TARGETS.popitem(last=False)


def reset_remote_target_cache() -> None:
    """清空探测缓存（测试用，避免用例间串用上一次探测的目标）。"""
    _PROBED_TARGETS.clear()


async def resolve_remote_target(agent: AgentInfo) -> AgnoRemoteTarget | None:
    """解析数字员工的远程运行体类型，探测不到时返回 None。

    URL 形如 ``{base_url}/{agents|teams|workflows}/{id}`` 时直接解析，不发起网络
    请求；不符合该约定时先查进程级探测缓存，仍未命中才 ``GET`` 该 endpoint 本身，
    按响应结构判断 agent / team / workflow，实体 ID 取响应中的 ``id``，base_url 按
    endpoint 路径是否包含该 ID 剥离得到。成功结果写回缓存，使新建的
    ``DigitalWorker`` 实例与其它调用方在同一 endpoint 上直接复用，不必重复探测。
    两种情况都只返回单个目标，不返回候选列表。探测只使用 GET，不使用任何 POST
    请求，不会启动 run 或产生其他远端副作用。

    探测需要读取远端实体配置：``need_auth=True`` 时先签发服务令牌。如果远端开启
    RBAC 且令牌缺少读取 scope，探测会被拒绝；此时异常上抛，由执行层按 HTTP 4xx
    分类，不猜测类型继续执行。

    Args:
        agent: 数字员工配置，提供 endpoint / need_auth。

    Returns:
        唯一可用的远程目标；endpoint 响应无法判定类型或缺少实体 ID 时返回 None。
    """
    endpoint = str(agent.endpoint)
    target = _resolve_declared_remote_target(endpoint)
    if target is not None:
        return target

    auth_token = await _issue_probe_token(agent) if agent.need_auth else None
    target = await _probe_remote_target(agent, auth_token=auth_token)
    if target is not None:
        _remember_probed_target(endpoint, target)
    return target


async def _issue_probe_token(agent: AgentInfo) -> str | None:
    """为类型探测签发服务令牌。

    只在 URL 未声明类型、确实需要访问远端配置接口时调用，避免合规员工白白走一次
    密钥解密与令牌签发。局部导入避免 resolver 顶层依赖 JWT 与 l3_evaluate 相关
    模块，保持解析模块的轻量导入。
    """
    from digital_worker.request_context import resolve_remote_auth_token

    return await resolve_remote_auth_token(agent)


# endpoint 响应中可用于判定实体类型的字段。
# - TeamResponse 的 ``members`` 是 team 独有；``mode`` 在显式配置时也是 team 独有。
# - WorkflowResponse 的 ``steps`` / ``workflow_agent`` 是 workflow 独有；
#   ``workflow_agent`` 是 bool 默认值，factory workflow 也会输出。
# - AgentResponse 在 agno 3 中始终带 ``filesystem``；``extra_messages`` 是 agent
#   独有字段（agno 2/3 均有，但可能因默认值被过滤）。
# - agno 2.6 的 AgentResponse 没有 ``filesystem``，且 ``system_message`` 与
#   TeamResponse 重叠；因此最后用 ``system_message``、``is_factory`` /
#   ``is_component`` 作为“已排除 team/workflow 后按 agent 兜底”的依据。
_TEAM_RESPONSE_FIELDS = ("members", "mode")
_WORKFLOW_RESPONSE_FIELDS = ("steps", "workflow_agent")
_AGENT_RESPONSE_FIELDS = ("filesystem", "extra_messages")
_AGENT_FALLBACK_FIELDS = ("system_message", "is_factory", "is_component")


def _detect_remote_kind(
    payload: Mapping[str, Any],
) -> Literal["agent", "team", "workflow"] | None:
    """按 agno 实体配置响应的顶层字段判断运行体类型。

    优先使用 team / workflow 的明确特征，再判断 agent：AgentResponse 的字段与
    TeamResponse 大量重叠，``system_message`` 并非 agent 独有，因此把
    ``filesystem`` / ``extra_messages`` 放在前面；agno 2.6 的 AgentResponse 没有
    ``filesystem``，最终用 ``system_message`` / ``is_factory`` / ``is_component``
    作为“已排除 team/workflow 后按 agent 兜底”的依据。
    已知歧义：factory/空 team 若既不输出 ``members`` 也不输出 ``mode``，会落到
    agent 兜底；这是用户约定的备用规则，无法从响应本身消除。
    无法判定时返回 None，不猜测。

    Args:
        payload: GET endpoint 解析出的 JSON 对象。

    Returns:
        ``"agent"`` / ``"team"`` / ``"workflow"``；无法判定时为 None。
    """
    if any(field in payload for field in _TEAM_RESPONSE_FIELDS):
        return "team"
    if any(field in payload for field in _WORKFLOW_RESPONSE_FIELDS):
        return "workflow"
    if any(field in payload for field in _AGENT_RESPONSE_FIELDS):
        return "agent"
    if any(field in payload for field in _AGENT_FALLBACK_FIELDS):
        return "agent"
    return None


def _base_url_for_probed_endpoint(endpoint: str, kind: str, remote_id: str) -> str:
    """从探测命中的 endpoint 剥离实体路径，得到 Remote* 运行体所需的 base_url。

    只在路径最后一段等于响应中的实体 ID 时剥离该段；若其前一段是类型标记
    （``agents`` / ``teams`` / ``workflows`` 或单数形式），一并剥离。否则把
    endpoint 本身视为 base_url。这样同时兼容：

    - endpoint 是裸 base_url（如 ``http://host``）；
    - endpoint 是实体地址（如 ``http://host/worker`` 或 ``http://host/agent/worker``）。

    Args:
        endpoint: 探测时 GET 的地址。
        kind: 探测出的运行体类型。
        remote_id: 响应中的实体 ID。

    Returns:
        可直接交给 ``Remote*`` 的 base_url。
    """
    parsed = urlparse(endpoint)
    segments = [segment for segment in parsed.path.split("/") if segment]
    if not segments or unquote(segments[-1]) != remote_id:
        return endpoint.rstrip("/")

    segments.pop()
    if segments and segments[-1] in (KIND_MARKERS[kind], kind):
        segments.pop()
    base_path = "/" + "/".join(segments) if segments else ""
    return urlunparse(
        parsed._replace(path=base_path, params="", query="", fragment="")
    ).rstrip("/")


async def _probe_remote_target(
    agent: AgentInfo,
    *,
    auth_token: str | None = None,
) -> AgnoRemoteTarget | None:
    """GET endpoint 本身并按响应结构探测运行体类型。

    endpoint 不符合 ``{base_url}/{type}/{id}`` 约定时，路径中不含可信的类型信息，
    也不再使用用户填写的 ``agent_id`` 拼接实体路径。改用远端实体配置响应判断：

    - 顶层有 ``members`` / ``mode`` → team；
    - 顶层有 ``steps`` / ``workflow_agent`` → workflow；
    - 顶层有 ``filesystem`` / ``extra_messages`` / ``system_message`` → agent
      （agent 字段与 team 有重叠，按上述优先级兜底）。

    实体 ID 取响应中的 ``id``，base_url 按 ``_base_url_for_probed_endpoint`` 从
    endpoint 剥离。只使用 GET，不使用 POST 启动 run 来试类型。

    404 视为探测不到；401/403/405/5xx 与连接错误直接上抛，不能证明实体不存在；
    200 但响应不是 JSON 对象或缺少类型/ID 也返回 None。

    Args:
        agent: 数字员工配置。
        auth_token: 远端 Bearer 令牌；None 时不带认证头。

    Returns:
        唯一命中的目标；无法判定类型或缺少实体 ID 时返回 None。
    """
    endpoint = str(agent.endpoint).rstrip("/")
    if not endpoint:
        return None

    client = AgentOSClient(base_url=endpoint, timeout=_PROBE_TIMEOUT_SECONDS)
    headers = {"Authorization": f"Bearer {auth_token}"} if auth_token else None
    try:
        payload = await client._aget("", headers=headers)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 404:
            return None
        raise
    except JSONDecodeError:
        # 200 但不是 JSON（如网关返回 HTML）：无法判定，按探测不到处理。
        return None

    if not isinstance(payload, Mapping):
        return None
    kind = _detect_remote_kind(payload)
    remote_id = payload.get("id")
    if kind is None or not isinstance(remote_id, str) or not remote_id:
        return None

    return AgnoRemoteTarget(
        kind=kind,
        base_url=_base_url_for_probed_endpoint(endpoint, kind, remote_id),
        remote_id=remote_id,
    )


# 远程数字员工 HTTP 调用默认超时（httpx.Timeout 要求四字段全给或统一默认值）。
# - connect：10s，endpoint 不可达时快速失败，避免编排侧长时间挂等。
# - read：SSE 长连接"两次字节之间的最大空闲间隔"（非流总时长），从环境变量
#   ``DIGITAL_WORKER_HTTPX_READ_TIMEOUT`` 读取，默认 1800s。远端定期推送事件或
#   心跳即可重置计时器、不触发；仅当流彻底静默超过该值才判读超时。
# - write/pool：SSE 场景请求体小、连接池复用，沿用 agno 全局客户端默认 60s
#   （见 ``agno.utils.http.get_default_async_client``），这两个阶段不关键。
_DEFAULT_CONNECT_TIMEOUT = 10.0
_DEFAULT_READ_TIMEOUT = DigitalWorkerHttpSettings().read_timeout
_DEFAULT_WRITE_TIMEOUT = 60.0
_DEFAULT_POOL_TIMEOUT = 60.0


def _resolve_remote_timeout(timeout: float | httpx.Timeout | None) -> float | httpx.Timeout:
    """解析远程数字员工 HTTP 调用超时。

    调用方显式传入非 None 的 ``timeout`` 时原样返回，保留逐调用覆盖能力；
    为 None 时返回分阶段 ``httpx.Timeout``：connect 用 ``_DEFAULT_CONNECT_TIMEOUT``，
    read 从环境变量 ``DIGITAL_WORKER_HTTPX_READ_TIMEOUT`` 读取。

    返回的 ``httpx.Timeout`` 会被 agno ``AgentOSClient`` 原样作为 per-request
    timeout 传给 httpx（见 ``agno/client/os.py`` 各 ``timeout=self.timeout`` 处），
    从而对 SSE 流实现"连接快速失败、读容许长静默"的分阶段策略。write/pool 沿用
    ``_DEFAULT_WRITE_TIMEOUT``/``_DEFAULT_POOL_TIMEOUT``（60s，对齐 agno 全局客户端
    默认，见 ``agno.utils.http.get_default_async_client``）。

    仅适用于 agentos 协议路径（本项目远程数字员工均走 agentos）：a2a 协议下
    ``BaseRemote.get_a2a_client`` 会执行 ``int(self.timeout)``，``httpx.Timeout``
    对象无法强转，故 a2a 路径不应使用本默认值。

    Args:
        timeout: 调用方传入的超时，可为 float（标量，所有阶段统一）、
            ``httpx.Timeout``（分阶段）或 None。

    Returns:
        传给 ``RemoteAgent``/``RemoteTeam``/``RemoteWorkflow`` 的 timeout。
    """
    if timeout is not None:
        return timeout
    read_timeout = get_settings().http.digital_worker.read_timeout
    return httpx.Timeout(
        connect=_DEFAULT_CONNECT_TIMEOUT,
        read=read_timeout,
        write=_DEFAULT_WRITE_TIMEOUT,
        pool=_DEFAULT_POOL_TIMEOUT,
    )


def build_remote_runnable(
    target: AgnoRemoteTarget, timeout: float | httpx.Timeout | None = None
):
    """根据解析结果构造远程 runnable。

    ``timeout`` 为 None 时使用 ``_resolve_remote_timeout`` 给出的分阶段默认值，
    使 SSE 长连接在连接阶段快速失败、读阶段容许较长静默。
    """
    resolved_timeout = _resolve_remote_timeout(timeout)
    if target.kind == "agent":
        return RemoteAgent(base_url=target.base_url, agent_id=target.remote_id, timeout=resolved_timeout)
    if target.kind == "team":
        return RemoteTeam(base_url=target.base_url, team_id=target.remote_id, timeout=resolved_timeout)
    return RemoteWorkflow(base_url=target.base_url, workflow_id=target.remote_id, timeout=resolved_timeout)


def build_remote_timeout_with_read_override(
    read_seconds: float | None,
) -> float | httpx.Timeout | None:
    """构造"仅覆盖 read 阶段"的远程数字员工 HTTP 超时。

    用于会话级读超时（``session_state["session_timeout"]``，分钟→秒换算后）：
    仅替换 read 阶段为会话指定值，connect/write/pool 沿用全局默认，保持
    "连接快速失败、写/连接池沿用 agno 默认"的现有策略不变。

    Args:
        read_seconds: 会话级 read 超时（秒）。为 None 时返回 None，表示不覆盖、
            由 ``_resolve_remote_timeout`` 回退到全局默认（含环境变量
            ``DIGITAL_WORKER_HTTPX_READ_TIMEOUT`` 兜底）。

    Returns:
        - ``None``：``read_seconds`` 为 None，调用方应原样传 ``timeout=None``；
        - ``httpx.Timeout``：connect/write/pool 用全局默认、read 用会话指定值。
          返回非 None 时 ``_resolve_remote_timeout`` 会原样透传给 runnable。
    """
    if read_seconds is None:
        return None
    return httpx.Timeout(
        connect=_DEFAULT_CONNECT_TIMEOUT,
        read=read_seconds,
        write=_DEFAULT_WRITE_TIMEOUT,
        pool=_DEFAULT_POOL_TIMEOUT,
    )


def resolve_execution_timeout(
    timeout: float | httpx.Timeout | None,
    session_state: dict[str, Any] | None,
) -> float | httpx.Timeout | None:
    """统一首次执行超时，显式参数优先于会话读超时，缺失时由工厂采用全局默认。"""
    if timeout is not None:
        return timeout
    read_seconds = (
        session_state.get("_digital_worker_read_timeout_seconds")
        if session_state is not None else None
    )
    return build_remote_timeout_with_read_override(read_seconds)
