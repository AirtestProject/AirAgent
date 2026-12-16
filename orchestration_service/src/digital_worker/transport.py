"""远程 SSE 构造、background 降级与同一运行的断流续接。

本模块是「background 开启 / 400 降级 / ``/resume`` 重连」的唯一实现处；
``digital_worker.streaming`` 只在调用点保留指向本模块的简短说明。

background 开启条件（``stream_remote_run`` 中全部满足才启用）：
- 总开关 ``DIGITAL_WORKER_ENABLE_BACKGROUND``（见
  ``configuration.Configuration.digital_worker_enable_background``）；
- 非云端数字员工（``worker_type != "skills"``，识别见
  ``worker._ensure_skill_worker_available``）：其远端 arun 静默吞掉 background
  参数、仍产出原始事件对象，透传给 StreamingResponse 会触发
  ``RunStartedEvent.encode`` 崩溃；
- 非 ``RemoteWorkflow``：远端对 workflow 的 background 请求总是 400，按类型排除；
- 远端 agno >= 2.6.0（``/info`` 的 ``agno_version``）；
- 远端实体配有 DB（``db_id`` 非空）——background 依赖 DB 缓冲 detached run 事件；
- 非外部适配器 / 非沙箱 / 非不可判定实体（探测见
  ``capabilities.is_external_adapter_remote``）：仅探测为 ``False``（确认标准
  agno 实体）才保留，``True`` / ``None`` 均禁用——旧版外部适配器吞掉 background
  且不返回 400，400 降级兜底无效，探测失败时保留会直接 encode 崩溃；sandbox 实体
  还会先走 sandbox 路由、要求 durable queue。

need_auth 员工探测需带 auth_token；任一探测失败均禁用 background（回退普通请求），
不阻断 run。链式注册的 Remote* 实体（GET 配置代理底层真实实体、探测无法区分）由
``with_background_fallback`` 兜底：只有 400 命中 agno 三条固定拒绝文案（见
``_is_background_rejected``）且发生在首个事件产出前才降级重发——400 由
``raise_for_status`` 在 run 启动前返回，此时无任何事件，重发不会重复执行。识别取
精确白名单而非「detail 含 background 即降级」：宽松匹配会误伤回显请求体的网关
400、按策略拦截的中间层、含 "background-color" 的 HTML 错误页等；误降级可能让同一
指令二次执行（副作用重复、孤儿 background run 无法级联取消）或静默退化为
connection-bound 执行。白名单 miss 宁可 400 原样上抛。

``/resume`` 是同一 remote run 的续接而非重启：只回放 ``last_event_index`` 之后的
缓冲事件，再由后台 run 继续推送；故仅 ``background_active=True``（远端实际接受
background）且已拿到 remote_run_id 时才重连；降级后置 False——非 background run
绑定连接、断开即取消，无 buffer 可续。``with_resume_reconnect`` 用显式
``__anext__`` 驱动，把 try 限定在流迭代错误上，消费方处理事件时抛入的异常（如
``RunCancelledException``）会在 ``yield`` 处向外传播，不会被重连异常覆盖；
``/resume`` 发现 run 不可续或重试耗尽时重抛首个原始传输错误——run 已启动后的断流，
重试可能重复执行，「请求未送达可安全重试」的归类在此会误导用户。

重连阶段的错误口径与原始流不同（见 ``_is_reconnectable_transport_error``）：
原始流只把"连接真正断开"视为可续接，读超时留给外层按"数字员工卡死"处理；而
``/resume`` 重建流上的超时、429 与 5xx 都表示"这次续接没打通"，远端 run 仍在
继续，允许在重连预算内重试。否则断网尚未恢复时第一次建连超时就会放弃，
长时中断永远等不到恢复。重连等待按单次断开指数退避（默认约 90 秒预算），成功
续接后重置；整条流另有累计上限，避免"刚续上又断开"时无限重连。

读超时（默认 30 分钟无任何字节）不再直接结束运行：background 模式且已拿到
remote_run_id 时，立即做一次"确认式" ``/resume``。重建流自身有 120 秒无字节上限
（远端每 30 秒发心跳），确认失败即保留原 timeout 语义，因此不会又等一次 30 分钟。
旧版 agno（2.x）的数据库回放会忽略 ``last_event_index`` 并从 0 重新编号，客户端
检测到回放索引低于本地 floor 时判定不可续接并重抛原始错误，避免重复投递事件。

continue（``stream_remote_continue``）不启用 background / ``/resume``：远端
continue 复用同一 run_id（agno 按该 run_id 查回原 run 续跑），buffer 索引从 pause
前继续累计；而 continue 走普通 SSE 流、帧上没有 event_index，本地无权威索引可对齐
——断线后 /resume 会按 pause 前索引重放旧事件（含旧 RunPaused），重复触发 HITL 并
重复累计内容。初始 background 流已改为优先读事件上的 event_index（见
``streaming.iter_streaming_events``），但 continue 的 background 流另有跨 pause 的
索引语义，需单独验证后再放开；当前 continue 一律不发 background（run 绑定连接、
断开即取消，与旧行为一致）、不传 ``stream_resume_state``（不重连）。workflow 的
continue 在 HTTP SSE 下本就不读 background 字段（静默忽略）。

线上远端大多仍是 agno 2.x：其 continue 流不把批准后事件写入事件流，数据库回放也会
忽略 ``last_event_index`` 从 0 重排索引，因此 continue 的断线续接暂不开启。但"续跑
请求本身"仍需要重试——响应已被原子 claim 后，一次建连失败会让本轮永远停在已领取
但未续跑的状态。该重试由 ``recovery`` 统一组织，只在尚未交付事件且错误属于连接建立
失败 / 连接超时 / 429 时进行（请求未送达，远端仍是 paused）。
"""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, aclosing
from inspect import isawaitable
import json
import random
from typing import Any, AsyncIterator, Awaitable, Callable

from agno.utils.log import log_warning
import httpx

from digital_worker.diagnostics import RemoteStreamDiagnostics
from digital_worker.events import (
    runnable_entity_id,
    runnable_kind as _extract_runnable_kind,
)
from digital_worker.http_client import capture_stream_responses


# 重连预算（按"单次断开"计，成功续接后重置）：
# - 每次断开最多重连 6 次，退避 2→4→8→16→30→30 秒（约 90 秒），末次封顶 30 秒；
# - 抖动 ±20%：避免同一时刻断开的多个 run 在固定时间点集中重连，形成对远端的重连风暴；
# - 另有整条流的累计上限，防止连接持续抖动（每次续上又立刻断开）导致无限重连。
_RECONNECT_ATTEMPTS_PER_DISCONNECT = 6

_RECONNECT_TOTAL_ATTEMPTS = 12

_RECONNECT_BACKOFF_BASE_SECONDS = 2.0

_RECONNECT_BACKOFF_MULTIPLIER = 2.0

_RECONNECT_BACKOFF_MAX_SECONDS = 30.0

_RECONNECT_BACKOFF_JITTER_RATIO = 0.2

# 读超时后的一次性 /resume 确认：读超时既可能是静默断网也可能是远端卡死，错误本身
# 无法区分，故只做一次"确认式"续接；失败立即回到原 timeout 语义。单条流最多确认
# 3 次（每次读超时前都已静默足够久，正常不会触发上限）。
_POST_TIMEOUT_RESUME_MAX = 3

# /resume 重建流的空闲上限：background/resume 模式下远端每 30 秒发心跳注释，连续
# 两分钟没有任何字节说明这次重建没打通（或远端已不存在）。用它替代 30 分钟的读超时，
# 避免"等待确认"本身又变成一次长时间挂起。
_RESUME_STREAM_IDLE_TIMEOUT_SECONDS = 120.0


class RemoteStreamResumeState:
    """远程事件流是否处于可 /resume 重连的 background 模式。

    ``stream_remote_run`` 创建并写入 ``background_active``；
    ``iter_streaming_events`` 在断线时读取，决定是否发起 /resume。仅在远端实际
    接受 background 后才为 True，400 降级后置 False（见模块 docstring）。
    """

    def __init__(self) -> None:
        self.background_active = False
        self.background_reason = "not_enabled"


class _RunNotResumableError(Exception):
    """远程 run 无法通过 /resume 续传（已结束 / 不在 buffer / 缺远程实体信息）。"""


class _ResumeStreamIdleTimeout(Exception):
    """重建流连续无任何字节（含心跳）：本次 /resume 没打通。"""


def _is_background_rejected(exc: BaseException) -> bool:
    """识别远端拒绝 background 参数的 400 响应。

    只精确匹配 agno 的三条固定拒绝文案（为什么不能宽松匹配见模块 docstring）：
    - 链式注册的 Remote* 实体：``Background execution is not supported for remote ...``；
    - 实体未配 DB：``Background execution requires a database ...``；
    - sandbox 实体缺 durable queue：``Sandbox API execution requires a durable queue ...``
      （不是 background 参数本身被拒，但同属已知能力不满足，避免当业务错误上抛）。

    依赖数字员工专用连接池的错误响应预读钩子
    （``digital_worker.http_client._read_error_body``）：agno 的流式请求在
    ``async with client.stream(...)`` 内 ``raise_for_status()``，响应关闭时 body 未读
    会抛 ``httpx.ResponseNotRead``；专用池把 ``>=400`` 的 body 预读缓存，此处才能稳定
    读到 ``detail``。body 仍不可读时按「无法识别」返回 False、400 原样上抛。
    """
    if not isinstance(exc, httpx.HTTPStatusError) or exc.response is None:
        return False
    if exc.response.status_code != 400:
        return False
    try:
        body = exc.response.json()
        detail = body.get("detail", "") if isinstance(body, dict) else str(body)
    except Exception:  # noqa: BLE001 —— json 解析失败退化为读原文
        try:
            detail = exc.response.text or ""
        except Exception:  # noqa: BLE001 —— body 未读（流式响应已关闭）时不可识别
            return False
    lowered = str(detail).lower()
    return (
        "background execution is not supported for remote" in lowered
        or "background execution requires a database" in lowered
        or "sandbox api execution requires a durable queue" in lowered
    )


def _is_read_timeout_error(exc: BaseException) -> bool:
    """是否为远端事件流读超时（静默断网与远端卡死无法从错误本身区分）。"""
    if isinstance(exc, httpx.ReadTimeout):
        return True
    from agno.exceptions import RemoteServerUnavailableError

    return isinstance(exc, RemoteServerUnavailableError) and isinstance(
        getattr(exc, "original_error", None), httpx.ReadTimeout
    )


def _is_reconnectable_transport_error(
    exc: BaseException, *, on_resume_stream: bool = False
) -> bool:
    """是否属于可触发 /resume 重连的网络错误。

    判定按"错误发生在哪条流上"分两档，因为两条流的失败含义不同：

    - 原始流（``on_resume_stream=False``）：沿用原有口径，只有连接真正断开
      （``httpx.NetworkError`` / ``httpx.ProtocolError`` 及其子类，以及 agno 包装的
      同源错误）才续接。``ReadTimeout`` 在 ``iter_streaming_events`` 外层按"数字员工
      卡死"转 timeout 终态，不在本层重连；``ConnectTimeout`` 等重连阶段超时同样
      保持原外层处理。
    - 重建出来的 /resume 流（``on_resume_stream=True``）：此时远端 run 仍在执行，
      /resume 只是同一运行的传输续接（不会重启任务），因此超时、429 与 5xx 都值得
      在重连预算内重试——它们通常说明这次重建没打通或网关暂不可用。4xx（鉴权 /
      配置）与"run 不可续"仍视为不可恢复。

    背景：断网期间第一次 /resume 往往以 ``ConnectTimeout`` 或网关 5xx 结束，若按
    原始流口径直接上抛，重连预算只用了 1 次就放弃，长时断网永远无法恢复。
    """
    # 重建流空闲超时是本模块自己的 liveness 判据，只会由 /resume 流抛出；
    # 它表示"这次重建没打通"，与其他超时一样按可重试处理。
    if isinstance(exc, _ResumeStreamIdleTimeout):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        if not on_resume_stream or exc.response is None:
            return False
        status = exc.response.status_code
        return status == 429 or 500 <= status < 600
    if isinstance(exc, httpx.TimeoutException):
        return on_resume_stream
    if isinstance(exc, httpx.TransportError):
        return True
    # agno 客户端把 ConnectError/ConnectTimeout/TimeoutException 包装为
    # RemoteServerUnavailableError（original_error 保留底层 httpx 异常）。
    from agno.exceptions import RemoteServerUnavailableError

    if isinstance(exc, RemoteServerUnavailableError):
        original = getattr(exc, "original_error", None)
        if not isinstance(original, httpx.TransportError):
            return False
        if on_resume_stream:
            return True
        return not isinstance(original, httpx.TimeoutException)
    return False


async def _aclose_safe(stream: Any) -> None:
    """安全关闭事件流生成器；已关闭 / 非生成器时静默跳过。"""
    if stream is not None and hasattr(stream, "aclose"):
        try:
            await stream.aclose()
        except Exception:  # noqa: BLE001
            pass


def _reconnect_delay(attempt: int) -> float:
    """计算第 ``attempt`` 次重连前的退避秒数（从 1 起，指数退避 + 抖动）。

    公式 ``min(base * multiplier ** (attempt - 1), max)``，再叠加 ±20% 的随机抖动：
    同时断开的大量 run 不应在固定时间点一起重连。抖动只改变等待分布，不改变尝试
    次数上限与封顶值。
    """
    base = min(
        _RECONNECT_BACKOFF_BASE_SECONDS
        * _RECONNECT_BACKOFF_MULTIPLIER ** (attempt - 1),
        _RECONNECT_BACKOFF_MAX_SECONDS,
    )
    jitter = base * _RECONNECT_BACKOFF_JITTER_RATIO
    return max(0.0, base + random.uniform(-jitter, jitter))


def _resume_endpoint_prefix_and_parser(runnable: Any) -> tuple[str, Any]:
    """按 runnable 类型解析远程 /resume 端点前缀与事件工厂。"""
    from agno.run.agent import run_output_event_from_dict
    from agno.run.team import team_run_output_event_from_dict
    from agno.run.workflow import workflow_run_output_event_from_dict

    kind = _extract_runnable_kind(runnable)
    entity_id = runnable_entity_id(runnable)
    if not entity_id:
        raise _RunNotResumableError("无法解析远程实体 ID，不能 /resume")
    if kind == "team":
        return f"/teams/{entity_id}/runs", team_run_output_event_from_dict
    if kind == "workflow":
        return f"/workflows/{entity_id}/runs", workflow_run_output_event_from_dict
    return f"/agents/{entity_id}/runs", run_output_event_from_dict


def build_resume_stream(
    *,
    runnable: Any,
    remote_run_id: str,
    last_event_index: int,
    session_id: str | None,
    auth_token: str | None,
    idle_timeout: float | None = _RESUME_STREAM_IDLE_TIMEOUT_SECONDS,
) -> AsyncIterator[tuple[int | None, Any]]:
    """构造远程 ``/resume`` 事件流，产出 ``(event_index, event)``。

    ``/resume`` 会先回放 ``last_event_index`` 之后已缓冲的事件，再订阅实时事件流。
    后台模式下远端用 ``format_sse_event_with_index`` 把 ``event_index`` 内嵌进 SSE
    数据，此处从原始行解析捕获，作为后续重连的去重边界。

    跳过心跳注释行与 ``replay`` / ``catch_up`` 元事件；命中 ``error`` 元事件（run
    不在 buffer / 不可续传）抛 ``_RunNotResumableError``，由重连循环识别为"无重连
    意义"，停止重试并重抛原始连接错误。

    ``idle_timeout`` 是整条重建流的"无任何字节"上限（含心跳与元事件帧）：远端在
    background/resume 模式下每 30 秒发心跳，连续静默说明这次重建没打通，抛
    ``_ResumeStreamIdleTimeout`` 交重连循环处理，避免又等一次 30 分钟的读超时。
    """
    client = getattr(runnable, "agentos_client", None)
    if client is None:
        raise _RunNotResumableError("runnable 无 agentos_client，不能 /resume")
    prefix, parser = _resume_endpoint_prefix_and_parser(runnable)
    endpoint = f"{prefix}/{remote_run_id}/resume"
    data: dict[str, Any] = {"last_event_index": last_event_index}
    if session_id:
        data["session_id"] = session_id
    # ``_get_auth_headers`` 定义在 BaseRemote（即 runnable）上，AgentOSClient
    # 没有该方法；此处曾误写在 client 上导致重连时 AttributeError。
    headers = runnable._get_auth_headers(auth_token)
    raw_stream = client._astream_post_form_data(endpoint, data, headers=headers)

    async def _iter() -> AsyncIterator[tuple[int | None, Any]]:
        try:
            while True:
                try:
                    if idle_timeout is None:
                        line = await raw_stream.__anext__()
                    else:
                        line = await asyncio.wait_for(
                            raw_stream.__anext__(), timeout=idle_timeout
                        )
                except StopAsyncIteration:
                    return
                except asyncio.TimeoutError as exc:
                    raise _ResumeStreamIdleTimeout(
                        f"/resume 流 {idle_timeout:.0f}s 内无任何数据（含心跳）"
                    ) from exc
                if not line or line.startswith(":") or not line.startswith("data: "):
                    continue
                try:
                    event_dict = json.loads(line[6:])
                except json.JSONDecodeError:
                    continue
                event_type = event_dict.get("event", "")
                if event_type in ("replay", "catch_up"):
                    continue
                if event_type == "error":
                    raise _RunNotResumableError(
                        f"远程 /resume 返回 error，run 不可续传: {event_dict.get('error', '')}"
                    )
                event_index = event_dict.get("event_index")
                try:
                    event = parser(event_dict)
                except ValueError:
                    continue
                yield event_index, event
        finally:
            # 空闲超时/取消会打断 raw_stream 的读取；关闭失败不能覆盖真正的失败原因。
            await _aclose_safe(raw_stream)

    return _iter()


async def with_background_fallback(
    factory_with_bg: Callable[[], AsyncIterator[Any]],
    factory_without_bg: Callable[[], AsyncIterator[Any]],
    resume_state: RemoteStreamResumeState,
    *,
    label: str,
    before_fallback: Callable[[], Awaitable[None]] | None = None,
) -> AsyncIterator[Any]:
    """带 background 首发；400 被拒且尚未产出事件时降级为普通请求重发。

    降级后 ``resume_state.background_active`` 置 False，断线不再尝试 /resume
    （见模块 docstring）。

    ``before_fallback``：真正调用降级工厂之前的窄异步钩子（记忆重发身份切换）。
    只有命中背景拒绝分支才 await；它不属于第二套工厂机制，工厂本身仍由调用方
    在钩子完成后创建。
    """
    primary = factory_with_bg()
    emitted = False
    try:
        async with aclosing(primary):
            async for item in primary:
                emitted = True
                yield item
    except httpx.HTTPStatusError as exc:
        if _is_background_rejected(exc) and not emitted:
            log_warning(f"远程不支持 background，降级为普通请求重发 {label}: {exc}")
            if before_fallback is not None:
                await before_fallback()
            resume_state.background_active = False
            resume_state.background_reason = "remote_rejected"
            async with aclosing(factory_without_bg()) as fallback:
                async for item in fallback:
                    yield item
            return
        raise


async def with_resume_reconnect(
    stream: Any,
    *,
    resume_state: RemoteStreamResumeState | None,
    reconnect_factory: Callable[[], AsyncIterator[Any]],
    can_reconnect: Callable[[], bool],
    last_received_index: Callable[[], int] | None = None,
    diagnostics: RemoteStreamDiagnostics | None = None,
) -> AsyncIterator[Any]:
    """消费事件流；遇到可重连的网络错误时用 /resume 重建流继续。

    仅当 ``resume_state.background_active=True`` 且 ``can_reconnect()`` 为真时才
    重连，否则原样上抛。单次断开最多重连 ``_RECONNECT_ATTEMPTS_PER_DISCONNECT`` 次，
    按指数退避（``_reconnect_delay``）；重连成功并收到首个事件后重置单次断开预算，
    整条流另有 ``_RECONNECT_TOTAL_ATTEMPTS`` 累计上限。

    读超时的处理与连接断开不同：读超时既可能是静默断网（无 RST）也可能是远端卡死，
    错误本身区分不了，故只做一次"确认式"续接——立即 /resume 一次，若它在空闲上限内
    没有任何数据（含心跳）或直接失败，就保留原 timeout 语义、不再等待。这样既不会
    在 30 分钟挂起后又永远失去可取回的结果，也不会在失效连接上反复长时间尝试。

    ``last_received_index`` 返回本地已处理到的权威事件索引；/resume 流若从更小的
    索引开始回放，说明远端忽略了 floor（agno 2.x 的数据库回放会从 0 重新编号），
    继续消费会重复投递事件与内容，因此按"不可续接"处理并重抛原始错误。

    ``reconnect_factory`` 返回 /resume 事件流（产出 ``(event_index, event)``）。
    run 不可续或重试耗尽时重抛首个触发重连的原始传输错误，消费方抛入的异常不被
    覆盖——原因与语义见模块 docstring。
    """
    # 本次断开已用掉的重连次数；成功收到重连流首个事件后归零，下一次断开重新计。
    reconnect_attempts = 0
    # 整条流累计重连次数；不归零，用于兜住"刚续上又断开"的持续抖动。
    total_reconnect_attempts = 0
    original_transport_exc: BaseException | None = None
    # 当前消费的事件流是否已是 /resume 重建出来的流：决定传输错误的可重试口径。
    on_resume_stream = False
    # 刚重建流、还没收到首个事件：收到即视为本次断开已恢复。
    awaiting_resumed_event = False
    # 读超时后的那次 /resume 是"确认式"尝试：失败立即回到原 timeout 语义，
    # 不消耗重连预算、不再退避等待。
    single_shot_resume = False
    post_timeout_resumes = 0

    def log_failure(exc: BaseException, reason: str, action: str = "stop") -> None:
        """在替换原始异常前记录本次故障及实际决策。"""
        if diagnostics is not None:
            diagnostics.emit(
                "stream_failed", exc=exc, resume_action=action, reason=reason,
                reconnect_attempts=reconnect_attempts,
                total_reconnect_attempts=total_reconnect_attempts,
                timeout_confirmations=post_timeout_resumes,
            )

    def unavailable_reason() -> str:
        """说明缺少哪项续接条件，不把未启用误写成远端不支持。"""
        if resume_state is None or not resume_state.background_active:
            return "background_disabled"
        if not can_reconnect():
            return "remote_run_id_missing"
        return "attempts_exhausted"

    async with AsyncExitStack() as responses:
        try:
            while True:
                try:
                    with capture_stream_responses(
                        responses,
                        diagnostics.observe_response if diagnostics is not None else None,
                    ):
                        item = await stream.__anext__()
                    # 重建流若从更小的索引开始，说明远端忽略了本地 floor（旧版数据库
                    # 回放会重排索引）：继续消费会重复投递已交付事件，按不可续接处理。
                    if (
                        on_resume_stream
                        and last_received_index is not None
                        and isinstance(item, tuple)
                        and len(item) == 2
                        and isinstance(item[0], int)
                    ):
                        floor = last_received_index()
                        if item[0] <= floor:
                            raise _RunNotResumableError(
                                f"/resume 流从索引 {item[0]} 回放，低于本地已处理索引 "
                                f"{floor}，不能安全续接"
                            )
                except StopAsyncIteration:
                    if single_shot_resume and original_transport_exc is not None:
                        # 确认式 /resume 没有回放任何事件就结束：无法证明远端已完成，
                        # 保留原 timeout 语义，不能当作正常完成。
                        log_failure(original_transport_exc, "confirmation_empty_stream")
                        raise original_transport_exc from None
                    return
                except _RunNotResumableError as exc:
                    log_failure(exc, "run_not_resumable")
                    if original_transport_exc is not None:
                        raise original_transport_exc from None
                    raise
                except Exception as exc:  # noqa: BLE001 —— 仅捕获流迭代错误
                    if single_shot_resume:
                        log_failure(exc, "confirmation_failed")
                        # 确认式续接只给一次机会：失败立即回到原 timeout 语义。
                        if original_transport_exc is not None:
                            raise original_transport_exc from None
                        raise
                    if _is_read_timeout_error(exc):
                        if (
                            post_timeout_resumes < _POST_TIMEOUT_RESUME_MAX
                            and resume_state is not None
                            and resume_state.background_active
                            and can_reconnect()
                        ):
                            post_timeout_resumes += 1
                            log_failure(exc, "read_timeout_confirmation", "resume")
                            if original_transport_exc is None:
                                original_transport_exc = exc
                            log_warning(
                                "digital_worker 事件流读超时，立即做一次确认式 /resume"
                                "（第 %d/%d 次）: %s",
                                post_timeout_resumes,
                                _POST_TIMEOUT_RESUME_MAX,
                                exc,
                            )
                            await _aclose_safe(stream)
                            await responses.aclose()
                            if diagnostics is not None:
                                diagnostics.start_resume()
                                diagnostics.emit("resume_started")
                            # 不等待：读超时前已经静默足够久，立即确认远端是否还能续接。
                            try:
                                stream = reconnect_factory()
                                if isawaitable(stream):
                                    stream = await stream
                            except _RunNotResumableError as resume_exc:
                                log_failure(resume_exc, "run_not_resumable")
                                raise original_transport_exc from None
                            except Exception as resume_exc:
                                log_failure(resume_exc, "resume_setup_failed")
                                raise
                            on_resume_stream = True
                            awaiting_resumed_event = True
                            single_shot_resume = True
                            continue
                        # 未启用 background / 没有 run_id / 确认次数用尽：
                        # 保持"数字员工卡死"的原有超时语义。
                        log_failure(exc, unavailable_reason())
                        raise
                    if not _is_reconnectable_transport_error(
                        exc, on_resume_stream=on_resume_stream
                    ):
                        log_failure(exc, "error_not_reconnectable")
                        if original_transport_exc is not None:
                            raise original_transport_exc from None
                        raise
                    if resume_state is None or not resume_state.background_active:
                        log_failure(exc, "background_disabled")
                        raise
                    if not can_reconnect():
                        log_failure(exc, "remote_run_id_missing")
                        raise
                    if (
                        reconnect_attempts >= _RECONNECT_ATTEMPTS_PER_DISCONNECT
                        or total_reconnect_attempts >= _RECONNECT_TOTAL_ATTEMPTS
                    ):
                        log_failure(exc, "attempts_exhausted")
                        if original_transport_exc is not None:
                            raise original_transport_exc
                        raise
                    if original_transport_exc is None:
                        original_transport_exc = exc
                    reconnect_attempts += 1
                    total_reconnect_attempts += 1
                    log_failure(exc, "transport_disconnected", "resume")
                    delay = _reconnect_delay(reconnect_attempts)
                    log_warning(
                        "digital_worker 事件流断开，%.1fs 后尝试 /resume 重连"
                        "（本次断开 %d/%d，累计 %d/%d）: %s",
                        delay,
                        reconnect_attempts,
                        _RECONNECT_ATTEMPTS_PER_DISCONNECT,
                        total_reconnect_attempts,
                        _RECONNECT_TOTAL_ATTEMPTS,
                        exc,
                    )
                    await _aclose_safe(stream)
                    await responses.aclose()
                    await asyncio.sleep(delay)
                    if diagnostics is not None:
                        diagnostics.start_resume()
                        diagnostics.emit("resume_started")
                    try:
                        stream = reconnect_factory()
                        if isawaitable(stream):
                            stream = await stream
                    except _RunNotResumableError as resume_exc:
                        log_failure(resume_exc, "run_not_resumable")
                        if original_transport_exc is not None:
                            raise original_transport_exc from None
                        raise
                    except Exception as resume_exc:
                        log_failure(resume_exc, "resume_setup_failed")
                        raise
                    on_resume_stream = True
                    awaiting_resumed_event = True
                    continue
                # 重连流已确认可继续消费：本次断开的退避预算重新计。
                # 放在 yield 之前，避免消费方提前关闭时跳过预算重置。
                if awaiting_resumed_event:
                    if diagnostics is not None:
                        diagnostics.emit("resume_recovered")
                    awaiting_resumed_event = False
                    single_shot_resume = False
                    reconnect_attempts = 0
                if diagnostics is not None:
                    diagnostics.observe_event(item)
                yield item
        finally:
            await _aclose_safe(stream)
