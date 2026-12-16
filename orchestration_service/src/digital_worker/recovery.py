# coding=utf-8
"""数字员工执行错误识别与恢复（受控重试）模块。

本模块把数字员工执行链路上可能出现的错误统一归入 ``ErrorKind``，并提供一个
``with_recovery`` 异步生成器包装器：对可恢复错误按配置自动重试（次数 + 退避），
对不可恢复错误原样透传 / 抛出。直连（``digital_worker_proxy_agent``）与编排
（``tools.task_tools``）两条路径共用同一套识别与重试逻辑，仅在接入点不同。

设计考量：
- 错误识别与重试策略集中在单一模块，避免两条执行路径各自维护一份"哪些错误
  可恢复"的判断（此前 ConnectTimeout 在 runtime 被误归入不可重试的 timeout 桶，
  详见 ``digital_worker.streaming.iter_streaming_events`` 的收窄）。
- **仅在尚未透传任何事件时重试**（``emitted_any`` 守卫）：即使错误属于可重试
  集合，一旦远端已开始执行并产出事件，重试会导致重复透传与远端重复执行，故不再
  自动重试。该守卫与"可重试集合限定为远端尚未开始执行"构成双层防线，并天然
  拦截"已进入 HITL / 已产出内容"后的重试。
- 数字员工自身 ``RunError``（已开始执行）默认不可恢复，编排下由主 Agent 决策。
- 可重试集合限定为连接建立前失败（``ConnectError`` / ``ConnectTimeout``）与
  HTTP 429 限流拒绝。HTTP 5xx 可能是远端接受任务后网关丢失响应，缺少幂等协议时
  不能因尚未收到事件就重启。``STREAM_INTERRUPT``（连接已建立、远端可能已开始执行）
  等其余错误一律不可恢复——此时重试会在同一 session 上并发启动第二个 run，
  重复执行副作用不可控（详见 ``_DEFAULT_POLICIES``）。
- 配置直接定义在本模块（``_DEFAULT_POLICIES`` 策略表 + 模块级默认常量），
  无需环境变量覆盖；调整默认行为改代码即可。
"""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from dataclasses import dataclass
from enum import StrEnum
from inspect import isawaitable
from typing import Any, AsyncIterator, Callable

import httpx
from agno.run.cancel import araise_if_cancelled
from agno.utils.log import log_warning

from digital_worker.types import DigitalWorkerTerminalState


# ---------------------------------------------------------------------------
# 错误类型
# ---------------------------------------------------------------------------


class ErrorKind(StrEnum):
    """数字员工执行链路中的错误类型。"""

    CONNECT_ERROR = "connect_error"        # 连接失败（拒绝 / DNS / 不可达）
    CONNECT_TIMEOUT = "connect_timeout"    # 连接超时（ConnectTimeout）
    READ_TIMEOUT = "read_timeout"          # 读超时（SSE 流静默，数字员工卡死）
    STREAM_INTERRUPT = "stream_interrupt"  # 流中断（ReadError / RemoteProtocolError）
    HTTP_4XX = "http_4xx"                  # 4xx（鉴权 / 配置类）
    CONFIG_ERROR = "config_error"          # 员工配置无法解析（如 endpoint 未声明远端类型）
    HTTP_429 = "http_429"                  # 限流
    HTTP_5XX = "http_5xx"                  # 服务端 5xx
    WORKER_ERROR = "worker_error"          # 数字员工自身运行错误（RunError 终态）
    EMPTY_STREAM = "empty_stream"          # 空流（无完成事件）
    UNAVAILABLE = "unavailable"            # 数字员工不可用
    CANCELLED = "cancelled"                # 主动取消
    OTHER = "other"                        # 无法识别


# ---------------------------------------------------------------------------
# 配置：直接定义在本模块（无需环境变量覆盖，调整默认行为改代码即可）
# ---------------------------------------------------------------------------


DEFAULT_RETRY_ENABLED = True
DEFAULT_MAX_RETRIES = 2
DEFAULT_BACKOFF_BASE_SECONDS = 0.5
DEFAULT_BACKOFF_MULTIPLIER = 2.0
DEFAULT_BACKOFF_MAX_SECONDS = 8.0


@dataclass(frozen=True)
class RetryPolicy:
    """单类错误的可恢复性与退避开关。

    ``recoverable=False`` 表示该错误类型不可恢复，直接失败；``backoff=False``
    表示重试不退避（立即重试）。
    """

    recoverable: bool = False
    backoff: bool = True


# 默认策略表：错误类型 → 可恢复性 + 退避。修改此处即可调整默认行为。
#
# 可重试集合严格限定为"远端必然尚未开始执行 run"的错误：
#   - ConnectError / ConnectTimeout：连接建立前失败，请求未送达，远端未启动 run；
#   - HTTP 429：请求被限流拒绝。
# 上述错误重试安全（无重复副作用）。其余一律不可重试：
#   - STREAM_INTERRUPT：连接已建立、远端可能已开始执行，一旦重试会在同一
#     session 上并发启动第二个 run，副作用不可控；
#   - 已开始执行的业务错误（WORKER_ERROR）、数字员工卡死（READ_TIMEOUT）、
#     配置/鉴权（HTTP_4XX）、不可用（UNAVAILABLE）等，重试无意义。
_DEFAULT_POLICIES: dict[ErrorKind, RetryPolicy] = {
    # 连接建立前失败，远端未启动 run，可安全重试
    ErrorKind.CONNECT_ERROR: RetryPolicy(recoverable=True),
    ErrorKind.CONNECT_TIMEOUT: RetryPolicy(recoverable=True),
    ErrorKind.HTTP_429: RetryPolicy(recoverable=True),
    ErrorKind.HTTP_5XX: RetryPolicy(recoverable=False),
    # 其余一律不可恢复
    ErrorKind.STREAM_INTERRUPT: RetryPolicy(recoverable=False),
    ErrorKind.READ_TIMEOUT: RetryPolicy(recoverable=False),
    ErrorKind.HTTP_4XX: RetryPolicy(recoverable=False),
    ErrorKind.CONFIG_ERROR: RetryPolicy(recoverable=False),
    ErrorKind.WORKER_ERROR: RetryPolicy(recoverable=False),
    ErrorKind.EMPTY_STREAM: RetryPolicy(recoverable=False),
    ErrorKind.UNAVAILABLE: RetryPolicy(recoverable=False),
    ErrorKind.CANCELLED: RetryPolicy(recoverable=False),
    ErrorKind.OTHER: RetryPolicy(recoverable=False),
}


# ---------------------------------------------------------------------------
# 错误识别
# ---------------------------------------------------------------------------


def classify_exception(exc: BaseException) -> ErrorKind:
    """把执行链路抛出的异常归入 ``ErrorKind``；无法识别归 ``OTHER``。

    agno OS 客户端把 ``ConnectError`` / ``ConnectTimeout`` / ``TimeoutException``
    包装为 ``RemoteServerUnavailableError``（``original_error`` 保留底层 httpx
    异常），``HTTPStatusError`` 与 ``ReadError`` / ``RemoteProtocolError`` 原样
    外抛。本函数逐层拆解：
    - ``RunCancelledException`` → cancelled（永不重试）；
    - ``httpx.HTTPStatusError`` → 按状态码（429 / 5xx / 其他 4xx）；
    - 原始 httpx 传输异常（未包装时）→ 按具体类型细分（连接 / 超时 / 流中断）；
    - ``RemoteServerUnavailableError`` → 按 ``original_error`` 细分
      （ConnectError / ConnectTimeout / ReadTimeout / 其余 TimeoutException）；
    - 其他（含历史异常类型 DrainingError 等）→ other。
    """
    # ``agno.exceptions`` 就地导入，避免顶层 import 循环或可选依赖问题。
    from agno.exceptions import RemoteServerUnavailableError, RunCancelledException

    if isinstance(exc, RunCancelledException):
        return ErrorKind.CANCELLED

    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code if exc.response is not None else 0
        if status == 429:
            return ErrorKind.HTTP_429
        if 500 <= status < 600:
            return ErrorKind.HTTP_5XX
        return ErrorKind.HTTP_4XX

    # 原始 httpx 传输异常（未被 agno 包装时）：细分连接 / 超时 / 流中断
    if isinstance(exc, httpx.ConnectTimeout):
        return ErrorKind.CONNECT_TIMEOUT
    if isinstance(exc, httpx.ConnectError):
        return ErrorKind.CONNECT_ERROR
    if isinstance(exc, httpx.ReadTimeout):
        return ErrorKind.READ_TIMEOUT
    if isinstance(exc, httpx.TimeoutException):
        return ErrorKind.STREAM_INTERRUPT
    if isinstance(exc, httpx.RequestError):
        return ErrorKind.STREAM_INTERRUPT

    if isinstance(exc, RemoteServerUnavailableError):
        original = getattr(exc, "original_error", None)
        if isinstance(original, httpx.ConnectError):
            return ErrorKind.CONNECT_ERROR
        if isinstance(original, httpx.ConnectTimeout):
            return ErrorKind.CONNECT_TIMEOUT
        if isinstance(original, httpx.ReadTimeout):
            return ErrorKind.READ_TIMEOUT
        if isinstance(original, httpx.TimeoutException):
            # WriteTimeout / PoolTimeout：传输阶段超时，按流中断处理
            return ErrorKind.STREAM_INTERRUPT
        return ErrorKind.UNAVAILABLE

    # 应用优雅关闭/下线（历史异常类型）：本进程已不再有抛出点，保留该分类是为了让
    # "全链路错误有唯一归属"保持完备（未来任何抛出点都有稳定归类）。本地延迟导入避免
    # 顶部引入 utils.graceful_shutdown（fastapi 等）加重模块加载成本。
    from utils.graceful_shutdown import DrainingError

    if isinstance(exc, DrainingError):
        return ErrorKind.UNAVAILABLE

    return ErrorKind.OTHER


def classify_terminal_state(terminal: DigitalWorkerTerminalState) -> ErrorKind | None:
    """把 ``DigitalWorkerTerminalState`` 归入 ``ErrorKind``。

    ``completed`` 是正常终态（非错误，返回 None）；``cancelled`` / ``timeout``
    为主动取消 / 数字员工卡死，均不可自动重试。``error`` 终态按是否已开始执行
    区分：``last_event`` 非空表示数字员工已运行并失败（worker_error，默认不可
    自动重试，避免重复副作用）；``DIGITAL_WORKER_UNAVAILABLE`` 为不可用；
    ``DIGITAL_WORKER_TARGET_UNRESOLVED`` 为目标类型配置无法解析；已拿到
    remote_run_id 或有部分内容但流提前结束（数字员工离线 / 网关正常关闭事件流、
    未抛异常也无完成事件）归 stream_interrupt；其余完全无输出场景归 empty_stream。
    """
    if terminal.status == "cancelled":
        return ErrorKind.CANCELLED
    if terminal.status == "timeout":
        return ErrorKind.READ_TIMEOUT
    if terminal.status == "error":
        if terminal.last_event is not None:
            return ErrorKind.WORKER_ERROR
        if terminal.error_message and "DIGITAL_WORKER_UNAVAILABLE" in terminal.error_message:
            return ErrorKind.UNAVAILABLE
        if (
            terminal.error_message
            and "DIGITAL_WORKER_TARGET_UNRESOLVED" in terminal.error_message
        ):
            return ErrorKind.CONFIG_ERROR
        # run 已启动过（拿到远程 run_id / 已流式部分内容）却无完成/错误事件即
        # 结束：本质是"运行过程中连接中断"，文案须带"远端可能已执行到一半、重试
        # 可能重复"的警示；与从未产出任何事件的空流区分，避免误报"未返回输出"。
        if terminal.remote_run_id or terminal.accumulated_content:
            return ErrorKind.STREAM_INTERRUPT
        return ErrorKind.EMPTY_STREAM
    return None


# ---------------------------------------------------------------------------
# 恢复（受控重试）
# ---------------------------------------------------------------------------


def _compute_backoff_delay(
    base: float,
    multiplier: float,
    maximum: float,
    retry_number: int,
    enabled: bool,
) -> float:
    """计算第 ``retry_number`` 次重试的退避秒数（retry_number 从 1 起）。

    公式 ``min(base * multiplier ** (retry_number - 1), maximum)``；
    ``enabled=False`` 时返回 0（立即重试）。
    """
    if not enabled:
        return 0.0
    return min(base * (multiplier ** (retry_number - 1)), maximum)


def _resolve_policy(
    kind: ErrorKind,
    policy_override: dict[ErrorKind, RetryPolicy] | None,
) -> RetryPolicy | None:
    """解析某错误类型的重试策略：优先用调用方覆盖，否则用模块默认表。"""
    if policy_override is not None and kind in policy_override:
        return policy_override[kind]
    return _DEFAULT_POLICIES.get(kind)


async def with_recovery(
    factory: Callable[[], AsyncIterator[Any]],
    *,
    policy_override: dict[ErrorKind, RetryPolicy] | None = None,
    parent_run_id: str | None = None,
) -> AsyncIterator[Any]:
    """包装一个异步生成器工厂，对可恢复错误受控重试。

    Args:
        factory: 无参 callable，每次调用返回一个新的 async generator（重新发起
            一次远程数字员工执行）。重试时重新调用以重建 runnable 与 HTTP 调用。
        policy_override: 覆盖默认策略的错误类型 → RetryPolicy 映射（特殊场景 /
            测试用；默认为 ``None`` 使用模块默认表）。
        parent_run_id: 父 run_id，用于重试间取消感知；父已取消时通过
            ``araise_if_cancelled`` 抛出 ``RunCancelledException`` 终止重试。

    Yields:
        透传被包装流的事件；可恢复错误自动重试（次数 + 退避由模块配置控制）；
        不可恢复错误原样外抛异常或透传 ``DigitalWorkerTerminalState`` 终态。

    设计考量：
    - ``emitted_any`` 守卫：仅在尚未透传任何事件时重试。即使错误属于可重试集合
      （见模块 docstring，仅"远端尚未开始执行 run"的错误），一旦远端已开始执行
      并产出事件，不再自动重试，避免重复透传与远端重复执行。
    - 已取消（cancelled 终态 / ``RunCancelledException``）永不重试。
    - 每次 attempt 结束后对生成的 stream 执行 ``aclose()``，避免悬挂生成器；
      重试前经 ``araise_if_cancelled`` 感知父取消，中止重试并让取消正确上抛。
    """
    if not DEFAULT_RETRY_ENABLED:
        async with aclosing(factory()) as stream:
            async for item in stream:
                yield item
        return

    max_retries = DEFAULT_MAX_RETRIES
    backoff_base = DEFAULT_BACKOFF_BASE_SECONDS
    backoff_multiplier = DEFAULT_BACKOFF_MULTIPLIER
    backoff_max = DEFAULT_BACKOFF_MAX_SECONDS

    attempt = 0
    while True:
        emitted_any = False
        terminal: DigitalWorkerTerminalState | None = None
        exc: BaseException | None = None
        kind: ErrorKind | None = None
        stream: Any = None
        try:
            stream = factory()
            if isawaitable(stream):
                stream = await stream
            while True:
                try:
                    item = await stream.__anext__()
                except StopAsyncIteration:
                    return
                except Exception as err:  # noqa: BLE001
                    # asyncio.CancelledError 是 BaseException，不会被吞，自然上抛
                    exc = err
                    kind = classify_exception(err)
                    break
                if isinstance(item, DigitalWorkerTerminalState):
                    terminal = item
                    kind = classify_terminal_state(item)
                    break
                emitted_any = True
                yield item
        except Exception as err:  # noqa: BLE001 - factory() 同步抛异常的兜底
            exc = err
            kind = classify_exception(err)
        finally:
            # factory() 返回的可能是普通 coroutine（``await stream`` 期间抛出异常时
            # ``stream`` 仍绑定到 coroutine 对象）。coroutine 没有 ``aclose``，
            # 跳过清理即可，避免用 AttributeError 掩盖原始异常。
            if stream is not None and hasattr(stream, "aclose"):
                await stream.aclose()

        # 正常 / 不可恢复终态：completed / cancelled / timeout 一律透传
        if terminal is not None and terminal.status in ("completed", "cancelled", "timeout"):
            yield terminal
            return

        policy = _resolve_policy(kind, policy_override) if kind is not None else None
        if (
            policy is None
            or not policy.recoverable
            or emitted_any
            or attempt >= max_retries
        ):
            if terminal is not None:
                yield terminal
                return
            if exc is not None:
                raise exc
            return

        # ---- 触发重试：取消感知 + 退避 ----
        attempt += 1
        if parent_run_id:
            await araise_if_cancelled(parent_run_id)
        delay = _compute_backoff_delay(
            backoff_base, backoff_multiplier, backoff_max, attempt, policy.backoff
        )
        log_warning(
            "digital worker recovery retry kind=%s attempt=%d delay=%.2fs parent_run_id=%s",
            kind.value,
            attempt,
            delay,
            parent_run_id,
        )
        if delay > 0:
            await asyncio.sleep(delay)
