# coding=utf-8
"""故障注入验证模式（``RUN_MODE=fault-test``）的应用装配。

复用 :func:`full_app.build_full_app` 的完整装配（关闭 tracing），只额外安装一个
故障注入中间件，用于在**真实装配**上验证事件循环停顿诊断：

- ``?fault=block&seconds=2.5``：在事件循环线程里同步阻塞（模拟同步 I/O/锁等待）；
- ``?fault=async&seconds=3``：``await asyncio.sleep``，作为“正常异步等待”对照；
- ``?fault=gil&seconds=0.8``：另起忙线程占用 GIL（模拟 GIL 长占用）；
- 时长可用 ``seconds`` 或 ``ms`` 传入，也接受 ``FAULT_TEST_DEFAULT_SECONDS`` 默认值。

安全边界：本模式只用于受控验证环境，**不得部署**。中间件会把任意请求变成
同步阻塞、临时放大解释器的 GIL 切换间隔，且不参与业务鉴权；``fault-test``
进程应只绑定本机或受控网络，且不要挂在 liveness/readiness 探针路径上做长阻塞。
"""

from __future__ import annotations

import asyncio
import math
import sys
import threading
import time
from os import getenv
from urllib.parse import parse_qs

from agno.os import AgentOS
from fastapi import FastAPI

from configuration import Configuration
from full_app import build_full_app

#: 未显式传入时长的默认注入秒数。
DEFAULT_FAULT_SECONDS = 2.5

#: 单次注入允许的最大秒数，避免误传超大值把进程冻结。
MAX_FAULT_SECONDS = 10.0

#: GIL 忙循环线程名，便于测试与排查确认注入已生效。
GIL_HOLDER_THREAD_NAME = "fault-gil-holder"


def _env_bool(name: str, default: bool) -> bool:
    """读取布尔环境变量（与诊断配置一致的宽松写法）。"""
    raw = getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_float(name: str, default: float) -> float:
    """读取有限正数环境变量，非法取值回退默认值。"""
    raw = getenv(name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    if not math.isfinite(value) or value < 0:
        return default
    return value


def _first_query_value(query_string: bytes, name: str) -> str | None:
    """读取查询串参数的首个值。

    ``scope["query_string"]`` 是原始字节；用 latin-1 解码可保留任意字节，
    ``parse_qs`` 会处理百分号编码与 ``+``。
    """
    values = parse_qs(query_string.decode("latin-1"), keep_blank_values=True).get(name)
    return values[0] if values else None


def _to_finite_float(text: str | None) -> float | None:
    """把查询参数转成有限浮点数；缺失/非法/NaN/Inf 返回 None。"""
    if text is None:
        return None
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def parse_fault_seconds(
    query_string: bytes,
    *,
    default: float = DEFAULT_FAULT_SECONDS,
    maximum: float = MAX_FAULT_SECONDS,
) -> float:
    """从查询串解析注入时长（秒），非法值回退默认值并收敛到 ``[0, maximum]``。

    Args:
        query_string: ASGI ``scope["query_string"]`` 原始字节。
        default: 未提供或无有效取值时的默认秒数。
        maximum: 允许的最大秒数。

    Returns:
        ``0 <= seconds <= maximum`` 的有限浮点数。
    """
    seconds = _to_finite_float(_first_query_value(query_string, "seconds"))
    if seconds is None:
        milliseconds = _to_finite_float(_first_query_value(query_string, "ms"))
        if milliseconds is not None:
            seconds = milliseconds / 1000.0
    if seconds is None:
        return default
    return max(0.0, min(seconds, maximum))


def _hold_gil(seconds: float) -> None:
    """起一个忙循环线程占用 GIL，并在结束后恢复切换间隔。

    CPython 默认每 5ms 切换一次线程；不放大 ``switchinterval`` 时事件循环仍能
    穿插执行，观察不到长停顿，因此这里临时放大到注入时长量级再恢复。
    """
    deadline = time.perf_counter() + seconds
    original_interval = sys.getswitchinterval()
    sys.setswitchinterval(max(0.5, seconds))
    threading.Timer(
        seconds + 0.1, sys.setswitchinterval, args=(original_interval,)
    ).start()

    def _busy_loop() -> None:
        while time.perf_counter() < deadline:
            pass

    threading.Thread(
        target=_busy_loop,
        name=GIL_HOLDER_THREAD_NAME,
        daemon=True,
    ).start()
    time.sleep(0.01)  # 让忙线程先拿到 GIL，再返回事件循环


class FaultMiddleware:
    """按查询参数在事件循环里注入故障的纯 ASGI 中间件。

    只处理 ``http`` 请求；未带 ``fault`` 参数时原样透传。响应头
    ``x-fault-applied: <kind>:<seconds>s`` 用于确认注入确实执行。
    """

    def __init__(
        self,
        app,
        *,
        enabled: bool = True,
        default_seconds: float = DEFAULT_FAULT_SECONDS,
        max_seconds: float = MAX_FAULT_SECONDS,
    ) -> None:
        self.app = app
        self.enabled = bool(enabled)
        self.max_seconds = max(float(max_seconds), 0.0)
        self.default_seconds = max(
            0.0, min(float(default_seconds), self.max_seconds)
        )

    async def __call__(self, scope, receive, send):
        if not self.enabled or scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        query_string: bytes = scope.get("query_string", b"")
        kind = _first_query_value(query_string, "fault")
        if kind is None:
            await self.app(scope, receive, send)
            return

        seconds = parse_fault_seconds(
            query_string,
            default=self.default_seconds,
            maximum=self.max_seconds,
        )
        applied = f"{kind}:{seconds:.3f}s"

        async def _send_with_header(message):
            # 在响应头回写实际注入时长，便于验证脚本断言注入已生效
            if message.get("type") == "http.response.start":
                headers = list(message.get("headers") or [])
                headers.append((b"x-fault-applied", applied.encode("ascii")))
                message = {**message, "headers": headers}
            await send(message)

        if kind == "block":
            time.sleep(seconds)  # 故意同步阻塞事件循环
        elif kind == "async":
            await asyncio.sleep(seconds)  # 正常异步等待，不应产生停顿
        elif kind == "gil":
            _hold_gil(seconds)
        else:
            await _send_with_header(
                {
                    "type": "http.response.start",
                    "status": 400,
                    "headers": [(b"content-type", b"text/plain; charset=utf-8")],
                }
            )
            await _send_with_header(
                {
                    "type": "http.response.body",
                    "body": f"unknown fault kind: {kind}\n".encode("utf-8"),
                }
            )
            return

        await self.app(scope, receive, _send_with_header)


def build_fault_test_app(config: Configuration) -> tuple[AgentOS, FastAPI]:
    """复用完整装配流程构造故障注入验证应用。

    Args:
        config: 当前生效配置；与 ``full`` 模式要求相同（数据库等）。

    Returns:
        ``(agent_os, app)``：前者供 ``serve`` 使用，后者即 ASGI 应用。
    """
    agent_os, app = build_full_app(
        config,
        enable_tracing=False,
        name="MultiAgentOrchestrator-FaultTest",
    )
    app.add_middleware(
        FaultMiddleware,
        enabled=_env_bool("FAULT_TEST_ENABLED", True),
        default_seconds=_env_float(
            "FAULT_TEST_DEFAULT_SECONDS", DEFAULT_FAULT_SECONDS
        ),
        max_seconds=_env_float("FAULT_TEST_MAX_SECONDS", MAX_FAULT_SECONDS),
    )
    return agent_os, app


__all__ = [
    "DEFAULT_FAULT_SECONDS",
    "GIL_HOLDER_THREAD_NAME",
    "MAX_FAULT_SECONDS",
    "FaultMiddleware",
    "build_fault_test_app",
    "parse_fault_seconds",
]
