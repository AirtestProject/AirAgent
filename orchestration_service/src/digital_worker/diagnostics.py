"""远程事件流的请求进度与异常诊断，不参与执行和重试决策。"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from time import monotonic
from typing import Any, Callable

import httpx
from agno.utils.log import log_info, log_warning


@dataclass
class RemoteStreamDiagnostics:
    """记录单条流的请求进度；context 在输出时提供最新的运行关联。"""

    context: Callable[[], dict[str, Any]]
    phase: str = "run"
    attempt: int = 0
    started_at: float = field(default_factory=monotonic)
    headers_received: bool = False
    http_status: int | None = None
    method: str = "POST"
    url: str = ""
    last_event_at: str | None = None
    last_event_clock: float | None = None
    last_event_name: str | None = None

    def start_resume(self) -> None:
        """重置本次续接的请求进度，保留整条流的最后事件信息。"""
        self.phase = "resume"
        self.attempt += 1
        self.started_at = monotonic()
        self.headers_received = False
        self.http_status = None
        self.url = ""

    def observe_response(self, response: httpx.Response) -> None:
        """记录已收到响应头，避免把等响应头与读响应流混为一谈。"""
        self.headers_received = True
        self.http_status = response.status_code
        self.method = response.request.method
        self.url = str(response.request.url.copy_with(
            username="", password="", query=None, fragment=None,
        ))

    def observe_event(self, event: Any) -> None:
        """记录业务事件时间；该时间不代表最后收到心跳或网络字节的时间。"""
        if isinstance(event, tuple):
            event = event[1]
        self.last_event_clock = monotonic()
        self.last_event_at = datetime.now(timezone.utc).isoformat()
        self.last_event_name = getattr(event, "event", None)

    def emit(
        self, event: str, *, exc: BaseException | None = None, **details: Any,
    ) -> None:
        """输出关联、进度、异常链和堆栈，不读取请求头或请求正文。"""
        now = monotonic()
        payload = {
            **self.context(), "timestamp": datetime.now(timezone.utc).isoformat(),
            "event": event, "phase": self.phase,
            "attempt": self.attempt,
            "attempt_elapsed_seconds": round(now - self.started_at, 3),
            "headers_received": self.headers_received,
            "http_status": self.http_status, "method": self.method, "url": self.url,
            "last_event_at": self.last_event_at,
            "last_event_name": self.last_event_name,
            "last_event_age_seconds": (
                round(now - self.last_event_clock, 3)
                if self.last_event_clock is not None else None
            ),
            **details,
        }
        if exc is not None:
            payload["exception_type"] = type(exc).__name__
            chain = []
            seen = set()
            current = exc
            payload["timeout_type"] = None
            while current is not None and id(current) not in seen:
                seen.add(id(current))
                chain.append({
                    "type": f"{type(current).__module__}.{type(current).__name__}",
                    "message": str(current), "errno": getattr(current, "errno", None),
                })
                for timeout_class, timeout_type in (
                    (httpx.ConnectTimeout, "connect"), (httpx.ReadTimeout, "read"),
                    (httpx.WriteTimeout, "write"), (httpx.PoolTimeout, "pool"),
                ):
                    if isinstance(current, timeout_class):
                        payload["timeout_type"] = timeout_type
                if isinstance(current, httpx.HTTPStatusError):
                    payload["http_status"] = current.response.status_code
                if isinstance(current, (httpx.RequestError, httpx.HTTPStatusError)):
                    try:
                        request = current.request
                    except RuntimeError:
                        request = None
                    if request is not None:
                        payload["method"] = request.method
                        payload["url"] = str(request.url.copy_with(
                            username="", password="", query=None, fragment=None,
                        ))
                current = (
                    getattr(current, "original_error", None)
                    or current.__cause__
                )
            payload["exception_chain"] = chain
        message = "digital_worker_transport " + json.dumps(
            payload, ensure_ascii=False, default=str,
        )
        if exc is None and event not in {
            "remote_run_error", "stream_ended_without_terminal",
        }:
            log_info(message)
        else:
            log_warning(
                message,
                exc_info=(type(exc), exc, exc.__traceback__) if exc is not None else False,
            )
