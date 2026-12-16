# coding=utf-8
"""数字员工错误恢复模块（digital_worker.recovery）单测。

覆盖：
- ``classify_exception`` / ``classify_terminal_state`` 的错误类型映射；
- ``with_recovery`` 的重试次数、退避、不可恢复不重试、已产出事件不重试、
  终态透传、父取消中止重试、总开关关闭、退避开关；
- ``iter_runnable_events`` 超时收窄（仅 ReadTimeout 转 timeout 终态，
  ConnectTimeout 走 re-raise 进入可恢复重试桶）。
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from agno.exceptions import RemoteServerUnavailableError, RunCancelledException

from digital_worker.recovery import (
    ErrorKind,
    RetryPolicy,
    classify_exception,
    classify_terminal_state,
    with_recovery,
)
from digital_worker.types import DigitalWorkerTerminalState


def _conn_exc(original: Exception) -> RemoteServerUnavailableError:
    """构造 agno 包装的远程不可达错误。"""
    return RemoteServerUnavailableError(
        "remote unavailable", base_url="http://x", original_error=original
    )


def _connect_error() -> RemoteServerUnavailableError:
    return _conn_exc(httpx.ConnectError("connection refused"))


@contextmanager
def _config(
    enabled: bool = True,
    max_retries: int = 2,
    backoff_base: float = 0.5,
    backoff_multiplier: float = 2.0,
    backoff_max: float = 8.0,
):
    """临时替换 recovery 模块的默认常量，保证测试确定性。"""
    with patch.multiple(
        "digital_worker.recovery",
        DEFAULT_RETRY_ENABLED=enabled,
        DEFAULT_MAX_RETRIES=max_retries,
        DEFAULT_BACKOFF_BASE_SECONDS=backoff_base,
        DEFAULT_BACKOFF_MULTIPLIER=backoff_multiplier,
        DEFAULT_BACKOFF_MAX_SECONDS=backoff_max,
    ):
        yield


# ---------------------------------------------------------------------------
# classify_exception
# ---------------------------------------------------------------------------


class TestClassifyException:
    def test_connect_error(self) -> None:
        assert classify_exception(_conn_exc(httpx.ConnectError("e"))) == ErrorKind.CONNECT_ERROR

    def test_connect_timeout(self) -> None:
        assert classify_exception(_conn_exc(httpx.ConnectTimeout("t"))) == ErrorKind.CONNECT_TIMEOUT

    def test_read_timeout(self) -> None:
        assert classify_exception(_conn_exc(httpx.ReadTimeout("t"))) == ErrorKind.READ_TIMEOUT

    def test_write_timeout_maps_to_stream_interrupt(self) -> None:
        assert classify_exception(_conn_exc(httpx.WriteTimeout("t"))) == ErrorKind.STREAM_INTERRUPT

    def test_rsu_without_original_maps_to_unavailable(self) -> None:
        assert classify_exception(_conn_exc(None)) == ErrorKind.UNAVAILABLE

    def test_http_429(self) -> None:
        req = httpx.Request("POST", "http://x")
        exc = httpx.HTTPStatusError("too many", request=req, response=httpx.Response(429, request=req))
        assert classify_exception(exc) == ErrorKind.HTTP_429

    def test_http_5xx(self) -> None:
        req = httpx.Request("POST", "http://x")
        exc = httpx.HTTPStatusError("boom", request=req, response=httpx.Response(503, request=req))
        assert classify_exception(exc) == ErrorKind.HTTP_5XX

    def test_http_4xx(self) -> None:
        req = httpx.Request("POST", "http://x")
        exc = httpx.HTTPStatusError("forbidden", request=req, response=httpx.Response(401, request=req))
        assert classify_exception(exc) == ErrorKind.HTTP_4XX

    def test_read_error_maps_to_stream_interrupt(self) -> None:
        assert classify_exception(httpx.ReadError("e")) == ErrorKind.STREAM_INTERRUPT

    def test_run_cancelled(self) -> None:
        assert classify_exception(RunCancelledException("c")) == ErrorKind.CANCELLED

    def test_unknown_maps_to_other(self) -> None:
        assert classify_exception(ValueError("x")) == ErrorKind.OTHER


# ---------------------------------------------------------------------------
# classify_terminal_state
# ---------------------------------------------------------------------------


class TestClassifyTerminalState:
    def test_cancelled(self) -> None:
        assert (
            classify_terminal_state(DigitalWorkerTerminalState(status="cancelled"))
            == ErrorKind.CANCELLED
        )

    def test_timeout(self) -> None:
        assert (
            classify_terminal_state(DigitalWorkerTerminalState(status="timeout"))
            == ErrorKind.READ_TIMEOUT
        )

    def test_error_with_last_event_is_worker_error(self) -> None:
        assert (
            classify_terminal_state(
                DigitalWorkerTerminalState(status="error", last_event=object())
            )
            == ErrorKind.WORKER_ERROR
        )

    def test_error_unavailable(self) -> None:
        assert (
            classify_terminal_state(
                DigitalWorkerTerminalState(
                    status="error", error_message="DIGITAL_WORKER_UNAVAILABLE: worker down"
                )
            )
            == ErrorKind.UNAVAILABLE
        )

    def test_error_target_unresolved_is_config_error(self) -> None:
        assert (
            classify_terminal_state(
                DigitalWorkerTerminalState(
                    status="error",
                    error_message="DIGITAL_WORKER_TARGET_UNRESOLVED: bad endpoint",
                )
            )
            == ErrorKind.CONFIG_ERROR
        )

    def test_error_empty_stream(self) -> None:
        assert (
            classify_terminal_state(
                DigitalWorkerTerminalState(status="error", error_message="boom")
            )
            == ErrorKind.EMPTY_STREAM
        )

    def test_error_midstream_stream_end_is_stream_interrupt(self) -> None:
        """run 已启动（拿到 remote_run_id）但无完成/错误事件即结束 → 流中断。

        数字员工离线 / 网关正常关闭事件流的典型形态：无异常抛出、无终态事件，
        应识别为"运行过程中连接中断"而非"未返回任何输出结果"。
        """
        assert (
            classify_terminal_state(
                DigitalWorkerTerminalState(status="error", remote_run_id="r-1")
            )
            == ErrorKind.STREAM_INTERRUPT
        )
        # 仅有部分累计内容（run_id 未解析出的场景）同样按流中断归类
        assert (
            classify_terminal_state(
                DigitalWorkerTerminalState(status="error", accumulated_content="部分内容")
            )
            == ErrorKind.STREAM_INTERRUPT
        )
        # 完全无输出（无 run_id、无内容）仍归 empty_stream
        assert (
            classify_terminal_state(DigitalWorkerTerminalState(status="error"))
            == ErrorKind.EMPTY_STREAM
        )

    def test_completed_is_none(self) -> None:
        assert classify_terminal_state(DigitalWorkerTerminalState(status="completed")) is None


# ---------------------------------------------------------------------------
# with_recovery
# ---------------------------------------------------------------------------


class TestWithRecovery:
    @pytest.mark.asyncio
    async def test_retries_transient_then_succeeds(self) -> None:
        """连接错误前两次失败、第三次成功 → 自动重试 2 次后成功。"""
        counter = {"n": 0}
        err = _connect_error()

        async def _gen():
            counter["n"] += 1
            if counter["n"] <= 2:
                raise err
            yield "final"

        items: list[Any] = []
        with _config():
            async for item in with_recovery(lambda: _gen()):
                items.append(item)
        assert items == ["final"]
        assert counter["n"] == 3  # 1 首跑 + 2 重试

    @pytest.mark.asyncio
    async def test_respects_max_retries(self) -> None:
        """持续失败时只重试 max_retries 次，随后 re-raise。"""
        counter = {"n": 0}
        err = _connect_error()

        async def _gen():
            counter["n"] += 1
            raise err

        with _config(max_retries=2), patch(
            "digital_worker.recovery.asyncio.sleep", new_callable=AsyncMock
        ) as sleep:
            with pytest.raises(RemoteServerUnavailableError):
                async for _ in with_recovery(lambda: _gen()):
                    pass
        assert counter["n"] == 3
        assert sleep.await_count == 2

    @pytest.mark.asyncio
    async def test_backoff_delays_computed(self) -> None:
        """退避公式：base * multiplier ** (retry-1)，封顶 max。"""
        counter = {"n": 0}
        err = _connect_error()
        sleeps: list[float] = []

        async def _gen():
            counter["n"] += 1
            raise err

        async def _fake_sleep(delay: float) -> None:
            sleeps.append(delay)

        with _config(max_retries=3, backoff_base=1.0, backoff_multiplier=2.0, backoff_max=8.0), patch(
            "digital_worker.recovery.asyncio.sleep", side_effect=_fake_sleep
        ):
            with pytest.raises(RemoteServerUnavailableError):
                async for _ in with_recovery(lambda: _gen()):
                    pass
        assert sleeps == [1.0, 2.0, 4.0]
        assert counter["n"] == 4

    @pytest.mark.asyncio
    async def test_backoff_disabled_immediate_retry(self) -> None:
        """policy.backoff=False → 不退避、立即重试。"""
        counter = {"n": 0}
        err = _connect_error()

        async def _gen():
            counter["n"] += 1
            raise err

        override = {ErrorKind.CONNECT_ERROR: RetryPolicy(recoverable=True, backoff=False)}
        with _config(max_retries=2), patch(
            "digital_worker.recovery.asyncio.sleep", new_callable=AsyncMock
        ) as sleep:
            with pytest.raises(RemoteServerUnavailableError):
                async for _ in with_recovery(lambda: _gen(), policy_override=override):
                    pass
        assert counter["n"] == 3
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_retry_after_event_emitted(self) -> None:
        """已产出事件后失败不重试（避免重复透传与远端重复执行）。"""
        counter = {"n": 0}
        err = _connect_error()

        async def _gen():
            counter["n"] += 1
            yield "partial"
            raise err

        items: list[Any] = []
        with _config():
            with pytest.raises(RemoteServerUnavailableError):
                async for item in with_recovery(lambda: _gen()):
                    items.append(item)
        assert items == ["partial"]
        assert counter["n"] == 1

    @pytest.mark.asyncio
    async def test_non_recoverable_no_retry(self) -> None:
        """不可识别错误（OTHER）不重试，直接 re-raise。"""
        counter = {"n": 0}

        async def _gen():
            counter["n"] += 1
            raise ValueError("boom")

        with _config():
            with pytest.raises(ValueError):
                async for _ in with_recovery(lambda: _gen()):
                    pass
        assert counter["n"] == 1

    @pytest.mark.asyncio
    async def test_stream_interrupt_not_retried_by_default(self) -> None:
        """STREAM_INTERRUPT（连接已建立、远端可能已开始执行）默认不重试。

        这是 P1 修复的回归锚点：连接已建立后中断，重试会在同一 session 上并发
        启动第二个 run，副作用不可控，故必须透传失败交上层决策。
        """
        counter = {"n": 0}

        async def _gen():
            counter["n"] += 1
            raise httpx.ReadError("connection lost mid-stream")

        with _config():
            with pytest.raises(httpx.ReadError):
                async for _ in with_recovery(lambda: _gen()):
                    pass
        assert counter["n"] == 1

    @pytest.mark.asyncio
    async def test_error_terminal_forwarded_by_default(self) -> None:
        """数字员工自身错误终态默认不重试（已开始执行，避免重复副作用）。"""
        counter = {"n": 0}

        async def _gen():
            counter["n"] += 1
            yield DigitalWorkerTerminalState(status="error", error_message="worker boom", last_event=object())

        items: list[Any] = []
        with _config():
            async for item in with_recovery(lambda: _gen()):
                items.append(item)
        assert len(items) == 1 and items[0].status == "error"
        assert counter["n"] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["completed", "cancelled", "timeout"])
    async def test_terminal_forwarded(self, status: str) -> None:
        """completed / cancelled / timeout 终态一律透传，不重试。"""
        counter = {"n": 0}

        async def _gen():
            counter["n"] += 1
            yield DigitalWorkerTerminalState(status=status, error_message="x")

        items: list[Any] = []
        with _config():
            async for item in with_recovery(lambda: _gen()):
                items.append(item)
        assert items[0].status == status
        assert counter["n"] == 1

    @pytest.mark.asyncio
    async def test_error_terminal_retried_when_policy_override(self) -> None:
        """配置把 empty_stream 置为可恢复后，error 终态也会自动重试。"""
        counter = {"n": 0}

        async def _gen():
            counter["n"] += 1
            if counter["n"] <= 2:
                yield DigitalWorkerTerminalState(status="error", error_message="empty stream")
            else:
                yield DigitalWorkerTerminalState(status="completed")

        override = {ErrorKind.EMPTY_STREAM: RetryPolicy(recoverable=True)}
        items: list[Any] = []
        with _config(max_retries=2):
            async for item in with_recovery(lambda: _gen(), policy_override=override):
                items.append(item)
        assert [i.status for i in items] == ["completed"]
        assert counter["n"] == 3

    @pytest.mark.asyncio
    async def test_retry_disabled_passthrough(self) -> None:
        """总开关关闭时原样透传，不重试。"""
        counter = {"n": 0}
        err = _connect_error()

        async def _gen():
            counter["n"] += 1
            raise err
            yield  # pragma: no cover - 使该函数成为 async generator

        with _config(enabled=False):
            with pytest.raises(RemoteServerUnavailableError):
                async for _ in with_recovery(lambda: _gen()):
                    pass
        assert counter["n"] == 1

    @pytest.mark.asyncio
    async def test_parent_cancelled_aborts_retry(self) -> None:
        """重试前父 run 已取消 → 抛出 RunCancelledException，不再重试。"""
        counter = {"n": 0}
        err = _connect_error()

        async def _gen():
            counter["n"] += 1
            raise err

        with _config(), patch(
            "digital_worker.recovery.araise_if_cancelled",
            side_effect=RunCancelledException("parent cancelled"),
        ):
            with pytest.raises(RunCancelledException):
                async for _ in with_recovery(lambda: _gen(), parent_run_id="wf-1"):
                    pass
        assert counter["n"] == 1  # 首跑失败后重试前取消，不再重试


# ---------------------------------------------------------------------------
# iter_runnable_events 超时收窄：仅 ReadTimeout 转 timeout 终态
# ---------------------------------------------------------------------------


def _agent_info_and_runnable():
    from agno.agent import RemoteAgent
    from schema.agent_info import AgentInfo

    agent_info = AgentInfo(
        agent_id="dw-timeout",
        name="dw-timeout",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-timeout")
    return agent_info, runnable


class TestIterRunnableEventsTimeoutNarrowing:
    @pytest.mark.asyncio
    async def test_connect_timeout_re_raised(self) -> None:
        """ConnectTimeout 不再转 timeout 终态，改为 re-raise 进入可恢复重试桶。"""
        from streaming_helpers import drive_stream

        agent_info, runnable = _agent_info_and_runnable()

        async def _stream():
            raise _conn_exc(httpx.ConnectTimeout("t"))
            yield  # pragma: no cover

        with pytest.raises(RemoteServerUnavailableError):
            async for _ in drive_stream(
                step_id="s1",
                agent_info=agent_info,
                runnable=runnable,
                stream=_stream(),
            ):
                pass

    @pytest.mark.asyncio
    async def test_read_timeout_yields_timeout_terminal(self) -> None:
        """ReadTimeout 仍转 timeout 终态（数字员工卡死，禁重试）。"""
        from streaming_helpers import drive_stream

        agent_info, runnable = _agent_info_and_runnable()

        async def _stream():
            raise _conn_exc(httpx.ReadTimeout("t"))
            yield  # pragma: no cover

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in drive_stream(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)
        assert terminals and terminals[-1].status == "timeout"
        # error_kind 由 classify_terminal_state 写入，供上层检索人可读文案
        assert terminals[-1].error_kind == "read_timeout"
