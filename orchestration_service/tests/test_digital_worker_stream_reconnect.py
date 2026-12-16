# coding=utf-8
"""数字员工运行内部网络错误自愈单测（不涉及 digital_worker.recovery）。

覆盖：
- ``_is_background_rejected``：远端 400 拒绝 background 的识别（含 body 未读的
  流式响应不抛 ``ResponseNotRead``）；
- ``_is_reconnectable_transport_error``：连接断开类传输错误 vs 超时/HTTP 状态错误；
- ``_with_background_fallback``：background 被 400 拒绝后降级为不带 background 重发；
- ``_with_resume_reconnect``：连接断开用 /resume 重连续传、重连耗尽、非 background
  不重连、run 不可续时重抛原始错误；
- ``_build_resume_stream``：/resume 流产出权威 event_index、跳过元事件、error 元
  事件抛 ``_RunNotResumableError``；
- ``stream_remote_run`` 带 background、``iter_runnable_events`` 断线重连续传；
- ``stream_remote_continue``：不发送 background、断线不 /resume 重连（远端 buffer
  单调索引跨 pause/continue 连续，本地计数错位会导致重放 pause 前事件）。
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from digital_worker.transport import (
    _RECONNECT_ATTEMPTS_PER_DISCONNECT,
    _RECONNECT_BACKOFF_BASE_SECONDS,
    _RECONNECT_BACKOFF_MAX_SECONDS,
    _RECONNECT_TOTAL_ATTEMPTS,
    _POST_TIMEOUT_RESUME_MAX,
    RemoteStreamResumeState as _RemoteStreamResumeState,
    _ResumeStreamIdleTimeout,
    _RunNotResumableError,
    build_resume_stream as _build_resume_stream,
    _is_background_rejected,
    _is_reconnectable_transport_error,
    with_background_fallback as _with_background_fallback,
    with_resume_reconnect as _with_resume_reconnect,
)
from digital_worker.capabilities import (
    _PROBE_CACHE_MAX_ENTRIES,
    _PROBE_CACHE_TTL_SECONDS,
    _ProbeCache,
    _is_agno_version_sufficient,
    is_external_adapter_remote as _is_external_adapter_remote,
    remote_agno_version_supports_background as _remote_agno_version_supports_background,
    remote_entity_has_db as _remote_entity_has_db,
)
from streaming_helpers import drive_stream as iter_runnable_events
from digital_worker.hitl.continuation import stream_remote_continue
from digital_worker.streaming import stream_remote_run as stream_remote_run
from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from schema.agent_info import AgentInfo


@pytest.mark.parametrize("entity_kind", ["agent", "team"])
def test_pinned_client_drops_unknown_sandbox_marker(entity_kind):
    """固定版本的客户端会丢弃沙箱标记，不能把模拟配置当作真实探测覆盖。"""
    from agno.os.routers.agents.schema import AgentResponse
    from agno.os.routers.teams.schema import TeamResponse

    response_type = AgentResponse if entity_kind == "agent" else TeamResponse
    config = response_type.model_validate({"id": "worker", "sandboxed": True})
    assert getattr(config, "sandboxed", None) is None
    sdk_config = response_type.model_validate({
        "id": "worker", "metadata": {"sdk": "external"},
    })
    assert sdk_config.metadata["sdk"] == "external"


def _ev(name: str, run_id: str, **kw: Any) -> MagicMock:
    """构造最小可用远程事件（仿 agno SSE 事件），字段按需覆盖。"""
    ev = MagicMock()
    ev.event = name
    ev.run_id = run_id
    ev.content = kw.pop("content", "")
    ev.reasoning_content = kw.pop("reasoning_content", "")
    ev.is_paused = False
    ev.metrics = kw.pop("metrics", None)
    ev.tool = kw.pop("tool", None)
    ev.error = kw.pop("error", None)
    ev.additional_input = kw.pop("additional_input", None)
    return ev


def _http_error(status: int, detail: str) -> httpx.HTTPStatusError:
    req = httpx.Request("POST", "http://x")
    resp = httpx.Response(status, request=req, json={"detail": detail})
    return httpx.HTTPStatusError("error", request=req, response=resp)


def _streamed_http_error(status: int, detail: str) -> httpx.HTTPStatusError:
    """构造 body 未读的流式错误响应（复现 agno 流式请求关闭后的真实状态）。

    agno 的 ``_astream_post_form_data`` 在 ``async with client.stream(...)`` 内
    ``raise_for_status()``，响应随上下文关闭且 body 未读，事后 ``.json()`` /
    ``.text`` 均抛 ``httpx.ResponseNotRead``——此处用迭代器 content 模拟该状态。
    """
    req = httpx.Request("POST", "http://x")
    resp = httpx.Response(
        status, request=req, content=iter([f'{{"detail": "{detail}"}}'.encode()])
    )
    return httpx.HTTPStatusError("error", request=req, response=resp)


def _fresh_probe_cache() -> _ProbeCache[Any, Any]:
    """构造与生产 TTL / 容量一致的空探测缓存，避免用例间共享进程级状态。"""
    return _ProbeCache(
        ttl_seconds=_PROBE_CACHE_TTL_SECONDS,
        max_entries=_PROBE_CACHE_MAX_ENTRIES,
    )


def _agent_info() -> AgentInfo:
    return AgentInfo(
        agent_id="dw-test",
        name="dw",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )


# ---------------------------------------------------------------------------
# _is_background_rejected
# ---------------------------------------------------------------------------


class TestIsBackgroundRejected:
    def test_rejected_remote_agent(self) -> None:
        assert _is_background_rejected(
            _http_error(400, "Background execution is not supported for remote agents")
        )

    def test_rejected_remote_workflow(self) -> None:
        assert _is_background_rejected(
            _http_error(400, "Background execution is not supported for remote workflows")
        )

    def test_rejected_requires_db(self) -> None:
        assert _is_background_rejected(
            _http_error(
                400, "Background execution requires a database to be configured on the agent"
            )
        )

    def test_rejected_sandbox_without_durable_queue(self) -> None:
        """agno 3.x sandbox 实体未配 durable queue 的 400 文案 → 识别为 background 拒绝。"""
        assert _is_background_rejected(
            _http_error(
                400,
                "Sandbox API execution requires a durable queue with shared session admission",
            )
        )

    def test_other_sandbox_400_not_rejected(self) -> None:
        """其余 sandbox 请求错误不属于 background 拒绝，保持原样上抛。"""
        assert not _is_background_rejected(
            _http_error(400, "Sandbox submission exceeds 1 MiB")
        )

    def test_other_400_not_rejected(self) -> None:
        assert not _is_background_rejected(_http_error(400, "authentication failed"))

    def test_generic_background_wording_not_rejected(self) -> None:
        """精确白名单：detail 含 background 但非 agno 固定拒绝文案不降级——
        网关回显请求体 / 拦截 background 的中间层 / 含 background-color 的
        HTML 错误页等无关 400 若盲目重发，可能二次执行已在远端启动的 run，
        或静默退化为 connection-bound 执行，代价高于原样上抛。"""
        assert not _is_background_rejected(
            _http_error(400, "Background mode is unavailable for this entity type")
        )
        assert not _is_background_rejected(
            _http_error(400, 'invalid field: <span style="background-color:red">x</span>')
        )

    def test_non_400_not_rejected(self) -> None:
        assert not _is_background_rejected(_http_error(401, "Background execution is not supported"))

    def test_unread_streamed_body_returns_false(self) -> None:
        """body 未读的流式 400 响应：不抛 ResponseNotRead，按不可识别返回 False。"""
        exc = _streamed_http_error(
            400, "Background execution is not supported for remote agents"
        )
        assert not _is_background_rejected(exc)


# ---------------------------------------------------------------------------
# _ProbeCache
# ---------------------------------------------------------------------------


class TestProbeCache:
    """探测缓存的并发回写守卫、TTL 过期清理与容量上限。"""

    def test_stale_probe_does_not_clobber_fresh(self) -> None:
        """发起更早、返回更晚的陈旧探测不得覆盖更鲜结论，且采用更鲜值——
        防陈旧 False（保留 background）覆盖新 True（禁用）导致 encode 崩溃。"""
        cache = _fresh_probe_cache()
        assert cache.store("k", True, probe_started=20.0) is True
        assert cache.store("k", False, probe_started=10.0) is True
        assert cache.get("k", now=25.0) is True

    def test_fresher_probe_overwrites(self) -> None:
        """发起更晚的探测（观测更新鲜）正常覆盖旧结论。"""
        cache = _fresh_probe_cache()
        cache.store("k", False, probe_started=10.0)
        assert cache.store("k", True, probe_started=20.0) is True
        assert cache.get("k", now=25.0) is True

    def test_equal_start_overwrites(self) -> None:
        """同发起时刻（同一探测的重复回写）允许覆盖，不留悬而不决。"""
        cache = _fresh_probe_cache()
        cache.store("k", False, probe_started=10.0)
        assert cache.store("k", True, probe_started=10.0) is True
        assert cache.get("k", now=15.0) is True

    def test_expired_entry_removed_on_read(self) -> None:
        """TTL 到期后读取按未命中处理，并立即删除过期条目。"""
        cache = _fresh_probe_cache()
        cache.store("k", True, probe_started=10.0)
        assert cache.get("k", now=10.0 + _PROBE_CACHE_TTL_SECONDS) is None
        assert len(cache) == 0

    def test_capacity_evicts_oldest_entry(self) -> None:
        """容量超限时淘汰探测发起最早的条目，字典条目数保持有界。"""
        cache = _ProbeCache(ttl_seconds=_PROBE_CACHE_TTL_SECONDS, max_entries=2)
        cache.store("a", True, probe_started=10.0)
        cache.store("b", True, probe_started=20.0)
        cache.store("c", True, probe_started=30.0)
        assert cache.get("a", now=30.0) is None
        assert cache.get("b", now=30.0) is True
        assert cache.get("c", now=30.0) is True
        assert len(cache) == 2


# ---------------------------------------------------------------------------
# _is_reconnectable_transport_error
# ---------------------------------------------------------------------------


class TestIsReconnectableTransportError:
    def test_read_error_reconnectable(self) -> None:
        assert _is_reconnectable_transport_error(httpx.ReadError("connection lost mid-stream"))

    def test_remote_protocol_error_reconnectable(self) -> None:
        assert _is_reconnectable_transport_error(httpx.RemoteProtocolError("malformed chunk"))

    def test_connect_error_reconnectable(self) -> None:
        assert _is_reconnectable_transport_error(httpx.ConnectError("connection refused"))

    def test_read_timeout_not_reconnectable(self) -> None:
        # ReadTimeout 在 iter_runnable_events 外层按"数字员工卡死"转 timeout 终态
        assert not _is_reconnectable_transport_error(httpx.ReadTimeout("t"))

    def test_connect_timeout_not_reconnectable(self) -> None:
        assert not _is_reconnectable_transport_error(httpx.ConnectTimeout("t"))

    def test_http_status_error_not_reconnectable(self) -> None:
        assert not _is_reconnectable_transport_error(
            _http_error(503, "upstream error")
        )

    def test_wrapped_connect_error_reconnectable(self) -> None:
        from agno.exceptions import RemoteServerUnavailableError

        assert _is_reconnectable_transport_error(
            RemoteServerUnavailableError(
                "unavailable", base_url="http://x", original_error=httpx.ConnectError("c")
            )
        )

    def test_wrapped_read_timeout_not_reconnectable(self) -> None:
        from agno.exceptions import RemoteServerUnavailableError

        assert not _is_reconnectable_transport_error(
            RemoteServerUnavailableError(
                "unavailable", base_url="http://x", original_error=httpx.ReadTimeout("t")
            )
        )

    # ---- /resume 重建流：超时与 429/5xx 都属于"这次没打通"，可在预算内重试 ----

    def test_resume_read_timeout_retryable(self) -> None:
        assert _is_reconnectable_transport_error(
            httpx.ReadTimeout("t"), on_resume_stream=True
        )

    def test_resume_connect_timeout_retryable(self) -> None:
        assert _is_reconnectable_transport_error(
            httpx.ConnectTimeout("t"), on_resume_stream=True
        )

    def test_resume_wrapped_read_timeout_retryable(self) -> None:
        from agno.exceptions import RemoteServerUnavailableError

        assert _is_reconnectable_transport_error(
            RemoteServerUnavailableError(
                "unavailable", base_url="http://x", original_error=httpx.ReadTimeout("t")
            ),
            on_resume_stream=True,
        )

    def test_resume_5xx_retryable(self) -> None:
        assert _is_reconnectable_transport_error(
            _http_error(502, "bad gateway"), on_resume_stream=True
        )

    def test_resume_429_retryable(self) -> None:
        assert _is_reconnectable_transport_error(
            _http_error(429, "slow down"), on_resume_stream=True
        )

    def test_resume_4xx_not_retryable(self) -> None:
        assert not _is_reconnectable_transport_error(
            _http_error(401, "unauthorized"), on_resume_stream=True
        )

    def test_original_stream_5xx_still_not_reconnectable(self) -> None:
        """原始流上的 HTTP 错误仍不进入重连（只有传输层断开才续接）。"""
        assert not _is_reconnectable_transport_error(
            _http_error(503, "upstream error"), on_resume_stream=False
        )


class TestIsExternalAdapterRemote:
    @pytest.mark.asyncio
    async def test_standard_agent_false(self) -> None:
        """远端为标准 agno Agent（metadata 无 framework/sdk 键、非沙箱）→ False。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-standard")

        async def _no_framework() -> Any:
            return MagicMock(metadata=None, is_factory=False)

        with patch.object(runnable, "get_agent_config", side_effect=_no_framework), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _is_external_adapter_remote(runnable) is False

    @pytest.mark.asyncio
    async def test_external_adapter_true(self) -> None:
        """远端为外部适配器（metadata 带 framework 键）→ True。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-opencode")

        async def _with_framework() -> Any:
            return MagicMock(metadata={"framework": "opencode-sdk-hitl"}, is_factory=False)

        with patch.object(runnable, "get_agent_config", side_effect=_with_framework), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _is_external_adapter_remote(runnable) is True

    @pytest.mark.asyncio
    async def test_external_adapter_sdk_true(self) -> None:
        """agno 3.x 外部适配器用 metadata.sdk 标记（旧版是 framework）→ True。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-claude")

        async def _with_sdk() -> Any:
            return MagicMock(metadata={"sdk": "claude"}, is_factory=False)

        with patch.object(runnable, "get_agent_config", side_effect=_with_sdk), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _is_external_adapter_remote(runnable) is True

    @pytest.mark.asyncio
    async def test_sandboxed_true(self) -> None:
        """agno 3.x 沙箱实体（sandboxed=True，metadata 无标记）→ True。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-sandbox")

        async def _sandboxed() -> Any:
            return MagicMock(metadata=None, sandboxed=True, is_factory=False)

        with patch.object(runnable, "get_agent_config", side_effect=_sandboxed), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _is_external_adapter_remote(runnable) is True

    @pytest.mark.asyncio
    async def test_sandboxed_field_absent_false(self) -> None:
        """旧版配置没有 sandboxed 字段时不能因缺失而误判为沙箱 → False。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-standard")

        async def _no_sandboxed_field() -> Any:
            return SimpleNamespace(metadata=None, is_factory=False)

        with patch.object(runnable, "get_agent_config", side_effect=_no_sandboxed_field), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _is_external_adapter_remote(runnable) is False

    @pytest.mark.asyncio
    async def test_probe_failure_none(self) -> None:
        """探测失败（远端不可达）→ None，调用方保守禁用 background、不阻断 run。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _boom() -> Any:
            raise httpx.ConnectError("boom")

        with patch.object(runnable, "get_agent_config", side_effect=_boom), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _is_external_adapter_remote(runnable) is None

    @pytest.mark.asyncio
    async def test_probe_timeout_none(self) -> None:
        """探测挂起 → 受 ``_REMOTE_PROBE_TIMEOUT_SECONDS`` 硬超时切断，按失败返回
        None（保守禁用 background），不能借用客户端 read 超时（默认 1800s）拖慢
        run 启动。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _hang() -> Any:
            await asyncio.sleep(1.0)
            return MagicMock(metadata=None, is_factory=False)

        with patch.object(runnable, "get_agent_config", side_effect=_hang), patch(
            "digital_worker.capabilities._REMOTE_PROBE_TIMEOUT_SECONDS", 0.05
        ), patch("digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()):
            assert await _is_external_adapter_remote(runnable) is None

    @pytest.mark.asyncio
    async def test_non_remote_runnable_false(self) -> None:
        """非 RemoteAgent / RemoteTeam（workflow / 普通对象）→ False，不探测。"""
        assert await _is_external_adapter_remote(MagicMock()) is False

    @pytest.mark.asyncio
    async def test_standard_team_false(self) -> None:
        """远端为标准 agno Team（经 /teams/{id} 探测、无 framework）→ False。"""
        from agno.team import RemoteTeam

        runnable = RemoteTeam(base_url="http://host", team_id="dw-team")

        async def _no_framework() -> Any:
            return MagicMock(metadata=None, is_factory=False)

        with patch.object(runnable, "get_team_config", side_effect=_no_framework), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _is_external_adapter_remote(runnable) is False

    @pytest.mark.asyncio
    async def test_agent_factory_none(self) -> None:
        """AgentFactory 实体（is_factory=True）→ None：resolve 结果不可静态
        判定，保守禁用 background。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-factory")
        calls = {"n": 0}

        async def _factory() -> Any:
            calls["n"] += 1
            return MagicMock(metadata=None, is_factory=True)

        cache = _fresh_probe_cache()
        with patch.object(runnable, "get_agent_config", side_effect=_factory), patch(
            "digital_worker.capabilities._entity_capabilities_cache", cache
        ):
            assert await _is_external_adapter_remote(runnable) is None
            assert await _is_external_adapter_remote(runnable) is None
        # 配置快照按 TTL 缓存；factory 结论每次由快照推导，不重复探测
        assert calls["n"] == 1
        assert len(cache) == 1

    @pytest.mark.asyncio
    async def test_team_factory_none(self) -> None:
        """TeamFactory 实体（is_factory=True）→ None，同 agent factory。"""
        from agno.team import RemoteTeam

        runnable = RemoteTeam(base_url="http://host", team_id="dw-team-f")

        async def _factory() -> Any:
            return MagicMock(metadata=None, is_factory=True)

        with patch.object(runnable, "get_team_config", side_effect=_factory), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _is_external_adapter_remote(runnable) is None

    @pytest.mark.asyncio
    async def test_result_cached_by_key(self) -> None:
        """探测结果按 (base_url, kind, entity_id) 缓存，TTL 内不重复探测。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-opencode")
        calls = {"n": 0}

        async def _with_framework() -> Any:
            calls["n"] += 1
            return MagicMock(metadata={"framework": "opencode-sdk-hitl"}, is_factory=False)

        cache = _fresh_probe_cache()
        with patch.object(runnable, "get_agent_config", side_effect=_with_framework), patch(
            "digital_worker.capabilities._entity_capabilities_cache", cache
        ):
            assert await _is_external_adapter_remote(runnable) is True
            assert await _is_external_adapter_remote(runnable) is True
        assert calls["n"] == 1

    @pytest.mark.asyncio
    async def test_auth_token_used_for_probe(self) -> None:
        """need_auth 员工：探测带 Authorization 头调用 aget_agent。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-opencode")
        captured: dict[str, Any] = {}

        async def _aget(agent_id: str, headers: dict[str, str] | None = None) -> Any:
            captured["agent_id"] = agent_id
            captured["headers"] = headers
            return MagicMock(metadata={"framework": "opencode-sdk-hitl"}, is_factory=False)

        with patch.object(runnable.agentos_client, "aget_agent", side_effect=_aget), patch.object(
            runnable, "_get_auth_headers", return_value={"Authorization": "Bearer jwt"}
        ), patch("digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()):
            assert await _is_external_adapter_remote(runnable, auth_token="jwt") is True
        assert captured["agent_id"] == "dw-opencode"
        assert captured["headers"] == {"Authorization": "Bearer jwt"}


class TestIsAgnoversionSufficient:
    def test_at_least_minimum(self) -> None:
        assert _is_agno_version_sufficient("2.6.0") is True
        assert _is_agno_version_sufficient("2.6.20") is True
        assert _is_agno_version_sufficient("2.6.0rc1") is True
        assert _is_agno_version_sufficient("3.0.0") is True

    def test_below_minimum(self) -> None:
        assert _is_agno_version_sufficient("2.5.9") is False
        assert _is_agno_version_sufficient("1.9.0") is False

    def test_unparseable_false(self) -> None:
        assert _is_agno_version_sufficient("") is False
        assert _is_agno_version_sufficient("abc") is False
        assert _is_agno_version_sufficient("2.6") is False
        assert _is_agno_version_sufficient(None) is False


class TestRemoteAgnoversionSupportsBackground:
    @pytest.mark.asyncio
    async def test_version_sufficient_true(self) -> None:
        """远端 agno 版本 >= 2.6.0 → True。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _info(endpoint: str, headers: dict[str, str] | None = None) -> Any:
            return {"agno_version": "2.6.20", "agent_count": 0}

        with patch.object(runnable.agentos_client, "_aget", side_effect=_info), patch(
            "digital_worker.capabilities._agno_version_cache", _fresh_probe_cache()
        ):
            assert await _remote_agno_version_supports_background(runnable) is True

    @pytest.mark.asyncio
    async def test_version_below_minimum_false(self) -> None:
        """远端 agno 版本 < 2.6.0 → False。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _info(endpoint: str, headers: dict[str, str] | None = None) -> Any:
            return {"agno_version": "2.5.9"}

        with patch.object(runnable.agentos_client, "_aget", side_effect=_info), patch(
            "digital_worker.capabilities._agno_version_cache", _fresh_probe_cache()
        ):
            assert await _remote_agno_version_supports_background(runnable) is False

    @pytest.mark.asyncio
    async def test_missing_version_field_false(self) -> None:
        """/info 返回体缺 agno_version 字段 → 视为不达标。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _info(endpoint: str, headers: dict[str, str] | None = None) -> Any:
            return {"agent_count": 0}

        with patch.object(runnable.agentos_client, "_aget", side_effect=_info), patch(
            "digital_worker.capabilities._agno_version_cache", _fresh_probe_cache()
        ):
            assert await _remote_agno_version_supports_background(runnable) is False

    @pytest.mark.asyncio
    async def test_probe_failure_false(self) -> None:
        """/info 探测失败（远端不可达）→ False，且不缓存（下次重试）。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _boom(endpoint: str, headers: dict[str, str] | None = None) -> Any:
            raise httpx.ConnectError("boom")

        with patch.object(runnable.agentos_client, "_aget", side_effect=_boom), patch(
            "digital_worker.capabilities._agno_version_cache", _fresh_probe_cache()
        ):
            assert await _remote_agno_version_supports_background(runnable) is False

    @pytest.mark.asyncio
    async def test_probe_timeout_false(self) -> None:
        """/info 探测超时（远端挂起）→ 按失败返回 False，不缓存（下次重试）。

        探测必须受 ``_REMOTE_PROBE_TIMEOUT_SECONDS`` 约束，不能借用客户端全局
        timeout（默认 60s）把 run 启动拖慢一个长超时。这里把超时压到很小、
        让 ``_aget`` 睡眠远超超时，验证 `asyncio.wait_for` 真正切断挂起请求。
        """
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _hang(endpoint: str, headers: dict[str, str] | None = None) -> Any:
            await asyncio.sleep(1.0)
            return {"agno_version": "2.6.20"}

        with patch.object(runnable.agentos_client, "_aget", side_effect=_hang), patch(
            "digital_worker.capabilities._REMOTE_PROBE_TIMEOUT_SECONDS", 0.05
        ), patch("digital_worker.capabilities._agno_version_cache", _fresh_probe_cache()):
            assert await _remote_agno_version_supports_background(runnable) is False

    @pytest.mark.asyncio
    async def test_no_client_false(self) -> None:
        runnable = MagicMock()
        runnable.agentos_client = None
        assert await _remote_agno_version_supports_background(runnable) is False

    @pytest.mark.asyncio
    async def test_result_cached_by_base_url(self) -> None:
        """探测结果按 base_url 缓存，TTL 内不重复探测。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")
        calls = {"n": 0}

        async def _info(endpoint: str, headers: dict[str, str] | None = None) -> Any:
            calls["n"] += 1
            return {"agno_version": "2.6.20"}

        cache = _fresh_probe_cache()
        with patch.object(runnable.agentos_client, "_aget", side_effect=_info), patch(
            "digital_worker.capabilities._agno_version_cache", cache
        ):
            assert await _remote_agno_version_supports_background(runnable) is True
            assert await _remote_agno_version_supports_background(runnable) is True
        assert calls["n"] == 1

    @pytest.mark.asyncio
    async def test_auth_token_used_for_probe(self) -> None:
        """need_auth 员工：探测带 Authorization 头调用 /info。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")
        captured: dict[str, Any] = {}

        async def _info(endpoint: str, headers: dict[str, str] | None = None) -> Any:
            captured["headers"] = headers
            return {"agno_version": "2.6.20"}

        with patch.object(runnable.agentos_client, "_aget", side_effect=_info), patch.object(
            runnable, "_get_auth_headers", return_value={"Authorization": "Bearer jwt"}
        ), patch("digital_worker.capabilities._agno_version_cache", _fresh_probe_cache()):
            assert await _remote_agno_version_supports_background(runnable, auth_token="jwt") is True
        assert captured["headers"] == {"Authorization": "Bearer jwt"}


class TestRemoteEntityHasDb:
    @pytest.mark.asyncio
    async def test_agent_with_db_true(self) -> None:
        """远端 Agent 配置了 DB（db_id 非空）→ True。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _config() -> Any:
            return MagicMock(db_id="db-123")

        with patch.object(runnable, "get_agent_config", side_effect=_config), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _remote_entity_has_db(runnable) is True

    @pytest.mark.asyncio
    async def test_agent_without_db_false(self) -> None:
        """远端 Agent 未配置 DB（db_id 为空）→ False。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _config() -> Any:
            return MagicMock(db_id=None)

        with patch.object(runnable, "get_agent_config", side_effect=_config), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _remote_entity_has_db(runnable) is False

    @pytest.mark.asyncio
    async def test_probe_failure_false(self) -> None:
        """DB 探测失败（远端不可达）→ False，且不缓存（下次重试）。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _boom() -> Any:
            raise httpx.ConnectError("boom")

        with patch.object(runnable, "get_agent_config", side_effect=_boom), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _remote_entity_has_db(runnable) is False

    @pytest.mark.asyncio
    async def test_probe_timeout_false(self) -> None:
        """DB 探测挂起 → 受 ``_REMOTE_PROBE_TIMEOUT_SECONDS`` 硬超时切断，按不支持
        返回 False，不能借用客户端 read 超时（默认 1800s）拖慢 run 启动。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")

        async def _hang() -> Any:
            await asyncio.sleep(1.0)
            return MagicMock(db_id="db-123")

        with patch.object(runnable, "get_agent_config", side_effect=_hang), patch(
            "digital_worker.capabilities._REMOTE_PROBE_TIMEOUT_SECONDS", 0.05
        ), patch("digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()):
            assert await _remote_entity_has_db(runnable) is False

    @pytest.mark.asyncio
    async def test_cache_key_isolated_by_kind(self) -> None:
        """同一 remote_id 的 agent / team 能力缓存互不命中（kind 入 key）。

        agent 探测有 DB 被缓存 True 后，team 探测失败必须返回 False（重新探测），
        而不是命中 agent 的缓存——否则同名不同实体互相污染判定。"""
        from agno.agent import RemoteAgent
        from agno.team import RemoteTeam

        agent = RemoteAgent(base_url="http://host", agent_id="dw-x")
        team = RemoteTeam(base_url="http://host", team_id="dw-x")
        calls = {"agent": 0, "team": 0}

        async def _agent_config() -> Any:
            calls["agent"] += 1
            return SimpleNamespace(db_id="db-123")

        async def _team_boom() -> Any:
            calls["team"] += 1
            raise httpx.ConnectError("team not found")

        cache = _fresh_probe_cache()
        with patch.object(agent, "get_agent_config", side_effect=_agent_config), patch.object(
            team, "get_team_config", side_effect=_team_boom
        ), patch("digital_worker.capabilities._entity_capabilities_cache", cache):
            assert await _remote_entity_has_db(agent) is True
            assert await _remote_entity_has_db(team) is False
            # agent 命中自己的缓存，不会重复探测
            assert await _remote_entity_has_db(agent) is True
        # agent 结果按 (base_url, kind, entity_id) 缓存；team 失败不缓存
        assert calls == {"agent": 1, "team": 1}
        assert len(cache) == 1

    @pytest.mark.asyncio
    async def test_team_with_db_true(self) -> None:
        """远端 Team 配置了 DB → True（经 /teams/{id} 探测）。"""
        from agno.team import RemoteTeam

        runnable = RemoteTeam(base_url="http://host", team_id="dw-team")

        async def _config() -> Any:
            return MagicMock(db_id="db-456")

        with patch.object(runnable, "get_team_config", side_effect=_config), patch(
            "digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()
        ):
            assert await _remote_entity_has_db(runnable) is True

    @pytest.mark.asyncio
    async def test_workflow_false(self) -> None:
        """workflow 类型不探测（stream_remote_run 已排除）→ False。"""
        from agno.workflow import RemoteWorkflow

        runnable = RemoteWorkflow(base_url="http://host", workflow_id="dw-wf")
        assert await _remote_entity_has_db(runnable) is False

    @pytest.mark.asyncio
    async def test_auth_token_used_for_probe(self) -> None:
        """need_auth 员工：探测带 Authorization 头调用 aget_agent。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-a")
        captured: dict[str, Any] = {}

        async def _aget(agent_id: str, headers: dict[str, str] | None = None) -> Any:
            captured["agent_id"] = agent_id
            captured["headers"] = headers
            return MagicMock(db_id="db-123")

        with patch.object(runnable.agentos_client, "aget_agent", side_effect=_aget), patch.object(
            runnable, "_get_auth_headers", return_value={"Authorization": "Bearer jwt"}
        ), patch("digital_worker.capabilities._entity_capabilities_cache", _fresh_probe_cache()):
            assert await _remote_entity_has_db(runnable, auth_token="jwt") is True
        assert captured["agent_id"] == "dw-a"
        assert captured["headers"] == {"Authorization": "Bearer jwt"}


class TestSharedEntityConfigProbe:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("first_capability", ["db", "adapter"])
    async def test_one_config_request_serves_both_capabilities(
        self, first_capability: str
    ) -> None:
        """一次 /agents/{id} 同时解析 metadata / sandboxed / db_id，两个能力共享。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-shared")
        calls = {"n": 0}

        async def _config() -> Any:
            calls["n"] += 1
            return SimpleNamespace(
                metadata={"sdk": "claude"},
                sandboxed=False,
                db_id="db-1",
                is_factory=False,
            )

        cache = _fresh_probe_cache()
        with patch.object(runnable, "get_agent_config", side_effect=_config), patch(
            "digital_worker.capabilities._entity_capabilities_cache", cache
        ):
            if first_capability == "db":
                assert await _remote_entity_has_db(runnable) is True
                assert await _is_external_adapter_remote(runnable) is True
            else:
                assert await _is_external_adapter_remote(runnable) is True
                assert await _remote_entity_has_db(runnable) is True
        assert calls["n"] == 1
        assert len(cache) == 1

    @pytest.mark.asyncio
    async def test_expired_config_snapshot_reprobes(self) -> None:
        """配置快照超过 TTL 后重新探测，不复用过期结论。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="dw-ttl")
        calls = {"n": 0}

        async def _config() -> Any:
            calls["n"] += 1
            return SimpleNamespace(db_id="db-1")

        cache = _fresh_probe_cache()
        probe_times = iter([100.0, 100.0 + _PROBE_CACHE_TTL_SECONDS])
        with patch.object(runnable, "get_agent_config", side_effect=_config), patch(
            "digital_worker.capabilities._entity_capabilities_cache", cache
        ), patch(
            "digital_worker.capabilities.monotonic", side_effect=lambda: next(probe_times)
        ):
            assert await _remote_entity_has_db(runnable) is True
            assert await _remote_entity_has_db(runnable) is True
        assert calls["n"] == 2


# ---------------------------------------------------------------------------
# _with_background_fallback
# ---------------------------------------------------------------------------


class TestWithBackgroundFallback:
    @pytest.mark.asyncio
    async def test_fallback_on_background_rejection(self) -> None:
        """400 拒绝 background → 去 background 重发，且背景状态置 False。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _with_bg() -> Any:
            raise _http_error(400, "Background execution is not supported for remote agents")
            yield  # pragma: no cover

        async def _without_bg() -> Any:
            yield "ok"

        got: list[Any] = []
        async for item in _with_background_fallback(_with_bg, _without_bg, state, label="t"):
            got.append(item)
        assert got == ["ok"]
        assert state.background_active is False

    @pytest.mark.asyncio
    async def test_other_400_not_fallback(self) -> None:
        """非 background 拒绝的 400 原样上抛，不降级。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _with_bg() -> Any:
            raise _http_error(400, "authentication failed")
            yield  # pragma: no cover

        async def _without_bg() -> Any:
            yield "ok"

        with pytest.raises(httpx.HTTPStatusError):
            async for _ in _with_background_fallback(_with_bg, _without_bg, state, label="t"):
                pass
        assert state.background_active is True

    @pytest.mark.asyncio
    async def test_no_fallback_after_events_emitted(self) -> None:
        """已产出事件后的 400 不回退（避免已开始执行的 run 重复启动）。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _with_bg() -> Any:
            yield "partial"
            raise _http_error(400, "Background execution is not supported for remote agents")

        async def _without_bg() -> Any:
            yield "ok"

        got: list[Any] = []
        with pytest.raises(httpx.HTTPStatusError):
            async for item in _with_background_fallback(_with_bg, _without_bg, state, label="t"):
                got.append(item)
        assert got == ["partial"]
        assert state.background_active is True


# ---------------------------------------------------------------------------
# _with_resume_reconnect
# ---------------------------------------------------------------------------


class TestWithResumeReconnect:
    @pytest.mark.asyncio
    async def test_reconnect_continues_stream(self) -> None:
        """连接断开 → /resume 重连 → 续传后续事件，首次退避 2s。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            yield "a"
            yield "b"
            raise httpx.ReadError("connection lost mid-stream")

        async def _resume() -> Any:
            yield "c"
            yield "d"

        got: list[Any] = []
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep, patch(
            "digital_worker.transport.random.uniform", return_value=0.0
        ):
            async for item in _with_resume_reconnect(
                _initial(),
                resume_state=state,
                reconnect_factory=_resume,
                can_reconnect=lambda: True,
            ):
                got.append(item)
        assert got == ["a", "b", "c", "d"]
        sleep.assert_awaited_once_with(_RECONNECT_BACKOFF_BASE_SECONDS)

    @pytest.mark.asyncio
    async def test_exhausted_retries_raises(self) -> None:
        """重连预算耗尽 → 上抛首个断开错误（而非最后一次 /resume 的 ConnectError，
        后者会被误归类为"请求未送达远端、可安全重试"）；退避按指数增长并封顶。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            raise httpx.ReadError("original lost")
            yield  # pragma: no cover

        def _resume() -> Any:
            async def _g() -> Any:
                raise httpx.ConnectError("resume refused")
                yield  # pragma: no cover

            return _g()

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep, patch(
            "digital_worker.transport.random.uniform", return_value=0.0
        ):
            with pytest.raises(httpx.ReadError) as exc_info:
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    pass
        assert "original lost" in str(exc_info.value)
        assert sleep.await_count == _RECONNECT_ATTEMPTS_PER_DISCONNECT
        assert [call.args[0] for call in sleep.await_args_list] == [
            2.0,
            4.0,
            8.0,
            16.0,
            30.0,
            30.0,
        ]

    @pytest.mark.asyncio
    async def test_budget_resets_after_successful_reconnect(self) -> None:
        """每次断开都成功续接：单次断开预算重置，不会因累计次数提前失败。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            yield "e0"
            raise httpx.ReadError("disconnect#1")

        attempt = 0

        def _resume() -> Any:
            nonlocal attempt
            attempt += 1
            current = attempt

            async def _g() -> Any:
                yield f"e{current}"
                if current < 4:
                    raise httpx.ReadError(f"disconnect#{current + 1}")

            return _g()

        got: list[Any] = []
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep, patch(
            "digital_worker.transport.random.uniform", return_value=0.0
        ):
            async for item in _with_resume_reconnect(
                _initial(),
                resume_state=state,
                reconnect_factory=_resume,
                can_reconnect=lambda: True,
            ):
                got.append(item)

        # 4 次断开 < 累计上限：每次续接都成功，最后一次续接流结束后正常退出。
        assert got == ["e0", "e1", "e2", "e3", "e4"]
        assert attempt == 4
        assert sleep.await_count == 4

    @pytest.mark.asyncio
    async def test_total_budget_caps_flapping_connection(self) -> None:
        """每次续接只产出一个事件又立刻断开：累计上限兜底，不会无限重连。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            yield "e0"
            raise httpx.ReadError("disconnect#1")

        attempt = 0

        def _resume() -> Any:
            nonlocal attempt
            attempt += 1
            current = attempt

            async def _g() -> Any:
                yield f"e{current}"
                raise httpx.ReadError(f"disconnect#{current + 1}")

            return _g()

        got: list[Any] = []
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep, patch(
            "digital_worker.transport.random.uniform", return_value=0.0
        ):
            with pytest.raises(httpx.ReadError):
                async for item in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    got.append(item)

        assert attempt == _RECONNECT_TOTAL_ATTEMPTS
        assert sleep.await_count == _RECONNECT_TOTAL_ATTEMPTS
        assert len(got) == _RECONNECT_TOTAL_ATTEMPTS + 1

    @pytest.mark.asyncio
    async def test_resume_connect_timeout_uses_full_budget(self) -> None:
        """断网未恢复时 /resume 建连超时：属于续接阶段瞬态错误，用满重连预算。

        回归点：此前超时类被直接判为不可重连，第一次 /resume 没打通就上抛，
        长时断网永远无法恢复。
        """
        from agno.exceptions import RemoteServerUnavailableError

        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            yield "a"
            raise httpx.ReadError("original lost")

        def _resume() -> Any:
            async def _g() -> Any:
                raise RemoteServerUnavailableError(
                    "unavailable",
                    base_url="http://x",
                    original_error=httpx.ConnectTimeout("connect timed out"),
                )
                yield  # pragma: no cover

            return _g()

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ReadError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    pass
        assert sleep.await_count == _RECONNECT_ATTEMPTS_PER_DISCONNECT

    @pytest.mark.asyncio
    async def test_resume_5xx_uses_full_budget(self) -> None:
        """网关/远端 5xx 拒绝 /resume：在预算内重试，耗尽后上抛原始断开错误。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            yield "a"
            raise httpx.ReadError("original lost")

        def _resume() -> Any:
            async def _g() -> Any:
                raise _http_error(502, "bad gateway")
                yield  # pragma: no cover

            return _g()

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ReadError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    pass
        assert sleep.await_count == _RECONNECT_ATTEMPTS_PER_DISCONNECT

    @pytest.mark.asyncio
    async def test_resume_4xx_stops_immediately(self) -> None:
        """鉴权/配置类 4xx 重试无意义：不消耗预算，立即上抛原始错误。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            yield "a"
            raise httpx.ReadError("original lost")

        def _resume() -> Any:
            async def _g() -> Any:
                raise _http_error(401, "unauthorized")
                yield  # pragma: no cover

            return _g()

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ReadError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    pass
        assert sleep.await_count == 1

    @pytest.mark.asyncio
    async def test_no_reconnect_when_not_background(self) -> None:
        """非 background 模式连接断开 → 不重连、不退避，直接上抛。"""
        state = _RemoteStreamResumeState()
        state.background_active = False

        async def _initial() -> Any:
            yield "x"
            raise httpx.ReadError("lost")
            yield  # pragma: no cover

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ReadError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=lambda: _empty(),
                    can_reconnect=lambda: True,
                ):
                    pass
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_reconnect_without_run_id(self) -> None:
        """尚未拿到 remote_run_id（run 未开始）→ 不重连，直接上抛。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            raise httpx.ConnectError("refused")
            yield  # pragma: no cover

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ConnectError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=lambda: _empty(),
                    can_reconnect=lambda: False,
                ):
                    pass
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_read_timeout_triggers_single_confirmation_resume(self) -> None:
        """读超时不再直接结束：立即做一次确认式 /resume，成功则继续消费。"""
        from agno.exceptions import RemoteServerUnavailableError

        state = _RemoteStreamResumeState()
        state.background_active = True
        resumes = 0

        async def _initial() -> Any:
            yield "a"
            raise RemoteServerUnavailableError(
                "unavailable", base_url="http://x", original_error=httpx.ReadTimeout("t")
            )

        def _resume() -> Any:
            nonlocal resumes
            resumes += 1

            async def _g() -> Any:
                yield (5, "done")

            return _g()

        got: list[Any] = []
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            async for item in _with_resume_reconnect(
                _initial(),
                resume_state=state,
                reconnect_factory=_resume,
                can_reconnect=lambda: True,
                last_received_index=lambda: 0,
            ):
                got.append(item)
        assert got == ["a", (5, "done")]
        assert resumes == 1
        # 读超时前已静默足够久：立即确认，不再额外等待。
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_read_timeout_without_background_keeps_timeout(self) -> None:
        """非 background（无 buffer 可续）→ 读超时保持原语义，不尝试 /resume。"""
        from agno.exceptions import RemoteServerUnavailableError

        state = _RemoteStreamResumeState()
        state.background_active = False
        resume = MagicMock()

        async def _initial() -> Any:
            yield "a"
            raise RemoteServerUnavailableError(
                "unavailable", base_url="http://x", original_error=httpx.ReadTimeout("t")
            )

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(RemoteServerUnavailableError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=resume,
                    can_reconnect=lambda: True,
                ):
                    pass
        resume.assert_not_called()
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_read_timeout_confirmation_failure_is_single_shot(self) -> None:
        """确认式 /resume 自身失败（如无字节空闲超时）→ 只尝试一次并立即回原语义。"""
        from agno.exceptions import RemoteServerUnavailableError

        state = _RemoteStreamResumeState()
        state.background_active = True
        calls = 0

        async def _initial() -> Any:
            yield "a"
            raise RemoteServerUnavailableError(
                "unavailable", base_url="http://x", original_error=httpx.ReadTimeout("t")
            )

        def _resume() -> Any:
            nonlocal calls
            calls += 1

            async def _g() -> Any:
                raise _ResumeStreamIdleTimeout("no bytes")
                yield  # pragma: no cover

            return _g()

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(RemoteServerUnavailableError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    pass
        assert calls == 1
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_read_timeout_confirmation_empty_stream_keeps_timeout(self) -> None:
        """确认式 /resume 没有回放任何事件就结束 → 不能当作完成，回原 timeout 语义。"""
        from agno.exceptions import RemoteServerUnavailableError

        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            yield "a"
            raise RemoteServerUnavailableError(
                "unavailable", base_url="http://x", original_error=httpx.ReadTimeout("t")
            )

        async def _resume() -> Any:
            if False:  # pragma: no cover
                yield

        with patch("asyncio.sleep", new_callable=AsyncMock):
            with pytest.raises(RemoteServerUnavailableError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    pass

    @pytest.mark.asyncio
    async def test_read_timeout_confirmation_has_cap(self) -> None:
        """连续读超时：确认次数有上限，用尽后按原 timeout 语义结束。"""
        from agno.exceptions import RemoteServerUnavailableError

        state = _RemoteStreamResumeState()
        state.background_active = True
        resumes = 0

        async def _initial() -> Any:
            yield "a"
            raise RemoteServerUnavailableError(
                "unavailable", base_url="http://x", original_error=httpx.ReadTimeout("t")
            )

        def _resume() -> Any:
            nonlocal resumes
            resumes += 1

            async def _g() -> Any:
                yield f"r{resumes}"
                raise RemoteServerUnavailableError(
                    "unavailable",
                    base_url="http://x",
                    original_error=httpx.ReadTimeout("t"),
                )

            return _g()

        got: list[Any] = []
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(RemoteServerUnavailableError):
                async for item in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    got.append(item)
        assert resumes == _POST_TIMEOUT_RESUME_MAX
        assert got == ["a"] + [
            f"r{i}" for i in range(1, _POST_TIMEOUT_RESUME_MAX + 1)
        ]
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_floor_violation_is_not_resumable(self) -> None:
        """/resume 从更小索引回放（旧版数据库回放重排索引）→ 不续接、不重复投递。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            yield "a"
            raise httpx.ReadError("lost")

        async def _resume() -> Any:
            yield (0, "already-delivered")
            yield (1, "terminal")

        got: list[Any] = []
        with patch("asyncio.sleep", new_callable=AsyncMock):
            with pytest.raises(httpx.ReadError):
                async for item in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                    last_received_index=lambda: 5,
                ):
                    got.append(item)
        assert got == ["a"]

    @pytest.mark.asyncio
    async def test_not_resumable_reraises_original(self) -> None:
        """/resume 发现 run 不可续（构建失败）→ 重抛首个触发重连的原始错误。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            raise httpx.ReadError("original lost")
            yield  # pragma: no cover

        def _resume() -> Any:
            raise _RunNotResumableError("no entity id")

        with patch("asyncio.sleep", new_callable=AsyncMock):
            with pytest.raises(httpx.ReadError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    pass

    @pytest.mark.asyncio
    async def test_not_resumable_during_iteration_reraises_original(self) -> None:
        """/resume 流迭代期返回 error 元事件 → 重抛原始连接错误。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            raise httpx.ReadError("original lost")
            yield  # pragma: no cover

        def _resume() -> Any:
            async def _g() -> Any:
                raise _RunNotResumableError("run not in buffer")
                yield  # pragma: no cover

            return _g()

        with patch("asyncio.sleep", new_callable=AsyncMock):
            with pytest.raises(httpx.ReadError):
                async for _ in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    pass

    @pytest.mark.asyncio
    async def test_consumer_exception_not_masked_by_reconnect(self) -> None:
        """重连后消费方在处理事件时抛入的异常，不被 original_transport_exc 覆盖。"""
        state = _RemoteStreamResumeState()
        state.background_active = True

        async def _initial() -> Any:
            raise httpx.ReadError("lost")
            yield  # pragma: no cover

        async def _resume() -> Any:
            yield "ok"

        class _ConsumerRaise(Exception):
            pass

        with patch("asyncio.sleep", new_callable=AsyncMock):
            with pytest.raises(_ConsumerRaise):
                async for _item in _with_resume_reconnect(
                    _initial(),
                    resume_state=state,
                    reconnect_factory=_resume,
                    can_reconnect=lambda: True,
                ):
                    raise _ConsumerRaise()


async def _empty() -> Any:
    if False:  # pragma: no cover
        yield


# ---------------------------------------------------------------------------
# _build_resume_stream
# ---------------------------------------------------------------------------


class TestBuildResumeStream:
    @pytest.mark.asyncio
    async def test_yields_indexed_events_and_skips_meta(self) -> None:
        """/resume 流产出 (权威 event_index, event)，跳过 replay 元事件。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="agent-x")
        captured: dict[str, Any] = {}
        raw_lines = [
            'data: {"event": "RunContent", "event_index": 5, "run_id": "r1", "content": "hi"}',
            'data: {"event": "replay", "run_id": "r1"}',
            'data: {"event": "RunCompleted", "event_index": 6, "run_id": "r1", "content": "done"}',
        ]

        async def _raw(endpoint: str, data: dict[str, Any], headers: dict[str, str] | None) -> Any:
            captured["endpoint"] = endpoint
            captured["data"] = data
            captured["headers"] = headers
            for line in raw_lines:
                yield line

        # spec=AgentOSClient：真实 client 没有 _get_auth_headers，误写到 client 上
        # 会立即 AttributeError（此前裸 MagicMock 吞掉了该错误导致 bug 未被发现）
        from agno.client.os import AgentOSClient

        client = MagicMock(spec=AgentOSClient)
        client._astream_post_form_data = _raw
        runnable.agentos_client = client

        items: list[tuple[Any, Any, Any]] = []
        async for idx, ev in _build_resume_stream(
            runnable=runnable,
            remote_run_id="r1",
            last_event_index=4,
            session_id="sess",
            auth_token="jwt-1",
        ):
            items.append((idx, getattr(ev, "event", None), getattr(ev, "content", None)))
        assert captured["endpoint"] == "/agents/agent-x/runs/r1/resume"
        assert captured["data"] == {"last_event_index": 4, "session_id": "sess"}
        # 鉴权头经 runnable（BaseRemote）._get_auth_headers 正确生成并透传
        assert captured["headers"] == {"Authorization": "Bearer jwt-1"}
        # replay 元事件被跳过，仅产出两个带权威索引的真实事件
        assert items == [(5, "RunContent", "hi"), (6, "RunCompleted", "done")]

    @pytest.mark.asyncio
    async def test_error_meta_raises_not_resumable(self) -> None:
        """/resume 返回 error 元事件（run 不在 buffer）→ 抛 _RunNotResumableError。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="agent-x")
        raw_lines = ['data: {"event": "error", "error": "Run r1 not found in buffer or database"}']

        async def _raw(endpoint: str, data: dict[str, Any], headers: dict[str, str] | None) -> Any:
            for line in raw_lines:
                yield line

        from agno.client.os import AgentOSClient

        client = MagicMock(spec=AgentOSClient)
        client._astream_post_form_data = _raw
        runnable.agentos_client = client

        with pytest.raises(_RunNotResumableError):
            async for _ in _build_resume_stream(
                runnable=runnable,
                remote_run_id="r1",
                last_event_index=4,
                session_id="sess",
                auth_token=None,
            ):
                pass

    @pytest.mark.asyncio
    async def test_idle_timeout_raises_resume_idle_timeout(self) -> None:
        """重建流长时间无任何字节（含心跳）→ 空闲超时，避免再挂满读超时。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="agent-x")

        async def _raw(endpoint: str, data: dict[str, Any], headers: dict[str, str] | None) -> Any:
            await asyncio.sleep(0.05)
            yield 'data: {"event": "RunContent", "event_index": 5, "content": "hi"}'

        from agno.client.os import AgentOSClient

        client = MagicMock(spec=AgentOSClient)
        client._astream_post_form_data = _raw
        runnable.agentos_client = client

        with pytest.raises(_ResumeStreamIdleTimeout):
            async for _ in _build_resume_stream(
                runnable=runnable,
                remote_run_id="r1",
                last_event_index=4,
                session_id="sess",
                auth_token=None,
                idle_timeout=0.01,
            ):
                pass

    @pytest.mark.asyncio
    async def test_heartbeat_lines_reset_idle_timeout(self) -> None:
        """心跳注释行也是"有字节"：重建流存活时不会被空闲超时误杀。"""
        from agno.agent import RemoteAgent

        runnable = RemoteAgent(base_url="http://host", agent_id="agent-x")

        async def _raw(endpoint: str, data: dict[str, Any], headers: dict[str, str] | None) -> Any:
            for _ in range(3):
                yield ": heartbeat"
                await asyncio.sleep(0.01)
            yield 'data: {"event": "RunCompleted", "event_index": 5, "content": "done"}'

        from agno.client.os import AgentOSClient

        client = MagicMock(spec=AgentOSClient)
        client._astream_post_form_data = _raw
        runnable.agentos_client = client

        items = [
            item
            async for item in _build_resume_stream(
                runnable=runnable,
                remote_run_id="r1",
                last_event_index=4,
                session_id="sess",
                auth_token=None,
                idle_timeout=0.5,
            )
        ]
        assert [(idx, getattr(ev, "event", None)) for idx, ev in items] == [
            (5, "RunCompleted")
        ]


# ---------------------------------------------------------------------------
# 集成：stream_remote_run 带 background / iter_runnable_events 断线重连
# ---------------------------------------------------------------------------


class TestIntegration:
    @pytest.mark.asyncio
    async def test_stream_remote_run_sends_background(self) -> None:
        """首次 arun 请求携带 background=True，且正常完成。"""
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            yield _ev(RunEvent.run_completed.value, "r1", content="done")

        runnable = MagicMock()
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        # 默认关闭总开关，这里显式开启以验证"启用 background 时标准员工正常携带"。
        # 版本 / DB / 外部适配器三个远端探测均放行为真，单独聚焦 arun 携带 background。
        with patch(
            "configuration.get_active_config",
            return_value=MagicMock(digital_worker_enable_background=True),
        ), patch(
            "digital_worker.streaming._remote_agno_version_supports_background",
            new=AsyncMock(return_value=True),
        ), patch(
            "digital_worker.streaming._remote_entity_has_db",
            new=AsyncMock(return_value=True),
        ), patch(
            "digital_worker.streaming._is_external_adapter_remote",
            new=AsyncMock(return_value=False),
        ):
            async for item in stream_remote_run(
                step_id="s1",
                is_workflow_cancelled=AsyncMock(return_value=False),
                agent_info=agent_info,
                instruction="hi",
                runnable=runnable,
                run_session_id="sess",
                user_id="u",
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        assert captured["background"] is True
        assert terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_stream_remote_run_skips_background_for_sandbox_worker(self) -> None:
        """沙箱类型数字员工（worker_type=skills）不发送 background，避免远端 encode 崩溃。"""
        from agno.run.agent import RunEvent

        agent_info = _agent_info().model_copy(update={"worker_type": "skills"})
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            yield _ev(RunEvent.run_completed.value, "r1", content="done")

        runnable = MagicMock()
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in stream_remote_run(
            step_id="s1",
            is_workflow_cancelled=AsyncMock(return_value=False),
            agent_info=agent_info,
            instruction="hi",
            runnable=runnable,
            run_session_id="sess",
            user_id="u",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)
        # 不携带 background 参数（远端 BaseExternalAgent 不支持，会触发 encode 崩溃）
        assert captured.get("background") is None

    @pytest.mark.asyncio
    async def test_stream_remote_run_probes_framework_for_self_deployed(self) -> None:
        """自部署外部适配器员工（worker_type 为空、远端 framework 命中）→ 不发送 background。"""
        from agno.run.agent import RunEvent

        agent_info = _agent_info()  # worker_type 为空，无法用 worker_type 识别
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            yield _ev(RunEvent.run_completed.value, "r1", content="done")

        runnable = MagicMock()
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        # 显式开启总开关，使探测路径真正被执行（worker_type 为空 + 探测命中）。
        # 版本 / DB 探测放行为真、外部适配器探测命中，验证 framework 判定能单独
        # 关掉 background。
        with patch(
            "configuration.get_active_config",
            return_value=MagicMock(digital_worker_enable_background=True),
        ), patch(
            "digital_worker.streaming._remote_agno_version_supports_background",
            new=AsyncMock(return_value=True),
        ), patch(
            "digital_worker.streaming._remote_entity_has_db",
            new=AsyncMock(return_value=True),
        ), patch(
            "digital_worker.streaming._is_external_adapter_remote",
            new=AsyncMock(return_value=True),
        ):
            async for item in stream_remote_run(
                step_id="s1",
                is_workflow_cancelled=AsyncMock(return_value=False),
                agent_info=agent_info,
                instruction="hi",
                runnable=runnable,
                run_session_id="sess",
                user_id="u",
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        assert captured.get("background") is None
        assert terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_stream_remote_run_skills_worker_skips_probe(self) -> None:
        """沙箱员工 worker_type=skills 直接禁用 background，不触发远端 framework 探测。"""
        from agno.run.agent import RunEvent

        agent_info = _agent_info().model_copy(update={"worker_type": "skills"})
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            yield _ev(RunEvent.run_completed.value, "r1", content="done")

        runnable = MagicMock()
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        with patch(
            "digital_worker.streaming._is_external_adapter_remote",
            new=AsyncMock(),
        ) as probe:
            async for item in stream_remote_run(
                step_id="s1",
                is_workflow_cancelled=AsyncMock(return_value=False),
                agent_info=agent_info,
                instruction="hi",
                runnable=runnable,
                run_session_id="sess",
                user_id="u",
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        probe.assert_not_awaited()
        assert captured.get("background") is None
        assert terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_stream_remote_run_disabled_by_master_switch(self) -> None:
        """DIGITAL_WORKER_ENABLE_BACKGROUND=False 总开关：标准员工也不发 background、不探测。"""
        from agno.run.agent import RunEvent

        agent_info = _agent_info()  # worker_type 为空；总开关关闭时直接禁用
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            yield _ev(RunEvent.run_completed.value, "r1", content="done")

        runnable = MagicMock()
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        with patch(
            "configuration.get_active_config",
            return_value=MagicMock(digital_worker_enable_background=False),
        ), patch(
            "digital_worker.streaming._is_external_adapter_remote",
            new=AsyncMock(return_value=False),
        ) as probe:
            async for item in stream_remote_run(
                step_id="s1",
                is_workflow_cancelled=AsyncMock(return_value=False),
                agent_info=agent_info,
                instruction="hi",
                runnable=runnable,
                run_session_id="sess",
                user_id="u",
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        probe.assert_not_awaited()
        assert captured.get("background") is None
        assert terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_stream_remote_run_sandbox_worker_strips_forwarded_background(self) -> None:
        """沙箱员工即使上游 kwargs 透传了 background=True，也会被显式剔除不发送。"""
        from agno.run.agent import RunEvent

        agent_info = _agent_info().model_copy(update={"worker_type": "skills"})
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            yield _ev(RunEvent.run_completed.value, "r1", content="done")

        runnable = MagicMock()
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in stream_remote_run(
            step_id="s1",
            is_workflow_cancelled=AsyncMock(return_value=False),
            agent_info=agent_info,
            instruction="hi",
            runnable=runnable,
            run_session_id="sess",
            user_id="u",
            background=True,
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)
        # _REMOTE_ARUN_FORWARD_KEYS 允许 background 随 kwargs 透传，skills 分支
        # 必须剔除，否则远端 resumable streamer 会因原始事件对象编码崩溃
        assert captured.get("background") is None
        assert terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_stream_remote_run_workflow_skips_background(self) -> None:
        """workflow 类型数字员工不发送 background，也不触发远端探测。"""
        from agno.workflow import RemoteWorkflow

        agent_info = _agent_info()
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            # workflow 实体的完成事件名是 WorkflowCompleted（非 RunCompleted），
            # 否则 iter_runnable_events 判定流未正常结束 → error 终态。
            yield _ev("WorkflowCompleted", "r1", content="done")

        runnable = MagicMock(spec=RemoteWorkflow)
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        with patch(
            "configuration.get_active_config",
            return_value=MagicMock(digital_worker_enable_background=True),
        ), patch(
            "digital_worker.streaming._remote_agno_version_supports_background",
            new=AsyncMock(return_value=True),
        ) as version_probe, patch(
            "digital_worker.streaming._remote_entity_has_db",
            new=AsyncMock(return_value=True),
        ) as db_probe, patch(
            "digital_worker.streaming._is_external_adapter_remote",
            new=AsyncMock(return_value=False),
        ) as ext_probe:
            async for item in stream_remote_run(
                step_id="s1",
                is_workflow_cancelled=AsyncMock(return_value=False),
                agent_info=agent_info,
                instruction="hi",
                runnable=runnable,
                run_session_id="sess",
                user_id="u",
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        version_probe.assert_not_awaited()
        db_probe.assert_not_awaited()
        ext_probe.assert_not_awaited()
        assert captured.get("background") is None
        assert terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_stream_remote_run_old_agno_version_disables_background(self) -> None:
        """远端 agno 版本不达标（探测返回 False）→ 不发送 background，后续探测短路。"""
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            yield _ev(RunEvent.run_completed.value, "r1", content="done")

        runnable = MagicMock()
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        with patch(
            "configuration.get_active_config",
            return_value=MagicMock(digital_worker_enable_background=True),
        ), patch(
            "digital_worker.streaming._remote_agno_version_supports_background",
            new=AsyncMock(return_value=False),
        ) as version_probe, patch(
            "digital_worker.streaming._remote_entity_has_db",
            new=AsyncMock(return_value=True),
        ) as db_probe, patch(
            "digital_worker.streaming._is_external_adapter_remote",
            new=AsyncMock(return_value=False),
        ) as ext_probe:
            async for item in stream_remote_run(
                step_id="s1",
                is_workflow_cancelled=AsyncMock(return_value=False),
                agent_info=agent_info,
                instruction="hi",
                runnable=runnable,
                run_session_id="sess",
                user_id="u",
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        version_probe.assert_awaited_once()
        db_probe.assert_not_awaited()
        ext_probe.assert_not_awaited()
        assert captured.get("background") is None
        assert terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_stream_remote_run_without_db_disables_background(self) -> None:
        """远端实体未配置 DB（探测返回 False）→ 不发送 background。"""
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        captured: dict[str, Any] = {}

        async def _fake_arun(instruction: str, **kwargs: Any) -> Any:
            captured["background"] = kwargs.get("background")
            yield _ev(RunEvent.run_completed.value, "r1", content="done")

        runnable = MagicMock()
        runnable.arun = _fake_arun

        terminals: list[DigitalWorkerTerminalState] = []
        with patch(
            "configuration.get_active_config",
            return_value=MagicMock(digital_worker_enable_background=True),
        ), patch(
            "digital_worker.streaming._remote_agno_version_supports_background",
            new=AsyncMock(return_value=True),
        ) as version_probe, patch(
            "digital_worker.streaming._remote_entity_has_db",
            new=AsyncMock(return_value=False),
        ) as db_probe, patch(
            "digital_worker.streaming._is_external_adapter_remote",
            new=AsyncMock(return_value=False),
        ) as ext_probe:
            async for item in stream_remote_run(
                step_id="s1",
                is_workflow_cancelled=AsyncMock(return_value=False),
                agent_info=agent_info,
                instruction="hi",
                runnable=runnable,
                run_session_id="sess",
                user_id="u",
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        version_probe.assert_awaited_once()
        db_probe.assert_awaited_once()
        ext_probe.assert_not_awaited()
        assert captured.get("background") is None
        assert terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_iter_runnable_events_reconnect_mid_stream(self) -> None:
        """事件流中途断开 → 用 /resume 重连续传，事件与累计内容无丢失。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        resume_state = _RemoteStreamResumeState()
        resume_state.background_active = True

        ev1 = _ev(RunEvent.run_content.value, "r1", content="你好")
        ev2 = _ev(RunEvent.run_content.value, "r1", content="世界")
        ev3 = _ev(RunEvent.run_completed.value, "r1", content="你好世界")

        async def _initial_stream() -> Any:
            yield ev1
            yield ev2
            raise httpx.ReadError("connection lost mid-stream")

        async def _fake_resume_stream(**kwargs: Any) -> Any:
            # /resume 流产出 (权威 event_index, event)
            captured["last_event_index"] = kwargs["last_event_index"]
            yield (2, ev3)

        yielded: list[Any] = []
        terminals: list[DigitalWorkerTerminalState] = []
        captured: dict[str, Any] = {}
        with patch("digital_worker.streaming._build_resume_stream", side_effect=_fake_resume_stream), patch(
            "asyncio.sleep", new_callable=AsyncMock
        ) as sleep, patch("digital_worker.transport.random.uniform", return_value=0.0):
            async for item in iter_runnable_events(
                step_id="s1",
                agent_info=agent_info,
                runnable=runnable,
                stream=_initial_stream(),
                session_state=None,
                run_session_id="sess",
                user_id="u",
                instruction="hi",
                stream_resume_state=resume_state,
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
                else:
                    yielded.append(item)

        assert [e.event for e in yielded] == ["RunContent", "RunContent", "RunCompleted"]
        assert terminals and terminals[-1].status == "completed"
        # 断点累计内容保留，完成事件覆盖为最终内容
        assert terminals[-1].accumulated_content == "你好世界"
        # 旧版/无 event_index 的流仍按接收顺序计数：两个事件后边界为 1。
        assert captured["last_event_index"] == 1
        sleep.assert_awaited_once_with(_RECONNECT_BACKOFF_BASE_SECONDS)

    @pytest.mark.asyncio
    async def test_iter_runnable_events_read_timeout_confirms_with_resume(self) -> None:
        """读超时（静默断网）→ 确认式 /resume 取回终态，不再直接判 timeout。"""
        from agno.agent import RemoteAgent
        from agno.exceptions import RemoteServerUnavailableError
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        resume_state = _RemoteStreamResumeState()
        resume_state.background_active = True

        ev1 = _ev(RunEvent.run_content.value, "r1", content="已完成一半")
        ev_done = _ev(RunEvent.run_completed.value, "r1", content="已完成一半并收尾")

        async def _initial_stream() -> Any:
            yield ev1
            raise RemoteServerUnavailableError(
                "unavailable",
                base_url="http://host",
                original_error=httpx.ReadTimeout("silent partition"),
            )

        resume_calls = 0

        async def _fake_resume_stream(**kwargs: Any) -> Any:
            nonlocal resume_calls
            resume_calls += 1
            yield (1, ev_done)

        terminals: list[DigitalWorkerTerminalState] = []
        with patch(
            "digital_worker.streaming._build_resume_stream", side_effect=_fake_resume_stream
        ), patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            async for item in iter_runnable_events(
                step_id="s1",
                agent_info=agent_info,
                runnable=runnable,
                stream=_initial_stream(),
                session_state=None,
                run_session_id="sess",
                user_id="u",
                instruction="hi",
                stream_resume_state=resume_state,
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        assert resume_calls == 1
        assert terminals and terminals[-1].status == "completed"
        # 确认式续接不额外等待。
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_iter_runnable_events_read_timeout_empty_resume_stays_timeout(self) -> None:
        """确认式 /resume 无事件就结束 → 保留 timeout 终态，不能伪装完成。"""
        from agno.agent import RemoteAgent
        from agno.exceptions import RemoteServerUnavailableError
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        resume_state = _RemoteStreamResumeState()
        resume_state.background_active = True

        ev1 = _ev(RunEvent.run_content.value, "r1", content="部分")

        async def _initial_stream() -> Any:
            yield ev1
            raise RemoteServerUnavailableError(
                "unavailable",
                base_url="http://host",
                original_error=httpx.ReadTimeout("silent partition"),
            )

        async def _empty_resume_stream(**kwargs: Any) -> Any:
            if False:  # pragma: no cover
                yield

        terminals: list[DigitalWorkerTerminalState] = []
        with patch(
            "digital_worker.streaming._build_resume_stream", side_effect=_empty_resume_stream
        ), patch("asyncio.sleep", new_callable=AsyncMock):
            async for item in iter_runnable_events(
                step_id="s1",
                agent_info=agent_info,
                runnable=runnable,
                stream=_initial_stream(),
                session_state=None,
                run_session_id="sess",
                user_id="u",
                instruction="hi",
                stream_resume_state=resume_state,
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        assert terminals and terminals[-1].status == "timeout"

    @pytest.mark.asyncio
    async def test_iter_runnable_events_floor_violating_replay_not_delivered(self) -> None:
        """旧版 /resume 从 0 重排索引回放 → 不重复投递，按原断开错误结束。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        resume_state = _RemoteStreamResumeState()
        resume_state.background_active = True

        ev1 = _ev(RunEvent.run_content.value, "r1", content="已交付")
        ev_done = _ev(RunEvent.run_completed.value, "r1", content="已交付并收尾")

        async def _initial_stream() -> Any:
            yield ev1
            raise httpx.ReadError("connection lost")

        async def _fake_resume_stream(**kwargs: Any) -> Any:
            # 旧版 agno 数据库回放忽略 last_event_index，从 0 重新编号。
            yield (0, ev1)
            yield (1, ev_done)

        delivered: list[Any] = []
        with patch(
            "digital_worker.streaming._build_resume_stream", side_effect=_fake_resume_stream
        ), patch("asyncio.sleep", new_callable=AsyncMock):
            with pytest.raises(httpx.ReadError):
                async for item in iter_runnable_events(
                    step_id="s1",
                    agent_info=agent_info,
                    runnable=runnable,
                    stream=_initial_stream(),
                    session_state=None,
                    run_session_id="sess",
                    user_id="u",
                    instruction="hi",
                    stream_resume_state=resume_state,
                ):
                    delivered.append(item)
        assert [e.event for e in delivered] == ["RunContent"]

    @pytest.mark.asyncio
    async def test_initial_stream_uses_event_index_for_resume_boundary(self) -> None:
        """初始流带 event_index 时用权威索引做 /resume 边界，不能按事件个数计数。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        resume_state = _RemoteStreamResumeState()
        resume_state.background_active = True

        ev1 = _ev(RunEvent.run_content.value, "r1", content="第一段")
        ev1.event_index = 0
        ev2 = _ev(RunEvent.run_content.value, "r1", content="第二段")
        ev2.event_index = 1
        # 模拟重试/队列 attempt 留下的空洞：没有索引 2，直接跳到 3。
        ev3 = _ev(RunEvent.run_content.value, "r1", content="第三段")
        ev3.event_index = 3
        ev4 = _ev(RunEvent.run_completed.value, "r1", content="第一段第二段第三段")

        async def _initial_stream() -> Any:
            yield ev1
            yield ev2
            yield ev3
            raise httpx.ReadError("connection lost mid-stream")

        captured: dict[str, Any] = {}

        async def _fake_resume_stream(**kwargs: Any) -> Any:
            captured["last_event_index"] = kwargs["last_event_index"]
            yield (4, ev4)

        terminals: list[DigitalWorkerTerminalState] = []
        with patch("digital_worker.streaming._build_resume_stream", side_effect=_fake_resume_stream), patch(
            "asyncio.sleep", new_callable=AsyncMock
        ):
            async for item in iter_runnable_events(
                step_id="s1",
                agent_info=agent_info,
                runnable=runnable,
                stream=_initial_stream(),
                session_state=None,
                run_session_id="sess",
                user_id="u",
                instruction="hi",
                stream_resume_state=resume_state,
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)

        # 收到 3 个事件，但最后一条的权威索引是 3；按计数会错发 2（重放索引 3）。
        assert captured["last_event_index"] == 3
        assert terminals and terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_unindexed_event_not_counted_after_index_seen(self) -> None:
        """见过权威索引后，无索引事件（未进远端 buffer）不再抬高重连边界。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        resume_state = _RemoteStreamResumeState()
        resume_state.background_active = True

        ev1 = _ev(RunEvent.run_content.value, "r1", content="已入 buffer")
        ev1.event_index = 0
        ev2 = _ev(RunEvent.run_content.value, "r1", content="未入 buffer")
        ev2.event_index = None
        ev3 = _ev(RunEvent.run_completed.value, "r1", content="完成")

        async def _initial_stream() -> Any:
            yield ev1
            yield ev2
            raise httpx.ReadError("connection lost mid-stream")

        captured: dict[str, Any] = {}

        async def _fake_resume_stream(**kwargs: Any) -> Any:
            captured["last_event_index"] = kwargs["last_event_index"]
            yield (1, ev3)

        terminals: list[DigitalWorkerTerminalState] = []
        with patch("digital_worker.streaming._build_resume_stream", side_effect=_fake_resume_stream), patch(
            "asyncio.sleep", new_callable=AsyncMock
        ):
            async for item in iter_runnable_events(
                step_id="s1",
                agent_info=agent_info,
                runnable=runnable,
                stream=_initial_stream(),
                session_state=None,
                run_session_id="sess",
                user_id="u",
                instruction="hi",
                stream_resume_state=resume_state,
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)

        # 无索引事件没有进 buffer，边界应停在 0；按旧逻辑会错误地推到 1。
        assert captured["last_event_index"] == 0
        assert terminals and terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_iter_runnable_events_no_reconnect_when_not_background(self) -> None:
        """非 background 模式断开 → 不重连，异常原样上抛。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        resume_state = _RemoteStreamResumeState()
        resume_state.background_active = False

        ev1 = _ev(RunEvent.run_content.value, "r1", content="部分")

        async def _initial_stream() -> Any:
            yield ev1
            raise httpx.ReadError("connection lost")

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ReadError):
                async for _ in iter_runnable_events(
                    step_id="s1",
                    agent_info=agent_info,
                    runnable=runnable,
                    stream=_initial_stream(),
                    session_state=None,
                    run_session_id="sess",
                    user_id="u",
                    instruction="hi",
                    stream_resume_state=resume_state,
                ):
                    pass
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_iter_runnable_events_normalizes_dict_content(self) -> None:
        """RunContent 事件 content 为 dict（结构化输出/多模态）时，源头归一化为 str。

        回归 agno ``models/base.py`` 消费工具 async-generator 输出时
        ``function_call_output += item.content or ""`` 的 str+dict 缺陷：
        ``RunContentEvent.content`` 类型是 ``Optional[Any]``，结构化输出/多模态下
        是 dict/list，修复前原样透传给下游会抛 ``TypeError: can only concatenate
        str (not "dict") to str``。此处验证事件源头已把 dict 序列化为 JSON 文本。
        """
        import json

        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")

        ev1 = _ev(
            RunEvent.run_content.value,
            "r1",
            content={"type": "text", "text": "结构化结果"},
        )
        ev2 = _ev(RunEvent.run_completed.value, "r1", content="ok")

        async def _stream() -> Any:
            yield ev1
            yield ev2

        yielded: list[Any] = []
        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)
            else:
                yielded.append(item)

        assert yielded and yielded[0].event == "RunContent"
        content = yielded[0].content
        assert isinstance(content, str), f"dict content 应归一化为 str: {content!r}"
        assert json.loads(content) == {"type": "text", "text": "结构化结果"}
        assert terminals and terminals[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_continue_completion_does_not_mark_repeated_streamed_content(self) -> None:
        """续跑已流式输出完整内容时，完成事件重复内容不应触发摘要补发。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")

        async def _stream() -> Any:
            yield _ev(RunEvent.run_content.value, "r1", content="最终答案")
            yield _ev(RunEvent.run_completed.value, "r1", content="最终答案")

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_accumulated_content="暂停前内容",
            initial_remote_run_id="r1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].accumulated_content == "最终答案"
        assert terminals[-1].content_may_exceed_streamed is False

    @pytest.mark.asyncio
    async def test_continue_completion_without_streamed_content_marks_summary_needed(self) -> None:
        """续跑未产生 RunContent 时，完成事件内容仍需补发摘要。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")

        async def _stream() -> Any:
            yield _ev(RunEvent.run_completed.value, "r1", content="终态答案")

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_remote_run_id="r1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].content_may_exceed_streamed is True

    @pytest.mark.asyncio
    async def test_multi_round_continue_replayed_completion_not_marked(self) -> None:
        """多轮续跑远端重放全量终态（含暂停前内容）时，按本轮+暂停前拼接命中去重，不附摘要。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")

        async def _stream() -> Any:
            # 第 1 轮已流式"你好"（经 initial_accumulated_content 传入），
            # 本轮流式"世界"，完成事件重放全量"你好世界"。
            yield _ev(RunEvent.run_content.value, "r1", content="世界")
            yield _ev(RunEvent.run_completed.value, "r1", content="你好世界")

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_accumulated_content="你好",
            initial_remote_run_id="r1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].accumulated_content == "你好世界"
        assert terminals[-1].content_may_exceed_streamed is False

    @pytest.mark.asyncio
    async def test_multi_round_continue_completion_exceeding_stream_marks(self) -> None:
        """多轮续跑完成内容超出已流式拼接（重放+未流式尾巴）时，仍需补摘要。"""
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")

        async def _stream() -> Any:
            yield _ev(RunEvent.run_content.value, "r1", content="世界")
            yield _ev(
                RunEvent.run_completed.value, "r1", content="你好世界，另有一段未经增量流式的补充"
            )

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_accumulated_content="你好",
            initial_remote_run_id="r1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].content_may_exceed_streamed is True

    @pytest.mark.asyncio
    async def test_team_continue_leader_stream_dedup_ignores_member_deltas(self) -> None:
        """Team 续跑 leader 流式完整时去重；成员 RunContent 交错不应导致恒判未流式。"""
        from agno.run.agent import RunEvent
        from agno.run.team import TeamRunEvent
        from agno.team import RemoteTeam

        agent_info = _agent_info()
        runnable = RemoteTeam(base_url="http://host", team_id="dw-team")

        async def _stream() -> Any:
            # 成员中间发言（RunContent，run_id=member-1）与 leader 答案流式
            # （TeamRunContent，run_id=team-1）交错；leader 拼接 == 完成事件内容。
            yield _ev(RunEvent.run_content.value, "member-1", content="成员中间发言")
            yield _ev(TeamRunEvent.run_content.value, "team-1", content="最终")
            yield _ev(RunEvent.run_content.value, "member-1", content="成员其他输出")
            yield _ev(TeamRunEvent.run_content.value, "team-1", content="答案")
            yield _ev(TeamRunEvent.run_completed.value, "team-1", content="最终答案")

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_remote_run_id="team-1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].accumulated_content == "最终答案"
        assert terminals[-1].content_may_exceed_streamed is False

    @pytest.mark.asyncio
    async def test_team_continue_without_leader_stream_marks_summary(self) -> None:
        """Team 续跑 leader 未流式（只有成员增量）时，完成事件内容仍需补摘要。"""
        from agno.run.agent import RunEvent
        from agno.run.team import TeamRunEvent
        from agno.team import RemoteTeam

        agent_info = _agent_info()
        runnable = RemoteTeam(base_url="http://host", team_id="dw-team")

        async def _stream() -> Any:
            yield _ev(RunEvent.run_content.value, "member-1", content="成员中间发言")
            yield _ev(TeamRunEvent.run_completed.value, "team-1", content="最终答案")

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_remote_run_id="team-1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].content_may_exceed_streamed is True

    @pytest.mark.asyncio
    async def test_workflow_continue_streamed_completion_deduped(self) -> None:
        """Workflow 续跑完成内容与本轮 step RunContent 流式拼接相等时，去重不附摘要。

        回归钉：f43ca68 曾以「WorkflowCompleted 没有对应的内容事件通道」为由
        恒判未流式，但 workflow step 的增量同样以 RunContent 流经本循环。
        """
        from agno.run.agent import RunEvent
        from agno.workflow import RemoteWorkflow

        agent_info = _agent_info()
        runnable = RemoteWorkflow(base_url="http://host", workflow_id="dw-wf")

        async def _stream() -> Any:
            yield _ev(RunEvent.run_content.value, "step-1", content="最终答案")
            yield _ev("WorkflowCompleted", "wf-1", content="最终答案")

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_remote_run_id="wf-1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].status == "completed"
        assert terminals[-1].accumulated_content == "最终答案"
        assert terminals[-1].content_may_exceed_streamed is False

    @pytest.mark.asyncio
    async def test_workflow_continue_completion_beyond_stream_marks(self) -> None:
        """Workflow 续跑完成内容超出本轮流式拼接（部分结果未经增量）时，仍附摘要。"""
        from agno.run.agent import RunEvent
        from agno.workflow import RemoteWorkflow

        agent_info = _agent_info()
        runnable = RemoteWorkflow(base_url="http://host", workflow_id="dw-wf")

        async def _stream() -> Any:
            yield _ev(RunEvent.run_content.value, "step-1", content="甲段")
            yield _ev("WorkflowCompleted", "wf-1", content="甲段+未经流式的乙段")

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_remote_run_id="wf-1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].content_may_exceed_streamed is True
        assert terminals[-1].accumulated_content == "甲段+未经流式的乙段"

    @pytest.mark.asyncio
    async def test_dict_completion_content_not_streamed_marks_summary(self) -> None:
        """结构化输出终态（dict content）未经 RunContent 流式时，归一化后附摘要。

        回归钉：f43ca68 的 isinstance(str) 门槛会整体跳过非字符串终态，
        dict 结果既不进增量捕获也不进附加摘要，内容整体丢失。
        """
        import json

        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        payload = {"answer": "结果", "score": 1}

        async def _stream() -> Any:
            yield _ev(RunEvent.run_completed.value, "r1", content=payload)

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_remote_run_id="r1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        expected = json.dumps(payload, ensure_ascii=False)
        assert terminals and terminals[-1].status == "completed"
        assert terminals[-1].accumulated_content == expected
        assert terminals[-1].content_may_exceed_streamed is True

    @pytest.mark.asyncio
    async def test_dict_completion_matching_streamed_json_deduped(self) -> None:
        """dict 终态与本轮已流式（源头归一化后的）JSON 增量相等时，去重不附摘要。"""
        import json

        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")
        payload = {"answer": "结果"}
        streamed_json = json.dumps(payload, ensure_ascii=False)

        async def _stream() -> Any:
            # 远端把结构化结果整体作为一个 RunContent 增量流出（源头归一化为 JSON str）
            yield _ev(RunEvent.run_content.value, "r1", content=streamed_json)
            yield _ev(RunEvent.run_completed.value, "r1", content=payload)

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            initial_remote_run_id="r1",
            overwrite_accumulated_on_complete=True,
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)

        assert terminals and terminals[-1].accumulated_content == streamed_json
        assert terminals[-1].content_may_exceed_streamed is False

    @pytest.mark.asyncio
    async def test_iter_runnable_events_serializes_non_json_content(self) -> None:
        """content 内嵌非 JSON 可序列化对象（bytes/嵌套 BaseModel）时仍归一化为 str。

        ``json.dumps`` 默认对 bytes/datetime 等抛 ``TypeError: Object of type bytes
        is not JSON serializable``，会向上传播到 agno 消费端被吞掉、工具输出丢失
        （与修复前的失败表现一致）。``default=str`` 兜底后序列化"全函数"不炸，
        罕见值退化为字符串文本。
        """
        from agno.agent import RemoteAgent
        from agno.run.agent import RunEvent

        agent_info = _agent_info()
        runnable = RemoteAgent(base_url="http://host", agent_id="dw-test")

        ev1 = _ev(RunEvent.run_content.value, "r1", content={"blob": b"\x00\x01"})
        ev2 = _ev(RunEvent.run_completed.value, "r1", content="ok")

        async def _stream() -> Any:
            yield ev1
            yield ev2

        yielded: list[Any] = []
        terminals: list[DigitalWorkerTerminalState] = []
        async for item in iter_runnable_events(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            session_state=None,
            run_session_id="sess",
            user_id="u",
            instruction="hi",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)
            else:
                yielded.append(item)

        content = yielded[0].content
        assert isinstance(content, str), f"非 JSON 内容应兜底为 str: {content!r}"
        assert "blob" in content
        assert terminals and terminals[-1].status == "completed"


# ---------------------------------------------------------------------------
# stream_remote_continue：不发送 background、断线不 /resume 重连
# ---------------------------------------------------------------------------


class TestStreamRemoteContinue:
    def _pause_signal(self, runnable: Any) -> DigitalWorkerPauseSignal:
        from agno.run.agent import RunEvent

        return DigitalWorkerPauseSignal(
            remote_run_id="r1",
            pause_event=_ev(RunEvent.run_paused.value, "r1"),
            accumulated_content="部分",
            runnable=runnable,
        )

    @pytest.mark.asyncio
    async def test_continue_sends_no_background(self) -> None:
        """continue 请求不携带 background 参数（run 绑定连接，与旧行为一致）。"""
        from agno.run.agent import RunEvent

        captured: dict[str, Any] = {}

        async def _fake_acontinue_run(**kwargs: Any) -> Any:
            captured.update(kwargs)
            yield _ev(RunEvent.run_completed.value, "r1", content="完成")

        runnable = MagicMock()
        runnable.acontinue_run = _fake_acontinue_run

        terminals: list[DigitalWorkerTerminalState] = []
        async for item in stream_remote_continue(
            step_id="s1",
            is_workflow_cancelled=AsyncMock(return_value=False),
            agent_info=_agent_info(),
            paused_signal=self._pause_signal(runnable),
            updated_tool=MagicMock(),
            continue_session_id="sess",
            user_id="u",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)
        assert "background" not in captured
        assert terminals and terminals[-1].status == "completed"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", ["connect_error", "connect_timeout", "http_429"])
    async def test_continue_retries_connect_error_before_any_event(
        self, monkeypatch, failure,
    ) -> None:
        """未交付事件的安全错误按原预算重试，每次尝试都重建观察者。"""
        from agno.run.agent import RunEvent
        from digital_worker.hitl import continuation

        attempts = 0
        observers = []
        original = continuation.StreamObservers

        def observe(**kwargs):
            observer = original(**kwargs)
            observers.append(observer)
            return observer

        monkeypatch.setattr(continuation, "StreamObservers", observe)
        error = {
            "connect_error": httpx.ConnectError("connection refused"),
            "connect_timeout": httpx.ConnectTimeout("connection timeout"),
            "http_429": _http_error(429, "too many requests"),
        }[failure]

        async def _fake_acontinue_run(**kwargs: Any) -> Any:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise error
            yield _ev(RunEvent.run_completed.value, "r1", content="完成")

        runnable = MagicMock()
        runnable.acontinue_run = _fake_acontinue_run

        terminals: list[DigitalWorkerTerminalState] = []
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            async for item in stream_remote_continue(
                step_id="s1",
                is_workflow_cancelled=AsyncMock(return_value=False),
                agent_info=_agent_info(),
                paused_signal=self._pause_signal(runnable),
                updated_tool=MagicMock(),
                continue_session_id="sess",
                user_id="u",
            ):
                if isinstance(item, DigitalWorkerTerminalState):
                    terminals.append(item)
        assert attempts == 2
        assert len(observers) == 2
        assert observers[0] is not observers[1]
        assert terminals and terminals[-1].status == "completed"
        sleep.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_continue_connect_retry_budget_exhausted(self) -> None:
        """续跑请求连续建连失败 → 用尽重试预算后上抛，交由调用方标记失败。"""
        attempts = 0

        async def _fake_acontinue_run(**kwargs: Any) -> Any:
            nonlocal attempts
            attempts += 1
            raise httpx.ConnectError("connection refused")
            yield  # pragma: no cover

        runnable = MagicMock()
        runnable.acontinue_run = _fake_acontinue_run

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ConnectError):
                async for _ in stream_remote_continue(
                    step_id="s1",
                    is_workflow_cancelled=AsyncMock(return_value=False),
                    agent_info=_agent_info(),
                    paused_signal=self._pause_signal(runnable),
                    updated_tool=MagicMock(),
                    continue_session_id="sess",
                    user_id="u",
                ):
                    pass
        # DEFAULT_MAX_RETRIES=2：首次 + 2 次重试。
        assert attempts == 3
        assert sleep.await_count == 2

    @pytest.mark.asyncio
    async def test_continue_no_retry_after_event_delivered(self) -> None:
        """已交付事件后即使出现连接类错误也不重试（避免重复续跑同一轮）。"""
        from agno.run.agent import RunEvent

        attempts = 0

        async def _fake_acontinue_run(**kwargs: Any) -> Any:
            nonlocal attempts
            attempts += 1
            yield _ev(RunEvent.run_content.value, "r1", content="增量")
            raise httpx.ConnectError("connection reset after delivery")

        runnable = MagicMock()
        runnable.acontinue_run = _fake_acontinue_run

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ConnectError):
                async for _ in stream_remote_continue(
                    step_id="s1",
                    is_workflow_cancelled=AsyncMock(return_value=False),
                    agent_info=_agent_info(),
                    paused_signal=self._pause_signal(runnable),
                    updated_tool=MagicMock(),
                    continue_session_id="sess",
                    user_id="u",
                ):
                    pass
        assert attempts == 1
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_continue_no_reconnect_on_disconnect(self) -> None:
        """continue 期间连接断开 → 不尝试 /resume 重连，异常原样上抛。

        远端 continue 复用同一 run_id，事件 buffer 的单调索引从 pause 前继续
        累计，本地按接收顺序计数无法对齐，/resume 会重放 pause 前的旧事件，
        故 continue 路径必须禁用重连。
        """
        from agno.run.agent import RunEvent

        async def _fake_acontinue_run(**kwargs: Any) -> Any:
            yield _ev(RunEvent.run_content.value, "r1", content="增量")
            raise httpx.ReadError("connection lost mid-stream")

        runnable = MagicMock()
        runnable.acontinue_run = _fake_acontinue_run

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            with pytest.raises(httpx.ReadError):
                async for _ in stream_remote_continue(
                    step_id="s1",
                    is_workflow_cancelled=AsyncMock(return_value=False),
                    agent_info=_agent_info(),
                    paused_signal=self._pause_signal(runnable),
                    updated_tool=MagicMock(),
                    continue_session_id="sess",
                    user_id="u",
                ):
                    pass
        sleep.assert_not_awaited()
