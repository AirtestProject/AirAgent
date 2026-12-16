# coding=utf-8
"""诊断生命周期与运行模式接线测试。

覆盖 lifespan 状态透传、安装/启动/停止幂等、内层异常与取消原样传播、排空
期间继续监测、初始化超时与迟到资源不复活、停止总预算、初始化失败降级、
禁用/只读模式零诊断资源，以及原生兜底始终零调用。
"""

from __future__ import annotations

import asyncio
import faulthandler
import inspect
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from event_loop_watchdog_testkit import (
    cleanup_case_root,
    make_case_root,
    make_config,
    read_events_in,
    thread_names,
    wait_until,
)
from fastapi import FastAPI

import diagnostics.event_loop_watchdog as watchdog_module
from diagnostics.event_loop_diagnostics import (
    DiagnosticsChannels,
    build_process_identity,
)
from diagnostics.event_loop_stall_detector import HeartbeatChannel, StallDetector
from diagnostics.event_loop_watchdog import (
    EventLoopWatchdogConfig,
    install_event_loop_watchdog,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
WATCHDOG_THREAD_NAMES = {"event-loop-watchdog", "event-loop-watchdog-summary"}


def _identity(instance: str):
    return build_process_identity(
        "test", environ={}, instance_id=instance
    )


def _diagnostic_threads() -> list[threading.Thread]:
    return [thread for thread in threading.enumerate() if thread.name in WATCHDOG_THREAD_NAMES]


def _clear_process_slot() -> None:
    """测试隔离：清空进程级名额（只在本用例的诊断线程已退出后调用）。"""
    watchdog_module._PROCESS_SLOT = None


@pytest.fixture(autouse=True)
def _isolate_process_slot():
    """每个用例前后清空进程级名额，避免用例间互相降级。"""
    watchdog_module._PROCESS_SLOT = None
    yield
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and _diagnostic_threads():
        time.sleep(0.02)
    watchdog_module._PROCESS_SLOT = None


def _make_app(base_lifespan) -> FastAPI:
    return FastAPI(lifespan=base_lifespan)


@asynccontextmanager
async def _recording_lifespan(app, *, events: list[str], state: dict):
    events.append("inner_start")
    try:
        yield state
    finally:
        events.append("inner_stop")


# ── 状态透传与生命周期顺序 ──


@pytest.mark.asyncio
async def test_state_is_passed_through_and_diagnostics_start_first_stop_last():
    """透传内层 lifespan state，诊断先于内层就绪、后于内层清理停止。"""
    root = make_case_root("passthrough")
    events: list[str] = []
    state = {"framework": "ready"}

    async def base(app):
        async with _recording_lifespan(app, events=events, state=state) as value:
            yield value

    app = _make_app(base)
    installed = install_event_loop_watchdog(
        app,
        make_config(startup_wait_seconds=1.0, stop_wait_seconds=1.0),
        run_mode="test",
        identity=_identity("pass01"),
        project_root=root,
    )
    try:
        assert installed is True
        async with app.router.lifespan_context(app) as entered:
            assert entered is state
            runtime = app.state.event_loop_watchdog_runtime
            assert runtime.ready is True
            assert runtime.startup_detail is None
            names = thread_names()
            assert "event-loop-watchdog" in names
            assert "event-loop-watchdog-summary" in names
            assert events == ["inner_start"]

        assert events == ["inner_start", "inner_stop"]
        assert wait_until(lambda: not _diagnostic_threads(), timeout=3.0), "诊断线程应在停止预算内退出"
        recorded = read_events_in(root / "diagnostics")
        assert recorded, "应写下启用/停止状态"
        assert recorded[0]["event"] == "event_loop_watchdog_status"
        assert recorded[0]["reason"] == "installed"
        assert recorded[-1]["reason"] == "stopped"
    finally:
        cleanup_case_root(root)


@pytest.mark.asyncio
async def test_install_and_lifecycle_are_idempotent():
    """重复安装/启动/停止是幂等的，不重复创建线程。"""
    root = make_case_root("idempotent")
    events: list[str] = []

    async def base(app):
        async with _recording_lifespan(app, events=events, state={}) as value:
            yield value

    app = _make_app(base)
    config = make_config()
    first = install_event_loop_watchdog(
        app, config, run_mode="test", identity=_identity("idem01"), project_root=root
    )
    wrapped = app.router.lifespan_context
    second = install_event_loop_watchdog(
        app, config, run_mode="test", identity=_identity("idem02"), project_root=root
    )
    assert first is True
    assert second is False
    assert app.router.lifespan_context is wrapped

    try:
        async with app.router.lifespan_context(app):
            runtime = app.state.event_loop_watchdog_runtime
            assert await runtime.start() is True
            assert len([n for n in thread_names() if n == "event-loop-watchdog"]) == 1
        await runtime.stop()
        await runtime.stop()
        assert events == ["inner_start", "inner_stop"]
    finally:
        cleanup_case_root(root)


# ── 异常与取消传播 ──


@pytest.mark.asyncio
async def test_inner_exception_propagates_and_diagnostics_stop():
    """内层 lifespan 抛异常时原样传播，诊断按同一停止规则收尾。"""
    root = make_case_root("inner-error")

    async def base(app):
        raise RuntimeError("inner boom")
        yield  # pragma: no cover - 仅用于构造成异步生成器

    app = _make_app(base)
    install_event_loop_watchdog(
        app,
        make_config(),
        run_mode="test",
        identity=_identity("err01"),
        project_root=root,
    )
    try:
        with pytest.raises(RuntimeError, match="inner boom"):
            async with app.router.lifespan_context(app):
                pass
        assert wait_until(lambda: not _diagnostic_threads(), timeout=3.0)
    finally:
        cleanup_case_root(root)


@pytest.mark.asyncio
async def test_cancellation_propagates_unchanged():
    """ASGI 取消不被诊断降级吞掉。"""
    root = make_case_root("cancel")
    inside = asyncio.Event()

    async def base(app):
        inside.set()
        await asyncio.sleep(30)
        yield {}

    app = _make_app(base)
    install_event_loop_watchdog(
        app,
        make_config(),
        run_mode="test",
        identity=_identity("cancel01"),
        project_root=root,
    )
    try:

        async def _run():
            async with app.router.lifespan_context(app):
                pass

        task = asyncio.create_task(_run())
        await asyncio.wait_for(inside.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert wait_until(lambda: not _diagnostic_threads(), timeout=3.0)
    finally:
        cleanup_case_root(root)


@pytest.mark.asyncio
async def test_drain_period_still_monitored_and_stop_does_not_fake_stall():
    """排空期间继续记录真实停顿；正常停止心跳不被误报为停顿。"""
    root = make_case_root("drain")
    shut_down = asyncio.Event()

    async def base(app):
        try:
            yield {}
        finally:
            # 内层排空阶段：同步阻塞事件循环，高于停顿阈值
            deadline = time.monotonic() + 0.45
            while time.monotonic() < deadline:
                time.sleep(0.005)
            # 让心跳与看门狗恢复调度，确保恢复事件在停止前写出
            await asyncio.sleep(0.25)
            shut_down.set()

    app = _make_app(base)
    config = make_config(
        heartbeat_seconds=0.05,
        check_seconds=0.05,
        stall_seconds=0.2,
        sample_offsets_seconds=(0.2, 0.4, 0.6),
        startup_wait_seconds=1.0,
        stop_wait_seconds=1.0,
    )
    install_event_loop_watchdog(
        app,
        config,
        run_mode="test",
        identity=_identity("drain01"),
        project_root=root,
    )
    try:
        async with app.router.lifespan_context(app):
            await asyncio.sleep(0.15)
        assert shut_down.is_set()
        await asyncio.sleep(0.2)
        events = read_events_in(root / "diagnostics")
        detected = [e for e in events if e["event"] == "event_loop_stall_detected"]
        recovered = [e for e in events if e["event"] == "event_loop_stall_recovered"]
        assert detected, "排空期间的停顿应被记录"
        assert recovered and recovered[0]["stall_id"] == detected[0]["stall_id"]
        assert recovered[0]["detection_mode"] == "observed"
        assert recovered[0]["sample_count"] >= 1
        # 正常停止不应制造额外的停顿发现
        assert len(detected) == 1
        stopped = [e for e in events if e.get("reason") == "stopped"]
        assert stopped, "应记录停止状态"
    finally:
        cleanup_case_root(root)


# ── 初始化超时、迟到资源与停止预算 ──


@pytest.mark.asyncio
async def test_startup_timeout_revokes_permit_and_business_continues(monkeypatch):
    """初始化 I/O 永久挂起时按截止时间撤销许可，业务继续运行。"""
    from diagnostics.event_loop_diagnostics import LocalEvidenceFile

    root = make_case_root("timeout")
    gate = threading.Event()
    real_open = DiagnosticsChannels.open
    close_calls = {"count": 0}
    real_close = LocalEvidenceFile.close

    def _blocked_open(**kwargs):
        gate.wait(15.0)
        return real_open(**kwargs)

    def _spy_close(self):
        close_calls["count"] += 1
        return real_close(self)

    monkeypatch.setattr(DiagnosticsChannels, "open", classmethod(lambda cls, **kw: _blocked_open(**kw)))
    # 迟到路径由 open() 内部关闭已取得的证据句柄（不会再构造 Channels 对象）
    monkeypatch.setattr(LocalEvidenceFile, "close", _spy_close)

    config = make_config(
        heartbeat_seconds=0.05,
        check_seconds=0.05,
        stall_seconds=0.2,
        sample_offsets_seconds=(0.2, 0.5),
        startup_wait_seconds=0.2,
        stop_wait_seconds=0.2,
    )
    runtime = watchdog_module._WatchdogRuntime(
        config=config,
        identity=_identity("late01"),
        project_root=root,
    )
    ticks = {"count": 0}

    async def _business():
        while True:
            ticks["count"] += 1
            await asyncio.sleep(0.02)

    task = asyncio.create_task(_business())
    started = time.monotonic()
    try:
        ready = await runtime.start()
        elapsed = time.monotonic() - started
        assert ready is False
        assert elapsed < 2.0, "启动等待不得超过配置截止时间"
        assert ticks["count"] > 0, "等待期间事件循环仍应可调度"
        assert runtime.startup_detail == "startup_timeout"
        assert runtime.ready is False

        # 失效线程仍存活时，新实例直接降级且不创建替代线程
        second = watchdog_module._WatchdogRuntime(
            config=config,
            identity=_identity("late02"),
            project_root=root,
        )
        assert await second.start() is False
        assert second.startup_detail == "process_slot_busy"
        assert await runtime.start() is False
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    gate.set()
    assert wait_until(lambda: not _diagnostic_threads(), timeout=5.0), "迟到线程应自行退出"
    assert close_calls["count"] >= 1
    assert runtime.detector is None, "迟到实例不得重新进入监测"
    evidence = list((root / "diagnostics").glob("event-loop-*.jsonl"))
    assert all(path.stat().st_size == 0 for path in evidence), "迟到实例不得写入记录"

    # 线程退出后名额可被新实例重新申请
    await runtime.stop()
    third = watchdog_module._WatchdogRuntime(
        config=config,
        identity=_identity("late03"),
        project_root=root,
    )
    try:
        assert await third.start() is True
    finally:
        await third.stop()

    cleanup_case_root(root)


@pytest.mark.asyncio
async def test_stop_returns_within_shared_budget_when_thread_hangs(monkeypatch):
    """线程在诊断调用中挂起时，停止不超过共享等待预算且不同步 join。"""
    root = make_case_root("stop-budget")
    gate = threading.Event()
    real_tick = StallDetector.tick

    def _blocked_tick(self, now=None):
        gate.wait(15.0)
        return real_tick(self, now)

    config = make_config(
        heartbeat_seconds=0.05,
        check_seconds=0.05,
        stall_seconds=0.2,
        sample_offsets_seconds=(0.2, 0.5),
        startup_wait_seconds=1.0,
        stop_wait_seconds=0.2,
    )
    runtime = watchdog_module._WatchdogRuntime(
        config=config,
        identity=_identity("hang01"),
        project_root=root,
    )
    try:
        assert await runtime.start() is True
        monkeypatch.setattr(StallDetector, "tick", _blocked_tick)
        await asyncio.sleep(0.15)  # 让看门狗进入被挂起的 tick
        started = time.monotonic()
        await runtime.stop()
        elapsed = time.monotonic() - started
        assert elapsed < 1.5, f"停止超过预算: {elapsed:.3f}s"
        assert runtime.thread is not None and runtime.thread.is_alive()
    finally:
        gate.set()
        assert wait_until(lambda: not _diagnostic_threads(), timeout=5.0)
        monkeypatch.setattr(StallDetector, "tick", real_tick)
        cleanup_case_root(root)


@pytest.mark.asyncio
async def test_startup_failure_degrades_without_blocking_business():
    """证据目录不可用时初始化失败降级，不阻止业务生命周期。"""
    root = make_case_root("startup-failure")
    (root / "diagnostics").write_text("not a directory", encoding="utf-8")
    events: list[str] = []

    async def base(app):
        async with _recording_lifespan(app, events=events, state={}) as value:
            yield value

    app = _make_app(base)
    install_event_loop_watchdog(
        app,
        make_config(),
        run_mode="test",
        identity=_identity("fail01"),
        project_root=root,
    )
    try:
        async with app.router.lifespan_context(app) as state:
            assert state == {}
            runtime = app.state.event_loop_watchdog_runtime
            assert runtime.ready is False
            assert "evidence_unavailable" in (runtime.startup_detail or "")
        assert events == ["inner_start", "inner_stop"]
        assert wait_until(lambda: not _diagnostic_threads(), timeout=3.0)
    finally:
        cleanup_case_root(root)


# ── 原生兜底零调用 ──


@pytest.mark.asyncio
async def test_native_fault_handler_apis_are_never_called(monkeypatch):
    """请求原生兜底、非法配置、正常运行与停止过程中原生 timer API 零调用。

    注意：这里用**转发式**计数替身而不是抛错替身。``faulthandler`` 是进程级
    标准库接口，pytest 自身的异常处理钩子也会调用它；抛错替身会污染 pytest
    并在用例失败时掩盖原始断言，转发式替身只记录调用且不改变原语义。
    """
    calls: list[tuple[str, str]] = []

    for name in (
        "dump_traceback_later",
        "cancel_dump_traceback_later",
        "enable",
        "disable",
        "is_enabled",
    ):
        real = getattr(faulthandler, name)

        def _spy(*args, _name=name, _real=real, **kwargs):
            calls.append((_name, threading.current_thread().name))
            return _real(*args, **kwargs)

        monkeypatch.setattr(faulthandler, name, _spy)

    root = make_case_root("native")
    try:
        for index, config in enumerate(
            (
                make_config(fault_handler_requested=True),
                EventLoopWatchdogConfig(config_error="invalid config"),
            )
        ):
            events: list[str] = []

            async def base(app, events=events):
                async with _recording_lifespan(app, events=events, state={}) as value:
                    yield value

            app = _make_app(base)
            install_event_loop_watchdog(
                app,
                config,
                run_mode="test",
                identity=_identity(f"native{index}"),
                project_root=root / f"case{index}",
            )
            (root / f"case{index}" / "src").mkdir(parents=True, exist_ok=True)
            async with app.router.lifespan_context(app):
                await asyncio.sleep(0.1)
            assert events == ["inner_start", "inner_stop"]

        assert calls == [], "本组件不得调用任何原生 timer API"
        case0_dir = root / "case0" / "diagnostics"
        assert wait_until(
            lambda: any(
                event.get("reason") == "native_fallback_deferred"
                for event in read_events_in(case0_dir)
            ),
            timeout=3.0,
        ), "原生兜底提示未写出"

        deferred = [
            event
            for event in read_events_in(case0_dir)
            if event.get("reason") == "native_fallback_deferred"
        ]
        assert len(deferred) == 1
        assert deferred[0]["native_fault_handler_enabled"] is False

        case1_dir = root / "case1" / "diagnostics"
        assert wait_until(
            lambda: any(
                event.get("reason") == "config_invalid"
                for event in read_events_in(case1_dir)
            ),
            timeout=3.0,
        ), "非法配置状态未写出"
        config_invalid = [
            event
            for event in read_events_in(case1_dir)
            if event.get("reason") == "config_invalid"
        ]
        assert len(config_invalid) == 1
        assert "invalid config" in config_invalid[0]["detail"]
    finally:
        cleanup_case_root(root)


def test_diagnostics_modules_never_reference_native_timer_apis():
    """静态断言：诊断模块不导入也不调用任何原生 timer API。"""
    package = Path(__file__).resolve().parents[1] / "src" / "diagnostics"
    forbidden = (
        "import faulthandler",
        "faulthandler.",
        "dump_traceback_later",
        "cancel_dump_traceback_later",
        "faulthandler_enabled",
    )
    for path in sorted(package.glob("event_loop_*.py")):
        source = path.read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in source, f"{path.name} 不应出现 {token!r}"


# ── 运行模式接线 ──


def test_full_app_installs_diagnostics_after_business_lifespan():
    """full 装配在既有业务生命周期之后安装诊断，且只安装一次。"""
    import full_app

    source = inspect.getsource(full_app.build_full_app)
    assert "install_agent_sync_lifespan(app, _agent_sync_lifespan)" in source
    assert source.index("install_agent_sync_lifespan(") < source.index(
        "install_event_loop_watchdog("
    )
    assert "install_event_loop_watchdog" in inspect.getsource(full_app)


def test_local_dev_reuses_full_assembly_without_extra_installation():
    """local-dev 复用 full 装配，不重复安装诊断（装配未落地时跳过）。"""
    local_dev_app = pytest.importorskip("local_dev_app")

    source = inspect.getsource(local_dev_app)
    assert "build_full_app" in source
    assert "event_loop_watchdog" not in source


def test_entry_and_readonly_modules_have_no_diagnostics_wiring():
    """统一入口与只读模式不新增诊断接线。"""
    for relative in ("src/agentos_main.py", "src/session_readonly_app.py"):
        source = (REPO_ROOT / relative).read_text(encoding="utf-8")
        assert "event_loop_watchdog" not in source
        assert "install_event_loop_watchdog" not in source


@pytest.mark.asyncio
async def test_readonly_mode_creates_no_diagnostics_resources(monkeypatch):
    """session-read-only 启动后仍不创建诊断线程/任务/运行时。"""
    from configuration import Configuration, DbConfiguration, default_config
    from session_readonly_app import build_session_readonly_app

    monkeypatch.setenv("EVENT_LOOP_WATCHDOG_ENABLED", "true")
    monkeypatch.setenv("EVENT_LOOP_WATCHDOG_FAULT_HANDLER_ENABLED", "true")
    config = Configuration(
        models=default_config.models,
        db=DbConfiguration(db_url=":memory:"),
    )
    _, app = build_session_readonly_app(config)

    # 应用构建完成后不应有诊断安装标识或运行时对象
    assert getattr(app.state, "event_loop_watchdog_installed", False) is False
    assert getattr(app.state, "event_loop_watchdog_runtime", None) is None

    # 真正进入只读应用 lifespan：全程不得出现诊断线程或运行时
    async with app.router.lifespan_context(app):
        assert getattr(app.state, "event_loop_watchdog_installed", False) is False
        assert getattr(app.state, "event_loop_watchdog_runtime", None) is None
        assert _diagnostic_threads() == []
    assert _diagnostic_threads() == []


# ── 配置非法时的安全回退 ──


@pytest.mark.asyncio
async def test_invalid_config_falls_back_and_keeps_detection_running():
    """非法配置回退安全默认值，不影响业务启动，基础检测继续运行。"""
    root = make_case_root("invalid-config")
    events: list[str] = []

    async def base(app):
        async with _recording_lifespan(app, events=events, state={}) as value:
            yield value

    app = _make_app(base)
    install_event_loop_watchdog(
        app,
        EventLoopWatchdogConfig(config_error="stall_seconds 非法"),
        run_mode="test",
        identity=_identity("badcfg"),
        project_root=root,
    )
    try:
        async with app.router.lifespan_context(app):
            runtime = app.state.event_loop_watchdog_runtime
            assert runtime.ready is True
            assert runtime.detector is not None
        statuses = read_events_in(root / "diagnostics")
        reasons = [event.get("reason") for event in statuses]
        assert "config_invalid" in reasons
        assert events == ["inner_start", "inner_stop"]
    finally:
        cleanup_case_root(root)


@pytest.mark.asyncio
async def test_direct_invalid_config_falls_back_at_install_entry():
    """直接构造的非法配置（如 check_seconds=0）在 install 入口回退，不忙等。"""
    root = make_case_root("invalid-direct")
    events: list[str] = []

    async def base(app):
        async with _recording_lifespan(app, events=events, state={}) as value:
            yield value

    app = _make_app(base)
    install_event_loop_watchdog(
        app,
        EventLoopWatchdogConfig(check_seconds=0.0),
        run_mode="test",
        identity=_identity("badcfg2"),
        project_root=root,
    )
    try:
        started = time.monotonic()
        async with app.router.lifespan_context(app):
            runtime = app.state.event_loop_watchdog_runtime
            assert runtime.ready is True
            assert runtime.config.check_seconds == 0.5
            assert runtime.config.config_error is not None
        assert time.monotonic() - started < 5.0
        assert events == ["inner_start", "inner_stop"]
    finally:
        cleanup_case_root(root)


@pytest.mark.asyncio
async def test_stop_heartbeat_propagates_external_cancellation():
    """停止收尾期间到达的外部取消必须原样传播，不能被心跳收尾吞掉。"""
    runtime = watchdog_module._WatchdogRuntime(
        config=make_config(), identity=_identity("cancel02")
    )

    async def _stubborn() -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(0.3)  # 延迟收尾，制造“收尾期间外部取消”的窗口
            raise

    runtime._heartbeat_task = asyncio.create_task(_stubborn())
    await asyncio.sleep(0.05)
    stopper = asyncio.create_task(runtime._stop_heartbeat())
    await asyncio.sleep(0.1)
    stopper.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stopper


@pytest.mark.asyncio
async def test_ready_is_false_after_stop_and_restart_is_rejected():
    """停止后 ready 为 False，且不能再次启动监测。"""
    root = make_case_root("ready-after-stop")
    runtime = watchdog_module._WatchdogRuntime(
        config=make_config(),
        identity=_identity("ready01"),
        project_root=root,
    )
    try:
        assert await runtime.start() is True
        assert runtime.ready is True
        await runtime.stop()
        assert runtime.ready is False
        assert await runtime.start() is False
    finally:
        await runtime.stop()
        cleanup_case_root(root)


def test_process_slot_retained_while_summary_thread_alive():
    """摘要线程仍存活时继续占用进程级名额，避免同进程建第二个摘要线程。"""

    class _FakeChannels:
        summary_alive = True

    first = watchdog_module._WatchdogRuntime(
        config=make_config(), identity=_identity("slot01")
    )
    second = watchdog_module._WatchdogRuntime(
        config=make_config(), identity=_identity("slot02")
    )
    first._channels = _FakeChannels()
    assert watchdog_module._claim_process_slot(first) is True
    assert watchdog_module._claim_process_slot(second) is False

    first._channels.summary_alive = False
    assert watchdog_module._claim_process_slot(second) is True
    assert watchdog_module._PROCESS_SLOT is second
    watchdog_module._PROCESS_SLOT = None


@pytest.mark.asyncio
async def test_heartbeat_failure_reports_degraded_status(monkeypatch):
    """心跳任务自身失败时撤销许可、停止监测并写出降级状态。"""
    root = make_case_root("heartbeat-failure")
    real_publish = HeartbeatChannel.publish
    calls = {"count": 0}

    def _flaky_publish(self, snapshot, previous, *, stall_threshold_seconds):
        calls["count"] += 1
        if calls["count"] == 4:
            raise RuntimeError("publish boom")
        return real_publish(
            self,
            snapshot,
            previous,
            stall_threshold_seconds=stall_threshold_seconds,
        )

    monkeypatch.setattr(HeartbeatChannel, "publish", _flaky_publish)
    events: list[str] = []

    async def base(app):
        async with _recording_lifespan(app, events=events, state={}) as value:
            yield value

    app = _make_app(base)
    install_event_loop_watchdog(
        app,
        make_config(
            heartbeat_seconds=0.05,
            check_seconds=0.05,
            stall_seconds=0.2,
            sample_offsets_seconds=(0.2, 0.5),
        ),
        run_mode="test",
        identity=_identity("heart01"),
        project_root=root,
    )
    try:
        async with app.router.lifespan_context(app):
            runtime = app.state.event_loop_watchdog_runtime
            assert runtime.ready is True
            await asyncio.sleep(0.4)  # 让心跳触发失败
            assert runtime.ready is False
        assert wait_until(lambda: not _diagnostic_threads(), timeout=5.0)
        statuses = read_events_in(root / "diagnostics")
        reasons = [event.get("reason") for event in statuses]
        assert "heartbeat_failed" in reasons
    finally:
        monkeypatch.setattr(HeartbeatChannel, "publish", real_publish)
        cleanup_case_root(root)
