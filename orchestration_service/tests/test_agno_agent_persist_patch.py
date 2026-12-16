# coding=utf-8
"""agent run 落库补丁：同步 DB 去工作线程、中间检查点跳过 session 行。

两个行为都只改"在哪条线程写/写不写 session 行"，不改 run 行内容与 Agno 语义；
本用例用最小假对象直接驱动 ``agno.agent._session`` 的两个异步入口。
"""

from __future__ import annotations

import asyncio
import threading
import time
from types import SimpleNamespace
from typing import Any

import pytest

import agno_agent_persist_patch as patch_module
from agno_agent_persist_patch import (
    AGENT_CHECKPOINT_SKIP_SESSION_ROW_ENV,
    AGENT_RUN_PERSIST_OFFLOAD_ENV,
    in_intermediate_checkpoint,
    install,
    intermediate_checkpoint_persist,
)


class _SyncDb:
    """记录写入线程的同步 DB 替身。"""

    def __init__(self) -> None:
        self.session_writes: list[int] = []
        self.run_writes: list[int] = []

    def upsert_session(self, session: Any) -> Any:
        self.session_writes.append(threading.get_ident())
        return session

    def upsert_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.run_writes.append(threading.get_ident())


class _AsyncDb:
    """异步 DB 替身：异步入口应原样 await，不得走线程。"""

    def __init__(self) -> None:
        self.session_writes: list[int] = []
        self.run_writes: list[int] = []

    async def upsert_session(self, session: Any) -> Any:
        self.session_writes.append(threading.get_ident())
        return session

    async def upsert_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.run_writes.append(threading.get_ident())


def _agent(db: Any) -> Any:
    """构造够用的 agent 替身（``_storage`` 只读 db/team_id/workflow_id）。"""
    return SimpleNamespace(db=db, team_id=None, workflow_id=None)


def _session() -> Any:
    """构造够用的 session 替身（session 行写入需要 session_data）。"""
    return SimpleNamespace(session_id="s1:loop", session_data={"session_state": {}})


def _run() -> Any:
    """构造够用的 run 替身（``persist_worker_owned_run`` 只读 run_id）。"""
    return SimpleNamespace(run_id="run-1")


@pytest.fixture(autouse=True)
def _installed(monkeypatch: pytest.MonkeyPatch) -> None:
    """默认开启两个开关并确保补丁已安装。"""
    monkeypatch.setenv(AGENT_RUN_PERSIST_OFFLOAD_ENV, "1")
    monkeypatch.setenv(AGENT_CHECKPOINT_SKIP_SESSION_ROW_ENV, "1")
    install()


@pytest.fixture()
def agent_session_module() -> Any:
    """被补丁替换后的 ``agno.agent._session`` 模块。"""
    from agno.agent import _session

    return _session


def test_install_is_idempotent(agent_session_module: Any) -> None:
    """重复安装不改变已替换的入口。"""
    first = agent_session_module.asave_session
    install()
    assert agent_session_module.asave_session is first


def test_sync_db_session_write_runs_off_event_loop(agent_session_module: Any) -> None:
    """同步 DB：session 行写入在工作线程执行，且返回时已写完。"""
    db = _SyncDb()
    main_thread = threading.get_ident()

    asyncio.run(agent_session_module.asave_session(_agent(db), _session()))

    assert len(db.session_writes) == 1
    assert db.session_writes[0] != main_thread


def test_sync_db_run_write_runs_off_event_loop(agent_session_module: Any) -> None:
    """同步 DB：run 行写入同样在工作线程执行。"""
    db = _SyncDb()
    main_thread = threading.get_ident()

    asyncio.run(
        agent_session_module.asave_run(_agent(db), run=_run(), session_id="s1:loop", run_index=0)
    )

    assert len(db.run_writes) == 1
    assert db.run_writes[0] != main_thread


def test_async_db_keeps_framework_path(agent_session_module: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """异步 DB：透传框架异步入口，仍在事件循环线程 await，不套线程。"""
    from agno.agent import _init

    monkeypatch.setattr(_init, "has_async_db", lambda agent: True)
    db = _AsyncDb()
    main_thread = threading.get_ident()

    asyncio.run(agent_session_module.asave_session(_agent(db), _session()))
    asyncio.run(
        agent_session_module.asave_run(_agent(db), run=_run(), session_id="s1:loop", run_index=0)
    )

    assert db.session_writes == [main_thread]
    assert db.run_writes == [main_thread]


def test_intermediate_checkpoint_skips_session_row_but_keeps_run_row(
    agent_session_module: Any,
) -> None:
    """中间检查点：session 行不写，run 行照常写（恢复 transcript 需要）。"""
    db = _SyncDb()
    agent = _agent(db)

    async def _checkpoint() -> None:
        with intermediate_checkpoint_persist():
            assert in_intermediate_checkpoint() is True
            await agent_session_module.asave_session(agent, _session())
            await agent_session_module.asave_run(
                agent, run=_run(), session_id="s1:loop", run_index=0
            )

    asyncio.run(_checkpoint())

    assert db.session_writes == []
    assert len(db.run_writes) == 1


def test_session_row_written_outside_intermediate_checkpoint(agent_session_module: Any) -> None:
    """非中间检查点（暂停/终态）必须写 session 行。"""
    db = _SyncDb()

    asyncio.run(agent_session_module.asave_session(_agent(db), _session()))

    assert len(db.session_writes) == 1


def test_intermediate_flag_is_restored(agent_session_module: Any) -> None:
    """上下文退出（含异常）后标记必须复位。"""
    with intermediate_checkpoint_persist():
        assert in_intermediate_checkpoint() is True
    assert in_intermediate_checkpoint() is False

    with pytest.raises(RuntimeError):
        with intermediate_checkpoint_persist():
            raise RuntimeError("boom")
    assert in_intermediate_checkpoint() is False


def test_intermediate_flag_does_not_affect_other_tasks(agent_session_module: Any) -> None:
    """标记只作用于当前任务：窗口外创建的任务（如其它会话的落库）不受影响。

    ``ContextVar`` 在 task 创建时复制上下文，因此窗口外启动的任务即使被窗口内唤醒，
    看到的仍是自己的 ``False``；这一点保证了多个会话并发时不会互相污染。
    """
    seen: list[bool] = []

    async def _other_task(started: asyncio.Event) -> None:
        await started.wait()
        seen.append(in_intermediate_checkpoint())

    async def _main() -> None:
        started = asyncio.Event()
        task = asyncio.create_task(_other_task(started))
        with intermediate_checkpoint_persist():
            started.set()
            await task

    asyncio.run(_main())
    assert seen == [False]


def test_kill_switches_restore_previous_behaviour(
    agent_session_module: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """两个开关置 0 时回到改动前行为。"""
    main_thread = threading.get_ident()

    # 关闭去阻塞：同步 DB 写回到事件循环线程
    monkeypatch.setenv(AGENT_RUN_PERSIST_OFFLOAD_ENV, "0")
    db = _SyncDb()
    asyncio.run(agent_session_module.asave_session(_agent(db), _session()))
    assert db.session_writes == [main_thread]

    # 关闭跳过：中间检查点仍写 session 行
    monkeypatch.setenv(AGENT_RUN_PERSIST_OFFLOAD_ENV, "1")
    monkeypatch.setenv(AGENT_CHECKPOINT_SKIP_SESSION_ROW_ENV, "0")
    from settings import reset_settings

    reset_settings()
    db2 = _SyncDb()

    async def _checkpoint() -> None:
        with intermediate_checkpoint_persist():
            await agent_session_module.asave_session(_agent(db2), _session())

    asyncio.run(_checkpoint())
    assert len(db2.session_writes) == 1


def test_offloaded_write_errors_are_swallowed(agent_session_module: Any) -> None:
    """落库异常与 agno 一致：只告警，不把异常抛进 agent 执行流。"""

    class _BrokenDb:
        def upsert_session(self, session: Any) -> Any:
            raise RuntimeError("db down")

    asyncio.run(agent_session_module.asave_session(_agent(_BrokenDb()), _session()))


def test_slow_write_no_longer_blocks_event_loop(
    agent_session_module: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """慢写库不再冻结事件循环：写库期间心跳协程仍能按周期推进。

    这是 #1 的原始动机（探针/SSE 与写库抢同一条循环线程）：改动前 200ms 的写库会
    让心跳只推进 0~1 次，改动后心跳持续运行。
    """

    class _SlowDb:
        def upsert_session(self, session: Any) -> Any:
            time.sleep(0.2)
            return session

    async def _ticks_during_write() -> int:
        ticks = 0

        async def _heartbeat() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.005)
                ticks += 1

        beat = asyncio.create_task(_heartbeat())
        try:
            await agent_session_module.asave_session(_agent(_SlowDb()), _session())
        finally:
            beat.cancel()
        return ticks

    offloaded = asyncio.run(_ticks_during_write())

    monkeypatch.setenv(AGENT_RUN_PERSIST_OFFLOAD_ENV, "0")
    from settings import reset_settings

    reset_settings()
    blocking = asyncio.run(_ticks_during_write())

    # 2. 0.2s 睡眠期间循环至少被调度若干次（Windows 定时器精度 ~15ms，故取 5 下限）
    assert offloaded >= 5
    # 阻塞版本写库期间循环无法推进，只可能拿到 0~1 次
    assert blocking <= 1


def test_module_exports_env_names() -> None:
    """开关名必须稳定（发布说明里对外承诺过）。"""
    assert patch_module.AGENT_RUN_PERSIST_OFFLOAD_ENV == "AGENT_RUN_PERSIST_OFFLOAD"
    assert (
        patch_module.AGENT_CHECKPOINT_SKIP_SESSION_ROW_ENV
        == "AGENT_CHECKPOINT_SKIP_SESSION_ROW"
    )
