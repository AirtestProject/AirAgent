# coding=utf-8
"""会话 post-run 的 run 行预置与终态收口用例（openspec change ``precreate-post-run-run-row``）。

覆盖两层：

- ``utils.run_row`` 的单元行为（原 ``post_run.run_row``，已迁到 ``utils`` 供 mailbox 空闲唤醒
  共用，``post_run`` 包仍再导出）：预置行字段、失败不抛、收口的"仅当仍为 running 才改写"
  与"已终态不改写也不保存"；
- 挂载点集成行为（复用 ``post_run_testkit`` 的真实 hook 与真实宿主接线）：启动嵌套 run
  时该行已存在且为 RUNNING、四种结局（正常 / 异常 / 取消 / 未收到终态）的收口状态、
  "落库全挂也不阻断 post-run"。
"""

import os
from functools import partial

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from typing import Any

import pytest
from agno.exceptions import RunCancelledException
from agno.run.agent import RunContentEvent
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowCompletedEvent
from types import SimpleNamespace

from post_run import POST_RUN_MARKER_KEY, finalize_run_row, precreate_run_row
from post_run_testkit import (
    OUTER_RUN_ID,
    POST_WORKER,
    SESSION_ID,
    Harness,
    asyncio_run,
    worker,
)
from workflow.orchestration_workflow import OrchestrationWorkflow
from workflow.run_persistence import afinalize_workflow_run
from run_row_testkit import finalize_for_session

# ── 单元：run_row 模块 ──


class _Session:
    """最小会话替身：够 ``upsert_run`` / ``runs`` 读写。"""

    def __init__(self, runs: list[Any] | None = None) -> None:
        self.runs = list(runs or [])
        self.saves = 0

    def upsert_run(self, run: Any) -> None:
        for index, existing in enumerate(self.runs):
            if getattr(existing, "run_id", None) == run.run_id:
                self.runs[index] = run
                return
        self.runs.append(run)


def _accessors(session: _Session):
    async def _aget_session(*, session_id: str, **kwargs: Any) -> _Session:
        return session

    async def _asave_run(run: Any, *, session_id: str, user_id: Any = None) -> None:
        # agno 3.x 的 run 落库入口（runs 表按 run_id 幂等 upsert）；替身按同一语义
        # 写回会话 runs 并计数，便于断言"写了几次"。
        session.upsert_run(run)
        session.saves += 1

    return _aget_session, _asave_run


def test_precreate_run_row_writes_running_row_with_identity():
    session = _Session()
    aget_session, asave_run = _accessors(session)

    written = asyncio_run(
        precreate_run_row(
            aget_session=aget_session,
            asave_run=asave_run,
            session_id=SESSION_ID,
            run_id="post-run-1",
            instruction="[历史上下文]\n终稿",
            workflow_id="wf-1",
            workflow_name="编排",
            user_id="proj_u@x.com",
        )
    )

    assert written is True
    assert session.saves == 1
    row = session.runs[0]
    assert row.run_id == "post-run-1"
    assert row.session_id == SESSION_ID
    assert row.user_id == "proj_u@x.com"
    assert row.workflow_id == "wf-1"
    assert row.workflow_name == "编排"
    assert row.status == RunStatus.running
    assert row.input == "[历史上下文]\n终稿"
    assert row.metadata[POST_RUN_MARKER_KEY] is True
    # 计时器已启动：运行期间按框架语义读取 metrics 不会拿到空耗时
    assert row.metrics is not None and row.metrics.timer is not None


def test_precreate_run_row_failure_is_swallowed():
    async def _aget_session(*, session_id: str, **kwargs: Any) -> _Session:
        raise RuntimeError("db down")

    async def _asave_run(run: Any, *, session_id: str, user_id: Any = None) -> None:  # pragma: no cover - 不会被调用
        raise AssertionError("不应保存")

    assert (
        asyncio_run(
            precreate_run_row(
                aget_session=_aget_session,
                asave_run=_asave_run,
                session_id=SESSION_ID,
                run_id="post-run-1",
            )
        )
        is False
    )


def test_precreate_run_row_detects_silently_dropped_write():
    """``asave_run`` 静默失败（agno 吞掉 upsert 异常）时不能报告预置成功。

    agno 3.1.2 的 ``Workflow.asave_run`` 会捕获底层 ``db.upsert_run`` 的异常并只记
    warning。mailbox 依赖本返回值决定是否把邮件标记 ``processed``，因此必须写后
    重读校验，而不是把"调用未抛异常"当成已落库。
    """
    session = _Session()

    async def _aget_session(*, session_id: str, **kwargs: Any) -> _Session:
        return session

    async def _asave_run(run: Any, *, session_id: str, user_id: Any = None) -> None:
        # 模拟框架入口吞异常：不写行，也不向外抛。
        return None

    assert (
        asyncio_run(
            precreate_run_row(
                aget_session=_aget_session,
                asave_run=_asave_run,
                session_id=SESSION_ID,
                run_id="post-run-1",
            )
        )
        is False
    )
    assert session.runs == []


def test_precreate_run_row_without_session_coordinates_is_noop():
    session = _Session()
    aget_session, asave_run = _accessors(session)

    async def _run() -> bool:
        return await precreate_run_row(
            aget_session=aget_session,
            asave_run=asave_run,
            session_id=None,
            run_id="post-run-1",
        )

    assert asyncio_run(_run()) is False
    assert session.saves == 0


def test_finalize_run_row_rewrites_running_row_only():
    session = _Session()
    aget_session, asave_run = _accessors(session)
    asyncio_run(
        precreate_run_row(
            aget_session=aget_session,
            asave_run=asave_run,
            session_id=SESSION_ID,
            run_id="post-run-1",
            instruction="输入",
        )
    )

    written = asyncio_run(
        finalize_run_row(
            aget_session=aget_session,
            afinalize_run=partial(finalize_for_session, session, asave_run),
            session_id=SESSION_ID,
            run_id="post-run-1",
            status=RunStatus.error,
            reason="远程执行失败",
        )
    )

    assert written is True
    row = session.runs[0]
    assert row.status == RunStatus.error
    assert row.content == "远程执行失败"
    assert row.metadata[POST_RUN_MARKER_KEY] is True


def test_finalize_run_row_keeps_real_terminal_state_and_does_not_save():
    session = _Session()
    aget_session, asave_run = _accessors(session)
    asyncio_run(
        precreate_run_row(
            aget_session=aget_session,
            asave_run=asave_run,
            session_id=SESSION_ID,
            run_id="post-run-1",
        )
    )
    # 模拟嵌套 run 自己的保存点写入真实终态
    session.runs[0].status = RunStatus.completed
    session.runs[0].content = "后置结果"
    saves_before = session.saves

    written = asyncio_run(
        finalize_run_row(
            aget_session=aget_session,
            afinalize_run=partial(finalize_for_session, session, asave_run),
            session_id=SESSION_ID,
            run_id="post-run-1",
            status=RunStatus.error,
            reason="不应写入",
        )
    )

    assert written is False
    assert session.saves == saves_before  # 不改写就绝不保存（防覆盖并发写入）
    assert session.runs[0].status == RunStatus.completed
    assert session.runs[0].content == "后置结果"


def test_finalize_run_row_without_matching_run_does_not_save():
    session = _Session()
    aget_session, asave_run = _accessors(session)

    written = asyncio_run(
        finalize_run_row(
            aget_session=aget_session,
            afinalize_run=partial(finalize_for_session, session, asave_run),
            session_id=SESSION_ID,
            run_id="missing",
            status=RunStatus.error,
        )
    )

    assert written is False
    assert session.saves == 0


def test_finalize_run_row_failure_is_swallowed():
    async def _aget_session(*, session_id: str, **kwargs: Any) -> _Session:
        raise RuntimeError("db down")

    async def _asave_run(run: Any, *, session_id: str, user_id: Any = None) -> None:  # pragma: no cover - 不会被调用
        raise AssertionError("不应保存")

    assert (
        asyncio_run(
            finalize_run_row(
                aget_session=_aget_session,
                afinalize_run=_asave_run,
                session_id=SESSION_ID,
                run_id="post-run-1",
                status=RunStatus.error,
            )
        )
        is False
    )


# ── 集成：挂载点行为 ──


def _harness(monkeypatch: pytest.MonkeyPatch, **overrides: Any) -> Harness:
    payload: dict[str, Any] = {
        "config": {"post_hook": {"digital_worker": POST_WORKER}},
        "inner_events": [
            RunContentEvent(content="主 Agent 终答", run_id=OUTER_RUN_ID),
            WorkflowCompletedEvent(run_id=OUTER_RUN_ID, content="主 Agent 终答"),
        ],
        "final_content": "主 Agent 终答",
        "workers": {POST_WORKER: worker()},
    }
    payload.update(overrides)
    return Harness(monkeypatch, **payload)


def _post_run_row(harness: Harness, run_id: str) -> Any:
    return next(
        item for item in harness.session.runs if getattr(item, "run_id", None) == run_id
    )


def test_run_row_exists_as_running_when_nested_run_starts(monkeypatch):
    harness = _harness(
        monkeypatch,
        post_run_events=[
            RunContentEvent(content="后置员工输出", run_id="post-run"),
            WorkflowCompletedEvent(run_id="post-run", content="后置员工输出"),
        ],
    )

    harness.drive()

    post_run_run_id = harness.arun_calls[0]["run_id"]
    # 预置先于嵌套 run 启动：启动瞬间该行已在会话 runs 中且为 RUNNING
    assert (post_run_run_id, RunStatus.running) in harness.runs_at_post_run_start
    row = _post_run_row(harness, post_run_run_id)
    assert row.input == harness.arun_calls[0]["input"]
    assert row.metadata[POST_RUN_MARKER_KEY] is True
    # 本轮只增加这一行（预置行与终态行按 run_id 就地替换，不产生孤儿行）
    assert [item.run_id for item in harness.session.runs].count(post_run_run_id) == 1


def test_completed_run_row_is_not_duplicated_after_finalize(monkeypatch):
    """正常结束：收到完成态终态事件时行仍为 running（假件不自保存）→ 兜底写完成态。"""
    harness = _harness(
        monkeypatch,
        post_run_events=[
            RunContentEvent(content="后置员工输出", run_id="post-run"),
            WorkflowCompletedEvent(run_id="post-run", content="后置员工输出"),
        ],
    )

    harness.drive()

    row = _post_run_row(harness, harness.arun_calls[0]["run_id"])
    assert row.status == RunStatus.completed


def test_abnormal_failure_is_finalized_as_error(monkeypatch):
    harness = _harness(monkeypatch, post_run_error=RuntimeError("远程执行失败"))

    harness.drive()

    row = _post_run_row(harness, harness.arun_calls[0]["run_id"])
    assert row.status == RunStatus.error
    assert "远程执行失败" in (row.content or "")


def test_cancelled_run_is_finalized_as_cancelled(monkeypatch):
    harness = _harness(monkeypatch, post_run_error=RunCancelledException("用户取消"))

    harness.drive()

    row = _post_run_row(harness, harness.arun_calls[0]["run_id"])
    assert row.status == RunStatus.cancelled


def test_missing_terminal_event_is_finalized_as_error(monkeypatch):
    """驱动被提前中断（无终态事件）：该行不得残留 RUNNING。"""
    harness = _harness(
        monkeypatch,
        post_run_events=[RunContentEvent(content="半截输出", run_id="post-run")],
    )

    harness.drive()

    row = _post_run_row(harness, harness.arun_calls[0]["run_id"])
    assert row.status == RunStatus.error
    assert "未收到终态事件" in (row.content or "")


def test_persistence_failure_does_not_block_post_run(monkeypatch):
    """落库全挂（预置 / 当前 run 自持久化 / 收口都失败）：post-run 仍执行并透传事件。"""
    harness = _harness(
        monkeypatch,
        post_run_events=[
            RunContentEvent(content="后置员工输出", run_id="post-run"),
            WorkflowCompletedEvent(run_id="post-run", content="后置员工输出"),
        ],
    )

    async def _failing_save(*, session: Any) -> None:
        raise RuntimeError("db down")

    async def _failing_save_run(run: Any, *, session_id: str, user_id: Any = None) -> None:
        raise RuntimeError("db down")

    harness.workflow.asave_session = _failing_save
    harness.workflow.asave_run = _failing_save_run

    events = harness.drive()

    assert harness.arun_calls, "落库失败 MUST NOT 阻断 post-run 启动"
    assert any(
        isinstance(event, RunContentEvent) and event.content == "后置员工输出"
        for event in events
    ), "落库失败 MUST NOT 阻断事件透传"


# ── 收口行的身份判据（评审发现的缺陷回归） ──


def _completed_row(run_id: str, **overrides: Any) -> Any:
    from agno.run.workflow import WorkflowRunOutput

    payload: dict[str, Any] = {
        "run_id": run_id,
        "session_id": SESSION_ID,
        "status": RunStatus.completed,
        "content": "后置结果",
    }
    payload.update(overrides)
    return WorkflowRunOutput(**payload)


def test_finalized_completed_row_is_not_treated_as_real_completed_run():
    """收口写出的 completed 行只有 ``metadata.post_run`` 标记，也必须被识别为 post-run run。

    否则标题门禁（``_has_completed_runs``）会认为会话已有完成轮，
    "外层 error + post-run 兜底完成"的会话会永久无标题；跨轮直连判定
    （``_last_non_post_run_completed_run``）也会把后置员工当成上一轮直连员工。
    """
    session = _Session(runs=[_completed_row("finalized", metadata={POST_RUN_MARKER_KEY: True})])

    assert OrchestrationWorkflow._is_post_run_run_output(session.runs[0]) is True
    assert OrchestrationWorkflow._has_completed_runs(session) is False
    assert OrchestrationWorkflow._last_non_post_run_completed_run(session) is None


def test_nested_run_owned_completed_row_still_uses_step_results_marker():
    """嵌套 run 自己保存的终态行不带 metadata，仍按 ``step_results`` 的路由标记识别。"""
    route = {
        "is_direct_routing": True,
        "agent_id": POST_WORKER,
        "from_post_run_hook": True,
    }
    session = _Session(
        runs=[
            _completed_row(
                "post-run",
                step_results=[
                    SimpleNamespace(step_name="resolve_digital_workers", content=route)
                ],
            )
        ]
    )

    assert OrchestrationWorkflow._is_post_run_run_output(session.runs[0]) is True
    assert OrchestrationWorkflow._has_completed_runs(session) is False


def test_ordinary_completed_row_is_still_counted():
    """回归：普通 completed 行（无任何 post-run 标记）必须仍被当作真实完成轮。"""
    session = _Session(runs=[_completed_row("normal")])

    assert OrchestrationWorkflow._is_post_run_run_output(session.runs[0]) is False
    assert OrchestrationWorkflow._has_completed_runs(session) is True
    assert OrchestrationWorkflow._last_non_post_run_completed_run(session) is session.runs[0]


# ── 收口的状态守卫边界 ──


def test_finalize_run_row_treats_missing_status_as_pending():
    """状态缺失的行视为"没有终态"，照常收口（与 spec 的"或状态缺失"一致）。"""
    session = _Session()
    aget_session, asave_run = _accessors(session)
    asyncio_run(
        precreate_run_row(
            aget_session=aget_session,
            asave_run=asave_run,
            session_id=SESSION_ID,
            run_id="post-run-1",
        )
    )
    session.runs[0].status = None

    written = asyncio_run(
        finalize_run_row(
            aget_session=aget_session,
            afinalize_run=partial(finalize_for_session, session, asave_run),
            session_id=SESSION_ID,
            run_id="post-run-1",
            status=RunStatus.error,
            reason="中断",
        )
    )

    assert written is True
    assert session.runs[0].status == RunStatus.error


def test_finalize_run_row_does_not_touch_paused_row():
    """HITL 暂停行（嵌套 run 自己保存）不得被收口改写。"""
    session = _Session()
    aget_session, asave_run = _accessors(session)
    asyncio_run(
        precreate_run_row(
            aget_session=aget_session,
            asave_run=asave_run,
            session_id=SESSION_ID,
            run_id="post-run-1",
        )
    )
    session.runs[0].status = RunStatus.paused
    saves_before = session.saves

    written = asyncio_run(
        finalize_run_row(
            aget_session=aget_session,
            afinalize_run=partial(finalize_for_session, session, asave_run),
            session_id=SESSION_ID,
            run_id="post-run-1",
            status=RunStatus.error,
            reason="不应写入",
        )
    )

    assert written is False
    assert session.saves == saves_before
    assert session.runs[0].status == RunStatus.paused


# ── 真实 DB 往返（评审要求的集成覆盖：替身会话模拟不出"新读副本"语义） ──


def test_run_row_round_trip_through_sqlite():
    """预置行经真实 DB 往返后对"新读副本"可见，输入与 metadata 不丢；终态行不被收口改写。

    临时库只写入 ``src/tmp``，用例结束后释放连接并清理目录。
    """
    import shutil
    from pathlib import Path
    from uuid import uuid4

    from agno.db.base import SessionType
    from agno.db.sqlite import SqliteDb
    from agno.run.workflow import WorkflowRunOutput
    from agno.session.workflow import WorkflowSession

    root = Path(__file__).resolve().parents[1]
    tmp_dir = root / "src" / "tmp" / f"post-run-row-{uuid4().hex[:8]}"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    db = SqliteDb(db_file=str(tmp_dir / "post-run-row.db"))
    session = WorkflowSession(session_id="s-db", workflow_id="wf-1", user_id="u@x.com")

    async def _aget_session(*, session_id: str, **kwargs: Any) -> Any:
        # SqliteDb 的会话读写是同步实现（AsyncSqliteDb 才提供 async 版本）；
        # 这里包成 async 只是为了满足 run_row 的注入契约。
        return db.get_session(
            session_id=session_id, session_type=SessionType.WORKFLOW
        )

    async def _save_session(*, session: Any) -> None:
        db.upsert_session(session=session)

    async def _asave_run(run: Any, *, session_id: str, user_id: Any = None) -> None:
        # agno 3.x：run 走独立 runs 表；session 行不再携带 runs。
        db.upsert_run(run=run, session_id=session_id, user_id=user_id)

    async def _scenario() -> None:
        await _save_session(session=session)

        assert (
            await precreate_run_row(
                aget_session=_aget_session,
                asave_run=_asave_run,
                session_id="s-db",
                run_id="p1",
                instruction="[历史上下文]\n终稿",
                workflow_id="wf-1",
                workflow_name="编排",
                user_id="u@x.com",
            )
            is True
        )

        # 新读副本（等价于嵌套 run 的 _aload_or_create_session）能看到 RUNNING 行
        fresh = await _aget_session(session_id="s-db")
        rows = [r for r in fresh.runs if r.run_id == "p1"]
        assert len(rows) == 1
        assert rows[0].status == RunStatus.running
        assert rows[0].input == "[历史上下文]\n终稿"
        assert (rows[0].metadata or {}).get(POST_RUN_MARKER_KEY) is True

        # 模拟嵌套 run 自己的终态保存（同一 run_id 的新对象 → 按 run_id 就地替换）
        await _asave_run(
            WorkflowRunOutput(
                run_id="p1",
                session_id="s-db",
                status=RunStatus.completed,
                content="后置结果",
            ),
            session_id="s-db",
            user_id="u@x.com",
        )

        after = await _aget_session(session_id="s-db")
        rows = [r for r in after.runs if r.run_id == "p1"]
        assert len(rows) == 1 and rows[0].status == RunStatus.completed

        # 收口：行已是终态 → 不改写、不保存
        assert (
            await finalize_run_row(
                aget_session=_aget_session,
                afinalize_run=partial(
                    afinalize_workflow_run, SimpleNamespace(db=db)
                ),
                session_id="s-db",
                run_id="p1",
                status=RunStatus.error,
                reason="不应写入",
            )
            is False
        )
        final = await _aget_session(session_id="s-db")
        row = next(r for r in final.runs if r.run_id == "p1")
        assert row.status == RunStatus.completed
        assert row.content == "后置结果"

    try:
        asyncio_run(_scenario())
    finally:
        db.db_engine.dispose()
        shutil.rmtree(tmp_dir, ignore_errors=True)


# ── 续跑挂载点的接线 ──


def test_continue_mount_also_precreates_and_finalizes(monkeypatch):
    """HITL 续跑挂载点（``acontinue_run`` 路径）共用同一套预置与收口接线。"""
    harness = _harness(
        monkeypatch,
        post_run_events=[
            RunContentEvent(content="后置员工输出", run_id="post-run"),
            WorkflowCompletedEvent(run_id="post-run", content="后置员工输出"),
        ],
    )

    harness.drive_continue()

    post_run_run_id = harness.arun_calls[0]["run_id"]
    assert (post_run_run_id, RunStatus.running) in harness.runs_at_post_run_start
    row = _post_run_row(harness, post_run_run_id)
    assert row.status == RunStatus.completed
