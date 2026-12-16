# coding=utf-8
"""token 用量明细异步批量写入测试。

覆盖：
  - 一次调用只发一条多行 upsert（超出参数上限时才分块）；
  - 行粒度与幂等键保持（重放覆盖、不重复）；
  - 过滤规则（缺 run_id / 全零 metrics / allow_zero）；
  - project/email 未知时整批只兜底查询一次；
  - 写入在工作线程执行，事件循环不被阻塞；
  - 行相关错误整批失败时逐行回退；
  - 经 ``RunUsage.finalize`` 的集成路径。
"""

from __future__ import annotations

import asyncio
import math
import os
import sys
import threading
import time

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402
from sqlalchemy import create_engine, event, func, select  # noqa: E402
from sqlalchemy.exc import IntegrityError, OperationalError  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

import billing.db.writer as batch  # noqa: E402
from billing.db import engine as token_usage_db  # noqa: E402
from billing.db.schema import token_usage_log  # noqa: E402
from billing.db.writer import (  # noqa: E402
    TokenUsageRow,
    arecord_usage_rows,
)
from billing.models import TokenUsageMetrics  # noqa: E402
from billing_testkit import configure_test_engine, reset_test_engine  # noqa: E402


@pytest.fixture
def token_usage_engine():
    """独立的 sqlite 内存引擎。

    批量写库在 ``asyncio.to_thread`` 的工作线程执行；SQLite 默认连接池按线程
    分配连接，``:memory:`` 数据库在线程间不共享。StaticPool 复用同一连接，
    使工作线程能看到主线程建好的表（测试串行执行，连接不并发使用）。
    """
    reset_test_engine()
    engine = create_engine(
        "sqlite:///:memory:",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    configure_test_engine(engine)
    yield engine
    reset_test_engine()
    engine.dispose()


def _make_row(
    i: int,
    *,
    run_id: str | None = None,
    scope: str = "loop_agent",
    metrics: TokenUsageMetrics | None = None,
    allow_zero: bool = False,
    cost: float = 1.0,
    project: str = "proj",
    email: str = "user@x.com",
) -> TokenUsageRow:
    """构造一条测试记录；``run_id`` 传空串可模拟缺幂等键。"""
    return TokenUsageRow(
        run_id=f"run-{i}#{i}" if run_id is None else run_id,
        scope=scope,
        agent_id=f"agent-{i}",
        session_id="sess-1",
        workflow_run_id="wf-1",
        model_id="deepseek-v4-pro",
        metrics=(
            metrics
            if metrics is not None
            else TokenUsageMetrics(input_tokens=10, total_tokens=10)
        ),
        cost=cost,
        allow_zero=allow_zero,
        request_time=1234567890,
        project=project,
        email=email,
    )


def _count_rows(engine) -> int:
    with engine.connect() as conn:
        return int(
            conn.execute(select(func.count()).select_from(token_usage_log)).scalar() or 0
        )


@pytest.mark.asyncio
async def test_batch_writes_many_rows_in_one_statement(token_usage_engine):
    """30 行只发 1 条 INSERT、只开 1 个事务，且全部落库。"""
    statements: list[str] = []
    begins: list[int] = []

    def _record(conn, cursor, statement, parameters, context, executemany):  # noqa: ANN001, ARG001
        statements.append(statement)

    def _on_begin(conn):  # noqa: ANN001, ARG001
        begins.append(1)

    event.listen(token_usage_engine, "before_cursor_execute", _record)
    event.listen(token_usage_engine, "begin", _on_begin)
    try:
        inserted = await arecord_usage_rows([_make_row(i) for i in range(30)])
    finally:
        event.remove(token_usage_engine, "before_cursor_execute", _record)
        event.remove(token_usage_engine, "begin", _on_begin)

    assert inserted == 30
    inserts = [s for s in statements if "INSERT INTO token_usage_log" in s]
    assert len(inserts) == 1, inserts
    assert len(begins) == 1, begins
    assert _count_rows(token_usage_engine) == 30


@pytest.mark.asyncio
async def test_batch_chunks_when_rows_exceed_parameter_limit(token_usage_engine):
    """行数超过 SQLite 绑定参数上限时分成多条语句，但仍全部落库。"""
    statements: list[str] = []

    def _record(conn, cursor, statement, parameters, context, executemany):  # noqa: ANN001, ARG001
        statements.append(statement)

    event.listen(token_usage_engine, "before_cursor_execute", _record)
    try:
        inserted = await arecord_usage_rows([_make_row(i) for i in range(60)])
    finally:
        event.remove(token_usage_engine, "before_cursor_execute", _record)

    assert inserted == 60
    inserts = [s for s in statements if "INSERT INTO token_usage_log" in s]
    # 期望分块数由方言参数上限推导，避免表结构加列后硬编码失效。
    sample = batch._build_values(token_usage_engine, [_make_row(0)])[0]
    max_rows = batch._max_rows_per_statement(token_usage_engine, len(sample))
    assert len(inserts) == math.ceil(60 / max_rows), (len(inserts), max_rows)
    assert _count_rows(token_usage_engine) == 60


@pytest.mark.asyncio
async def test_batch_replay_is_idempotent_and_updates_cost(token_usage_engine):
    """同一批记录重放时按 run_id 覆盖，不产生重复行。"""
    rows = [_make_row(i, cost=1.0) for i in range(10)]
    assert await arecord_usage_rows(rows) == 10
    assert await arecord_usage_rows([_make_row(i, cost=2.0) for i in range(10)]) == 10

    assert _count_rows(token_usage_engine) == 10
    with token_usage_engine.connect() as conn:
        total = conn.execute(select(func.sum(token_usage_log.c.cost))).scalar()
    assert float(total) == pytest.approx(20.0)


@pytest.mark.asyncio
async def test_batch_filters_missing_run_id_and_empty_metrics(token_usage_engine):
    """缺 run_id 与全零 metrics（未允许零值）被跳过；allow_zero 保留。"""
    rows = [
        _make_row(0, run_id=""),
        _make_row(1, metrics=TokenUsageMetrics()),
        _make_row(2, scope="remote_worker", metrics=TokenUsageMetrics(), allow_zero=True),
        _make_row(3),
    ]
    assert await arecord_usage_rows(rows) == 2
    assert _count_rows(token_usage_engine) == 2


@pytest.mark.asyncio
async def test_project_email_fallback_looks_up_once_per_batch(
    token_usage_engine, monkeypatch
):
    """project/email 未知时整批只查一次 sessions 表。"""
    calls: list[str | None] = []

    def fake_resolve(engine, session_id):  # noqa: ANN001, ARG001
        calls.append(session_id)
        return "resolved-proj", "resolved@x.com"

    monkeypatch.setattr(batch, "resolve_project_email", fake_resolve)

    rows = [_make_row(i, project="", email="") for i in range(10)]
    assert await arecord_usage_rows(rows) == 10

    assert calls == ["sess-1"]
    with token_usage_engine.connect() as conn:
        projects = {
            row[0]
            for row in conn.execute(select(token_usage_log.c.project)).all()
        }
        emails = {
            row[0] for row in conn.execute(select(token_usage_log.c.email)).all()
        }
    assert projects == {"resolved-proj"}
    assert emails == {"resolved@x.com"}


@pytest.mark.asyncio
async def test_write_runs_in_worker_thread(token_usage_engine, monkeypatch):
    """同步写库核心必须在线程池执行，不能占用事件循环线程。"""
    observed: list[int] = []
    original = batch._write_rows_sync

    def wrapper(engine, rows):  # noqa: ANN001
        observed.append(threading.get_ident())
        return original(engine, rows)

    monkeypatch.setattr(batch, "_write_rows_sync", wrapper)

    await arecord_usage_rows([_make_row(0)])

    assert observed
    assert observed[0] != threading.get_ident()


@pytest.mark.asyncio
async def test_slow_write_does_not_block_event_loop(token_usage_engine, monkeypatch):
    """写库期间事件循环仍可推进（ticker 能获得调度）。"""
    ticks = 0

    def slow_write(engine, rows):  # noqa: ANN001, ARG001
        time.sleep(0.1)
        return 0

    async def ticker(stop: asyncio.Event) -> None:
        nonlocal ticks
        while not stop.is_set():
            ticks += 1
            await asyncio.sleep(0.01)

    monkeypatch.setattr(batch, "_write_rows_sync", slow_write)

    stop = asyncio.Event()
    ticker_task = asyncio.create_task(ticker(stop))
    try:
        await arecord_usage_rows([_make_row(0)])
    finally:
        stop.set()
        await ticker_task

    # 若写库在事件循环线程上执行，ticker 在整个 100ms 内得不到调度。
    assert ticks >= 2


@pytest.mark.asyncio
async def test_row_error_falls_back_to_per_row(token_usage_engine, monkeypatch):
    """行相关错误导致整批失败时，逐行回退保留其它行。"""
    def boom(engine, values_list):  # noqa: ANN001, ARG001
        raise IntegrityError("INSERT", {}, Exception("bad row"))

    monkeypatch.setattr(batch, "_execute_in_one_transaction", boom)

    inserted = await arecord_usage_rows([_make_row(i) for i in range(5)])

    assert inserted == 5
    assert _count_rows(token_usage_engine) == 5


@pytest.mark.asyncio
async def test_connection_error_does_not_fall_back(token_usage_engine, monkeypatch):
    """连接类故障不逐行重试，避免放大等待。"""
    def boom(engine, values_list):  # noqa: ANN001, ARG001
        raise OperationalError("SELECT 1", {}, Exception("db down"))

    monkeypatch.setattr(batch, "_execute_in_one_transaction", boom)

    inserted = await arecord_usage_rows([_make_row(i) for i in range(5)])

    assert inserted == 0
    assert _count_rows(token_usage_engine) == 0
