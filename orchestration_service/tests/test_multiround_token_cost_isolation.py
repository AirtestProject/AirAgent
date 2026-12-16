# coding=utf-8
"""多轮会话 token 计费隔离回归测试（run 维度账本）。

背景（历史缺陷）：per-request 记录曾平铺在 ``session_state["_token_requests"]`` 里，
随会话态落库；算费步骤只在**内存**里删除该键，下一轮主 Agent 启动时 agno
``load_session_state`` 会把上一轮（已落库）的副本合并回活字典，于是第二轮步骤返回值
变成"本会话累计"（真实事故：25,809 = 12,895 + 12,914）。

修复后的结构（本文件逐条验证）：

  1. 记录按 run 分组存在账本（进程内）与 run 维度快照（session_state）里；
     结算只读本 run 分组，回流到别的分组的记录结构上无法进入本轮；
  2. ``begin_run`` 是唯一入口：``run_id`` 必填；同 run 续跑从快照恢复，
     重复副本按 ``request_id`` 精确去重；
  3. 旧版扁平键只在 ``begin_run`` 时迁移读取，迁移后即删除。
"""

from __future__ import annotations

import asyncio
import copy
import os
import sys

# 导入 workflow 模块会触发沙箱配置校验（需要 server 地址），与其它用例同口径先兜底。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from types import SimpleNamespace  # noqa: E402

import pytest  # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from billing.models import LOOP_AGENT_SCOPE  # noqa: E402
from billing.pricing.strategy import PricingStrategy  # noqa: E402
from billing.pricing.strategy import (  # noqa: E402
    reset_pricing_strategy,
    set_pricing_strategy,
)
from billing.service import begin_run, clear_usage  # noqa: E402
from billing.usage.staging import (  # noqa: E402
    LEGACY_ERRORS_KEY,
    LEGACY_REQUESTS_KEY,
    LEGACY_SETTLED_KEY,
    USAGE_SESSION_KEY,
    reset_usage_registry,
)

RUN_A = "wf-run-a"
RUN_B = "wf-run-b"


class _FlatPricing(PricingStrategy):
    """固定单价策略（input 1.0/M、output 2.0/M），让费用断言离线且确定。"""

    def __init__(self) -> None:
        self.preloaded: list[str] = []

    async def preload(self, model_ids: list[str]) -> None:
        self.preloaded.extend(model_ids)

    def calculate_cost(
        self,
        model_id: str | None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_read_tokens: int = 0,
        cache_write_tokens: int = 0,
        reasoning_tokens: int = 0,
        total_tokens: int = 0,
        request_time: int | float | None = None,
    ) -> float:
        return input_tokens * 1.0 / 1_000_000 + output_tokens * 2.0 / 1_000_000


@pytest.fixture
def pricing():
    strategy = _FlatPricing()
    set_pricing_strategy(strategy)
    yield strategy
    reset_pricing_strategy()


@pytest.fixture
def token_usage_db():
    """独立的 sqlite 内存引擎（与 ``tests/test_finalize_token_cost.py`` 同口径）。"""
    from billing.db import engine as mod
    from billing_testkit import configure_test_engine, reset_test_engine

    # 批量写库在 asyncio.to_thread 的工作线程执行。SQLite 默认连接池按线程
    # 分配连接，`:memory:` 数据库在线程间不共享；StaticPool 复用同一连接，
    # 使工作线程能看到主线程建好的表（测试串行执行，连接不并发使用）。
    engine = create_engine(
        "sqlite:///:memory:",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    configure_test_engine(engine)
    yield mod
    reset_test_engine()


def _record(
    event_run_id: str,
    *,
    request_id: str | None = None,
    input_tokens: int = 1000,
    output_tokens: int = 0,
) -> dict:
    """构造一条 per-request 记录。"""
    record = {
        "scope": LOOP_AGENT_SCOPE,
        "agent_id": "main-agent",
        "run_id": event_run_id,
        "model_id": "deepseek-v4-flash",
        "request_time": 1234567890,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "total_tokens": input_tokens + output_tokens,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
        "reasoning_tokens": 0,
    }
    if request_id is not None:
        record["request_id"] = request_id
    return record


def _snapshot_run(records: list[dict], errors: dict | None = None) -> dict:
    """构造某个 run 的快照分组。"""
    return {"records": list(records), "errors": dict(errors or {})}


def _logged_rows(db) -> list[dict]:
    with db.get_engine().begin() as conn:
        rows = conn.execute(
            text("SELECT run_id, input_tokens, cost FROM token_usage_log ORDER BY run_id")
        ).fetchall()
    return [dict(row._mapping) for row in rows]


# ── 1. begin_run 的入口契约 ──


@pytest.mark.parametrize("bad_run_id", [None, "", "   "])
def test_begin_run_requires_run_id(bad_run_id):
    """run_id 必填：空值直接报错，不再把"空标记"隐式当成本轮。"""
    with pytest.raises(ValueError):
        begin_run({}, run_id=bad_run_id)


def test_begin_run_requires_session_state_dict():
    """session_state 必须是 dict，否则说明调用方装配错误。"""
    with pytest.raises(ValueError):
        begin_run(None, run_id=RUN_A)  # type: ignore[arg-type]


# ── 2. 记录按 run 分组，结算只读本 run ──


def test_collect_groups_records_by_run():
    """同一会话态里两个 run 的记录互不混：各自分组、各自计数。"""
    session_state: dict = {}
    usage_a = begin_run(session_state, run_id=RUN_A)
    usage_b = begin_run(session_state, run_id=RUN_B)
    usage_a.collect(_event("agent-run-a"), scope=LOOP_AGENT_SCOPE, agent_id="a")
    usage_b.collect(_event("agent-run-b"), scope=LOOP_AGENT_SCOPE, agent_id="b")

    container = session_state[USAGE_SESSION_KEY]
    assert set(container) == {RUN_A, RUN_B}
    assert len(container[RUN_A]["records"]) == 1
    assert len(container[RUN_B]["records"]) == 1
    assert container[RUN_A]["records"][0]["agent_id"] == "a"
    assert container[RUN_B]["records"][0]["agent_id"] == "b"


@pytest.mark.asyncio
async def test_finalize_settles_only_its_own_run(pricing, token_usage_db):
    """第二轮只结算本轮记录：返回值/落库都不含上一轮（已落库）的用量与费用。"""
    session_state: dict = {
        USAGE_SESSION_KEY: {
            RUN_A: _snapshot_run([_record("a-1", input_tokens=100_000)]),
            RUN_B: _snapshot_run(
                [_record("b-1", input_tokens=2_000, output_tokens=1_000)]
            ),
        }
    }
    usage_b = begin_run(session_state, run_id=RUN_B, session_id="sess-1")
    result = await usage_b.finalize()

    summary = result.summary
    assert summary is not None
    assert summary.total.input_tokens == 2_000
    assert summary.total.output_tokens == 1_000
    assert summary.total.total_tokens == 3_000
    assert summary.total.cost == pytest.approx(0.004)  # 2000×1.0/M + 1000×2.0/M

    rows = _logged_rows(token_usage_db)
    assert [row["run_id"] for row in rows] == ["b-1#0"]
    assert rows[0]["input_tokens"] == 2_000

    # 本轮分组已释放，另一轮的分组原样保留（等它自己结算）。
    assert RUN_B not in session_state[USAGE_SESSION_KEY]
    assert RUN_A in session_state[USAGE_SESSION_KEY]


@pytest.mark.asyncio
async def test_stale_settled_snapshot_does_not_leak_into_next_run(pricing, token_usage_db):
    """上一轮已结算的残留副本回流后，第二轮仍只结算本轮（事故回归的核心断言）。"""
    session_state: dict = {
        USAGE_SESSION_KEY: {
            RUN_A: _snapshot_run([_record("a-1", input_tokens=1_000)]),
        },
    }
    usage_a = begin_run(session_state, run_id=RUN_A, session_id="sess-1")
    stale_copy = copy.deepcopy(session_state)  # 模拟 run A 结算前写进会话行的副本
    first = await usage_a.finalize()
    assert first.summary is not None and first.summary.total.input_tokens == 1_000

    # agno 把旧副本合并回活字典：run A 的分组重新出现（已结算的残留）。
    session_state.update(copy.deepcopy(stale_copy))

    usage_b = begin_run(session_state, run_id=RUN_B, session_id="sess-1")
    usage_b.collect(
        _event("b-1"),
        scope=LOOP_AGENT_SCOPE,
        agent_id="main-agent",
    )
    second = await usage_b.finalize()
    assert second.summary is not None
    assert second.summary.total.input_tokens == 1_000  # 只算本轮，未变成 2,000
    assert [row["run_id"] for row in _logged_rows(token_usage_db)] == ["a-1#0", "b-1#0"]


# ── 3. 续跑恢复与重复副本去重 ──


def test_resume_restores_unsettled_records_from_snapshot():
    """换进程续跑：账本为空时从 run 维度快照恢复暂停前的记录。"""
    session_state: dict = {
        USAGE_SESSION_KEY: {RUN_A: _snapshot_run([_record("a-1", request_id="rid-1")])},
    }
    reset_usage_registry()  # 模拟网关重启：进程内账本丢失

    usage = begin_run(session_state, run_id=RUN_A, session_id="sess-1")
    assert len(session_state[USAGE_SESSION_KEY][RUN_A]["records"]) == 1
    assert usage.run_id == RUN_A


def test_resume_merges_two_copies_without_duplicating():
    """同一 run 的两份会话态副本（workflow 活字典 / 子 Agent 会话行）合并后不重复。"""
    shared = _record("a-1", request_id="rid-1")
    workflow_copy: dict = {USAGE_SESSION_KEY: {RUN_A: _snapshot_run([shared])}}
    child_copy: dict = {USAGE_SESSION_KEY: {RUN_A: _snapshot_run([copy.deepcopy(shared)])}}

    usage = begin_run(workflow_copy, run_id=RUN_A)
    begin_run(child_copy, run_id=RUN_A)  # 第二份副本：按 request_id 去重

    assert len(workflow_copy[USAGE_SESSION_KEY][RUN_A]["records"]) == 1
    assert len(child_copy[USAGE_SESSION_KEY][RUN_A]["records"]) == 1
    assert usage.run_id == RUN_A


def test_second_begin_same_run_reuses_context():
    """同一 run 的重复 begin（步骤 / 事件泵 / 结算）复用同一账本条目。"""
    session_state: dict = {}
    first = begin_run(session_state, run_id=RUN_A)
    second = begin_run(session_state, run_id=RUN_A)
    assert first.run_id == second.run_id == RUN_A

    first.collect(_event("a-1"), scope=LOOP_AGENT_SCOPE, agent_id="a")
    second.collect(_event("a-2"), scope=LOOP_AGENT_SCOPE, agent_id="a")
    # 两次 begin 写的是同一分组：累计两条，而不是后一次覆盖前一次。
    assert len(session_state[USAGE_SESSION_KEY][RUN_A]["records"]) == 2


def test_finalized_run_is_not_restored_by_rebegin(pricing):
    """已结算的 run 再次 begin 不恢复旧记录（防止重复触发导致重复计费）。"""
    session_state: dict = {
        USAGE_SESSION_KEY: {RUN_A: _snapshot_run([_record("a-1", request_id="rid-1")])},
    }

    async def _settle() -> None:
        usage = begin_run(session_state, run_id=RUN_A)
        await usage.finalize()

    asyncio.run(_settle())
    # 模拟旧副本把已结算分组又带回来。
    session_state[USAGE_SESSION_KEY] = {
        RUN_A: _snapshot_run([_record("a-1", request_id="rid-1")])
    }

    reopened = begin_run(session_state, run_id=RUN_A)
    assert len(session_state[USAGE_SESSION_KEY][RUN_A]["records"]) == 0
    assert reopened.run_id == RUN_A


# ── 4. 旧版扁平暂存迁移 ──


def test_legacy_flat_staging_is_adopted_and_removed():
    """升级前暂停的数据按 run 分组迁移，无标记记录归当前 run，旧键删除。"""
    session_state: dict = {
        LEGACY_REQUESTS_KEY: [
            {**_record("a-1"), "workflow_run_id": RUN_A},
            _record("legacy-1"),  # 无 run 标记 → 归属不明，按本 run 兼容
            {**_record("other-1"), "workflow_run_id": "wf-other"},
        ],
        LEGACY_ERRORS_KEY: {"dw-1": True},
        LEGACY_SETTLED_KEY: ["wf-settled"],
    }
    usage = begin_run(session_state, run_id=RUN_A, session_id="sess-1")
    records = session_state[USAGE_SESSION_KEY][RUN_A]["records"]
    assert [r["run_id"] for r in records] == ["a-1", "legacy-1"]
    foreign = session_state[USAGE_SESSION_KEY]["wf-other"]["records"]
    assert [record["run_id"] for record in foreign] == ["other-1"]
    assert session_state[USAGE_SESSION_KEY][RUN_A]["errors"] == {"dw-1": True}
    for legacy_key in (LEGACY_REQUESTS_KEY, LEGACY_ERRORS_KEY, LEGACY_SETTLED_KEY):
        assert legacy_key not in session_state
    assert usage.run_id == RUN_A


# ── 5. 副本级清理 ──


def test_clear_usage_drops_billing_keys_and_legacy_keys():
    """fork / checkpoint / post-run 的副本清理只动 billing 自己的键。"""
    session_state: dict = {
        "_workflow_run_id": RUN_A,
        USAGE_SESSION_KEY: {RUN_A: _snapshot_run([_record("a-1")])},
        LEGACY_REQUESTS_KEY: [_record("legacy-1")],
        "keep": 1,
    }
    clear_usage(session_state)

    assert USAGE_SESSION_KEY not in session_state
    assert LEGACY_REQUESTS_KEY not in session_state
    assert session_state["_workflow_run_id"] == RUN_A  # 不归 billing 清理
    assert session_state["keep"] == 1
    clear_usage(None)  # 无操作、不抛


# ── 6. prepare 步骤建立 run 上下文（覆盖编排/直连共用的新 run 入口）──


def test_prepare_loop_agent_input_creates_run_context():
    """``_prepare_loop_agent_input`` 为新 run 建立独立上下文，不复用上一轮快照。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = object.__new__(OrchestrationWorkflow)
    workflow._loop_orchestration_agent = None
    workflow._post_run_configs_by_run_id = {}
    workflow._get_effective_task_context = lambda step_input: SimpleNamespace(
        inputs=[SimpleNamespace(text="hi", uri=None)],
        session_id="sess-1",
        user_id="proj_u@x.com",
        trace_id="t",
    )
    workflow._get_digital_worker_route = lambda step_input: SimpleNamespace(
        is_direct_routing=False, agent_id=None, digital_workers=[],
    )
    workflow._get_session_agents = lambda step_input: SimpleNamespace(
        get_agent=lambda agent_id: None
    )
    child_state: dict = {}
    workflow._build_loopagent_session_state = lambda **kwargs: child_state
    workflow._get_user_memories = lambda user_id: []

    live_state = {
        "_workflow_run_id": RUN_A,
        USAGE_SESSION_KEY: {RUN_A: _snapshot_run([_record("a-1")])},
    }
    step_input = SimpleNamespace(
        workflow_session=SimpleNamespace(
            session_data={"session_state": live_state, "extra_data": {}},
            session_id="sess-1",
        ),
        get_step_output=lambda name: None,
    )
    run_context = SimpleNamespace(run_id=RUN_B, session_state=live_state)

    asyncio.run(workflow._prepare_loop_agent_input(step_input, run_context))

    # 新 run 有独立分组且为空（上一轮记录不会被当成本轮）；
    # 上一轮分组保留（未结算，由它自己的结算路径处理）。
    assert live_state[USAGE_SESSION_KEY][RUN_B]["records"] == []
    assert len(live_state[USAGE_SESSION_KEY][RUN_A]["records"]) == 1
    # 下游拿到本轮 run id（billing 不拥有该键，仍由 workflow 写入）。
    assert child_state["_workflow_run_id"] == RUN_B


def _event(run_id: str) -> SimpleNamespace:
    """构造一个 ModelRequestCompleted 事件（带六维 token）。"""
    return SimpleNamespace(
        event="ModelRequestCompleted",
        model="deepseek-v4-flash",
        input_tokens=1000,
        output_tokens=0,
        total_tokens=1000,
        cache_read_tokens=0,
        cache_write_tokens=0,
        reasoning_tokens=0,
        run_id=run_id,
    )
