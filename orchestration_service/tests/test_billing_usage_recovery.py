"""计费账本在旧数据恢复、并发采集和多次暂停下的完整性回归。"""

from __future__ import annotations

import copy
import gc
import json
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from billing.models import LOOP_AGENT_SCOPE, REMOTE_WORKER_SCOPE
from billing.service import begin_run
from billing.usage.staging import USAGE_SESSION_KEY, reset_usage_registry
from test_multiround_token_cost_isolation import pricing as pricing
from test_multiround_token_cost_isolation import token_usage_db as token_usage_db


def _event(run_id: str, multiplier: int = 1) -> SimpleNamespace:
    """构造六维用量均非零的模型请求事件。"""
    return SimpleNamespace(
        event="ModelRequestCompleted",
        run_id=run_id,
        model="deepseek-v4-flash",
        created_at=1793145600 + multiplier,
        input_tokens=1000 * multiplier,
        output_tokens=200 * multiplier,
        total_tokens=1200 * multiplier,
        cache_read_tokens=300 * multiplier,
        cache_write_tokens=40 * multiplier,
        reasoning_tokens=50 * multiplier,
    )


def _legacy_record(run_id: str, event_run_id: str, scope: str) -> dict:
    """构造没有请求标识、携带原工作流归属的旧版记录。"""
    return {
        "workflow_run_id": run_id,
        "scope": scope,
        "agent_id": "worker",
        "run_id": event_run_id,
        "model_id": "deepseek-v4-flash",
        "input_tokens": 1000,
        "total_tokens": 1000,
    }


def _assert_persisted(db, run_id: str, multiplier: int, rows: int) -> None:
    """核对真实数据库里的六维用量、金额和请求行数。"""
    with db.get_engine().begin() as connection:
        actual = connection.execute(
            text(
                "SELECT SUM(input_tokens), SUM(output_tokens), SUM(total_tokens), "
                "SUM(cache_read_tokens), SUM(cache_write_tokens), "
                "SUM(reasoning_tokens), SUM(cost), COUNT(*) "
                "FROM token_usage_log WHERE workflow_run_id=:run_id"
            ),
            {"run_id": run_id},
        ).one()
    assert tuple(actual) == pytest.approx(
        (
            1000 * multiplier, 200 * multiplier, 1200 * multiplier,
            300 * multiplier, 40 * multiplier, 50 * multiplier,
            0.0014 * multiplier, rows,
        )
    )


@pytest.mark.asyncio
async def test_fallback_restores_identity_with_cold_registry(pricing, token_usage_db):
    """重启后只凭会话快照与显式归属完成兜底结算，不能借用热账本。"""
    from workflow.token_cost import try_summarize_token_cost

    state = {}
    usage = begin_run(state, run_id="cold-fallback")
    usage.collect(
        _event("agent-cold"), scope=LOOP_AGENT_SCOPE, agent_id="main-agent"
    )
    restored_state = copy.deepcopy(state)
    reset_usage_registry()
    await try_summarize_token_cost(
        "cold-fallback", restored_state,
        session_id="cold-session", real_user_id="qa_person@example.com",
    )
    with token_usage_db.get_engine().begin() as connection:
        rows = connection.execute(text(
            "SELECT session_id, project, email FROM token_usage_log "
            "WHERE workflow_run_id='cold-fallback'"
        )).all()
    assert rows == [("cold-session", "qa", "person@example.com")]
    _assert_persisted(token_usage_db, "cold-fallback", multiplier=1, rows=1)


def test_legacy_shared_list_survives_agno_session_merge():
    """真实会话合并共享记录列表时不自我追加，也不阻塞续跑。"""
    from agno.agent import Agent
    from agno.agent._storage import load_session_state
    from agno.session.agent import AgentSession

    state = {"_token_requests": [_legacy_record("paused", "agent", LOOP_AGENT_SCOPE)]}
    usage = begin_run(state, run_id="paused")
    original = state[USAGE_SESSION_KEY]["paused"]
    assert original["records"][0].get("request_id")
    session = AgentSession(
        session_id="session:loop",
        session_data={"session_state": copy.deepcopy(state)},
    )
    load_session_state(Agent(telemetry=False), session=session, session_state=state)
    merged = state[USAGE_SESSION_KEY]["paused"]
    assert merged is not original
    assert merged["records"] is original["records"]

    begin_run(state, run_id=usage.run_id)
    assert len(state[USAGE_SESSION_KEY]["paused"]["records"]) == 1


def test_legacy_identical_requests_keep_stable_distinct_ids():
    """同内容的两次旧请求保留两条，重复副本迁移不增加账单。"""
    record = _legacy_record("paused", "agent", LOOP_AGENT_SCOPE)
    original = {"_token_requests": [copy.deepcopy(record), copy.deepcopy(record)]}
    state = copy.deepcopy(original)
    usage = begin_run(state, run_id="paused")
    records = state[USAGE_SESSION_KEY]["paused"]["records"]
    identities = [record["request_id"] for record in records]
    assert len(set(identities)) == 2
    begin_run(copy.deepcopy(original), run_id=usage.run_id)
    begin_run(json.loads(json.dumps(state)), run_id=usage.run_id)
    assert [record["request_id"] for record in records] == identities
    assert original["_token_requests"][0]["workflow_run_id"] == "paused"


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", [LOOP_AGENT_SCOPE, REMOTE_WORKER_SCOPE])
async def test_live_collectors_survive_more_than_64_runs(
    pricing, token_usage_db, scope
):
    """高并发下活采集器仍与后续取得的结算句柄共享同一账本。"""
    state = {}
    original = begin_run(state, run_id="active", session_id="session")
    original.collect(_event("agent"), scope=scope, agent_id="worker")
    others = [begin_run({}, run_id=f"other-{index}") for index in range(65)]
    resumed = begin_run(state, run_id="active")
    original.collect(_event("agent", 2), scope=scope, agent_id="worker")
    result = await resumed.finalize()

    assert len(others) == 65
    assert result.fully_persisted
    assert result.summary.total.input_tokens == 3000
    _assert_persisted(token_usage_db, "active", multiplier=3, rows=2)


@pytest.mark.asyncio
async def test_unused_registry_entries_can_be_collected(pricing, token_usage_db):
    """无活句柄时不滞留内存账本，后续仍可从会话快照完整恢复。"""
    from billing.usage import staging

    state = {}
    usage = begin_run(state, run_id="paused")
    usage.collect(_event("agent"), scope=LOOP_AGENT_SCOPE, agent_id="worker")
    del usage
    gc.collect()
    assert "paused" not in staging._registry

    result = await begin_run(state, run_id="paused", session_id="session").finalize()
    assert result.fully_persisted
    _assert_persisted(token_usage_db, "paused", multiplier=1, rows=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", [LOOP_AGENT_SCOPE, REMOTE_WORKER_SCOPE])
async def test_all_paused_snapshots_survive_restart(pricing, token_usage_db, scope):
    """超过四轮的暂停快照跨进程恢复后，暂停前后用量均结算一次。"""
    state = {}
    for index in range(7):
        usage = begin_run(state, run_id=f"paused-{index}")
        usage.collect(_event(f"agent-{index}"), scope=scope, agent_id="worker")
    state = json.loads(json.dumps(state))
    reset_usage_registry()

    for index in range(7):
        run_id = f"paused-{index}"
        usage = begin_run(state, run_id=run_id, session_id="session")
        usage.collect(_event(f"agent-{index}", 2), scope=scope, agent_id="worker")
        result = await usage.finalize()
        assert result.fully_persisted
        _assert_persisted(token_usage_db, run_id, multiplier=3, rows=2)


@pytest.mark.asyncio
async def test_settled_snapshot_cleanup_keeps_earlier_pause(pricing, token_usage_db):
    """后续轮次残留快照回流时只清已结算分组，不误删早期暂停用量。"""
    state = {}
    begin_run(state, run_id="paused").collect(
        _event("paused-agent"), scope=LOOP_AGENT_SCOPE, agent_id="worker"
    )
    for index in range(5):
        run_id = f"later-{index}"
        usage = begin_run(state, run_id=run_id, session_id="session")
        usage.collect(_event(f"later-agent-{index}"), scope=LOOP_AGENT_SCOPE)
        stale = copy.deepcopy(state)
        await usage.finalize()
        state.update(stale)
    begin_run(state, run_id="new")
    assert set(state[USAGE_SESSION_KEY]) == {"paused", "new"}
    reset_usage_registry()

    usage = begin_run(state, run_id="paused", session_id="session")
    usage.collect(_event("paused-agent", 2), scope=LOOP_AGENT_SCOPE, agent_id="worker")
    await usage.finalize()
    _assert_persisted(token_usage_db, "paused", multiplier=3, rows=2)


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", [LOOP_AGENT_SCOPE, REMOTE_WORKER_SCOPE])
async def test_legacy_foreign_pause_is_migrated_and_billed(
    pricing, token_usage_db, scope
):
    """旧暂存里的其它暂停 run 按原归属迁移，重启续跑后不漏计、不串账。"""
    state = {
        "_token_requests": [
            _legacy_record("paused-a", "agent-a", scope),
            _legacy_record("paused-b", "agent-b", scope),
            _legacy_record("settled", "settled-agent", scope),
        ],
        "_token_request_errors": {"worker": True},
        "_token_settled_runs": ["settled"],
    }
    usage = begin_run(state, run_id="paused-a", session_id="session")
    assert set(state[USAGE_SESSION_KEY]) == {"paused-a", "paused-b"}
    first = await usage.finalize()
    assert first.summary.total.input_tokens == 1000
    state = json.loads(json.dumps(state))
    reset_usage_registry()

    usage = begin_run(state, run_id="paused-b", session_id="session")
    usage.collect(_event("agent-b"), scope=scope, agent_id="worker")
    result = await usage.finalize()
    assert result.fully_persisted
    assert result.summary.total.input_tokens == 2000
    assert result.summary.total.cost == pytest.approx(0.0024)
    with token_usage_db.get_engine().begin() as connection:
        rows = connection.execute(
            text(
                "SELECT workflow_run_id, SUM(input_tokens), COUNT(*) "
                "FROM token_usage_log GROUP BY workflow_run_id ORDER BY workflow_run_id"
            )
        ).all()
    assert rows == [("paused-a", 1000, 1), ("paused-b", 2000, 2)]
