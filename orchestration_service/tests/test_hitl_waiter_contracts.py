"""等待事实与所有权独立于 HITL 用例的契约测试。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from digital_worker.hitl.registry import HitlPollResult
from digital_worker.hitl.waiter import HitlWaitResult, wait_for_hitl_signal


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["resume", "cancel", "timeout", "pending_missing"])
async def test_wait_result_preserves_claim_ownership(kind):
    """pending 消失没有 claim；已领取的三个信号明确携带所有权。"""
    envelope = (
        None if kind == "pending_missing"
        else {"type": kind, "signal_id": "signal", "payload": {"value": 1}, "reason": "reason"}
    )
    registry = SimpleNamespace(
        poll_hitl_signal=AsyncMock(return_value=HitlPollResult(
            signal=envelope, pending_exists=kind != "pending_missing",
        )),
        claim_hitl_signal=AsyncMock(return_value=True),
    )
    results = [item async for item in wait_for_hitl_signal(
        registry=registry, cancel_registry=None, hitl_id="hitl",
        parent_run_id=None, workflow_run_id=None, deadline_at=0,
        sleep=AsyncMock(),
    )]
    assert len(results) == 1
    result = results[0]
    assert isinstance(result, HitlWaitResult)
    # kind 即所有权事实：pending_missing 表示未 claim，其余为已 claim 的 signal 类型
    assert result.kind == kind
    if kind == "resume":
        assert result.payload == {"value": 1}
    if kind == "pending_missing":
        registry.claim_hitl_signal.assert_not_called()


@pytest.mark.asyncio
async def test_claim_network_failure_retries_same_signal():
    """Redis 异常不能把同一信号永久标记为陈旧。"""
    registry = SimpleNamespace(
        poll_hitl_signal=AsyncMock(
            return_value=HitlPollResult(
                signal={"type": "resume", "signal_id": "signal"},
            )
        ),
        claim_hitl_signal=AsyncMock(side_effect=[RedisConnectionError("reset"), True]),
    )
    sleep = AsyncMock()
    results = [item async for item in wait_for_hitl_signal(
        registry=registry, cancel_registry=None, hitl_id="hitl",
        parent_run_id=None, workflow_run_id=None, deadline_at=0,
        sleep=sleep,
    )]
    assert results[0].kind == "resume"
    assert registry.claim_hitl_signal.await_count == 2
    sleep.assert_awaited_once_with(0.5)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "parent_cancelled,workflow_cancelled,reason",
    [
        (True, False, "parent run cancelled"),
        (False, True, "workflow cancelled (cross-process)"),
    ],
)
async def test_external_cancel_enqueues_signal_and_exits_via_claim(
    parent_cancelled, workflow_cancelled, reason,
):
    """取消检测并入主轮询：命中取消标记即投递 cancel signal，仍经 claim 退出。"""
    envelope = {"type": "cancel", "signal_id": "signal", "reason": reason}
    registry = SimpleNamespace(
        poll_hitl_signal=AsyncMock(
            side_effect=[HitlPollResult(), HitlPollResult(signal=envelope)],
        ),
        is_workflow_cancelled=AsyncMock(return_value=workflow_cancelled),
        enqueue_hitl_signal=AsyncMock(return_value="ok"),
        claim_hitl_signal=AsyncMock(return_value=True),
        refresh_pending_ttl=AsyncMock(return_value=True),
    )
    cancel_registry = SimpleNamespace(
        is_parent_cancelled=AsyncMock(return_value=parent_cancelled),
    )
    sleep = AsyncMock()
    results = [item async for item in wait_for_hitl_signal(
        registry=registry, cancel_registry=cancel_registry, hitl_id="hitl",
        parent_run_id="parent", workflow_run_id="workflow", deadline_at=0,
        sleep=sleep,
    )]
    assert results[-1].kind == "cancel"
    assert results[-1].reason == reason
    registry.enqueue_hitl_signal.assert_awaited_once_with(
        "hitl", signal_type="cancel", reason=reason,
    )
    registry.claim_hitl_signal.assert_awaited_once()
    # 取消入队成功后跳过 sleep，立即重 poll 走 claim 退出
    sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_external_cancel_retries_after_transient_enqueue_failure():
    """enqueue 瞬断返回 unavailable 不丢取消信号：下一轮重试后仍经 claim 退出。"""
    envelope = {
        "type": "cancel", "signal_id": "signal",
        "reason": "workflow cancelled (cross-process)",
    }
    registry = SimpleNamespace(
        poll_hitl_signal=AsyncMock(side_effect=[
            HitlPollResult(), HitlPollResult(), HitlPollResult(signal=envelope),
        ]),
        is_workflow_cancelled=AsyncMock(return_value=True),
        enqueue_hitl_signal=AsyncMock(side_effect=["unavailable", "ok"]),
        claim_hitl_signal=AsyncMock(return_value=True),
        refresh_pending_ttl=AsyncMock(return_value=True),
    )
    cancel_registry = SimpleNamespace(
        is_parent_cancelled=AsyncMock(return_value=False),
    )
    sleep = AsyncMock()
    results = [item async for item in wait_for_hitl_signal(
        registry=registry, cancel_registry=cancel_registry, hitl_id="hitl",
        parent_run_id="parent", workflow_run_id="workflow", deadline_at=0,
        sleep=sleep,
    )]
    assert results[-1].kind == "cancel"
    assert registry.enqueue_hitl_signal.await_count == 2
    # "unavailable" 那一轮落入常规 sleep；重试 "ok" 后立即重 poll
    assert sleep.await_count == 1


@pytest.mark.asyncio
async def test_external_cancel_noop_does_not_spin_without_sleep():
    """pending 已 consumed 时 enqueue 持续 noop_cancel，必须按常规节奏 sleep。"""
    envelope = {
        "type": "cancel", "signal_id": "signal",
        "reason": "workflow cancelled (cross-process)",
    }
    registry = SimpleNamespace(
        poll_hitl_signal=AsyncMock(side_effect=[
            HitlPollResult(), HitlPollResult(), HitlPollResult(signal=envelope),
        ]),
        is_workflow_cancelled=AsyncMock(return_value=True),
        enqueue_hitl_signal=AsyncMock(return_value="noop_cancel"),
        claim_hitl_signal=AsyncMock(return_value=True),
        refresh_pending_ttl=AsyncMock(return_value=True),
    )
    cancel_registry = SimpleNamespace(
        is_parent_cancelled=AsyncMock(return_value=False),
    )
    sleep = AsyncMock()
    results = [item async for item in wait_for_hitl_signal(
        registry=registry, cancel_registry=cancel_registry, hitl_id="hitl",
        parent_run_id="parent", workflow_run_id="workflow", deadline_at=0,
        sleep=sleep,
    )]
    assert results[-1].kind == "cancel"
    # 两轮 "noop_cancel" 各自照常 sleep，不零 sleep 热自旋
    assert sleep.await_count == 2
    assert registry.enqueue_hitl_signal.await_count == 2


@pytest.mark.asyncio
async def test_observed_resume_wins_over_late_cancel_flag():
    """resume 已被本轮 poll 观察到时不再先查取消：首个可观察 signal 胜出。"""
    envelope = {
        "type": "resume", "signal_id": "signal",
        "payload": {"user_inputs": []},
    }
    registry = SimpleNamespace(
        poll_hitl_signal=AsyncMock(return_value=HitlPollResult(signal=envelope)),
        is_workflow_cancelled=AsyncMock(return_value=True),
        enqueue_hitl_signal=AsyncMock(return_value="ok"),
        claim_hitl_signal=AsyncMock(return_value=True),
        refresh_pending_ttl=AsyncMock(return_value=True),
    )
    cancel_registry = SimpleNamespace(
        is_parent_cancelled=AsyncMock(return_value=False),
    )
    results = [item async for item in wait_for_hitl_signal(
        registry=registry, cancel_registry=cancel_registry, hitl_id="hitl",
        parent_run_id="parent", workflow_run_id="workflow", deadline_at=0,
        sleep=AsyncMock(),
    )]
    assert results[-1].kind == "resume"
    assert results[-1].payload == {"user_inputs": []}
    # 取消检测位于 pending 仍在等待的分支，不参与已观察 signal 的仲裁
    registry.enqueue_hitl_signal.assert_not_awaited()
    registry.is_workflow_cancelled.assert_not_awaited()


@pytest.mark.asyncio
async def test_pending_missing_exits_without_extra_round_trip():
    """pending 消失由轮询结果直接给出，等待协程不再单独发 EXISTS。"""
    registry = SimpleNamespace(
        poll_hitl_signal=AsyncMock(return_value=HitlPollResult(pending_exists=False)),
        claim_hitl_signal=AsyncMock(return_value=True),
    )
    sleep = AsyncMock()
    results = [item async for item in wait_for_hitl_signal(
        registry=registry, cancel_registry=None, hitl_id="hitl",
        parent_run_id="parent", workflow_run_id=None, deadline_at=0,
        sleep=sleep,
    )]
    assert [result.kind for result in results] == ["pending_missing"]
    assert registry.poll_hitl_signal.await_count == 1
    registry.claim_hitl_signal.assert_not_called()
    # 命中缺失立即退出，不进入取消检测/心跳分支
    sleep.assert_not_awaited()
