"""线上旧 claim 误取消事故的离线复现与修复验收条件。"""

import pytest_asyncio

from manual.reproduce_hitl_owner_lost import run_reproduction


@pytest_asyncio.fixture
async def incident():
    """运行真实 HITL 控制链，返回离线事故证据。"""
    return await run_reproduction()


def test_reproduction_reaches_remote_404_and_unexpired_wait(incident):
    """确认错误来自真实 HTTP mock，且新等待未到 deadline、旧续租已停止。"""
    assert incident["remote_requests"] == [{
        "method": "POST",
        "path": "/teams/requirement-collection-team/runs/old-remote-run/continue",
        "status": 404,
        "authenticated": True,
    }]
    assert incident["old_after_404"]["heartbeat_active"] is False
    assert incident["before_lease_expiry"]["cancelled"] is False
    assert incident["new_before_reap"]["signal_state"] == "waiting"
    assert incident["reap_at"] < incident["new_before_reap"]["deadline_at"]


def test_failed_old_claim_must_not_cancel_current_hitl_wait(incident):
    """修复验收：历史调用失败不能在其租约到期后取消当前正常等待。"""
    assert incident["old_after_404"]["pending_exists"] is False
    assert incident["cancellations"] == [], (
        "用户等待未超时，却被历史 claim 的 owner_lost 连带取消："
        f"{incident['cancellations']}"
    )
    assert incident["workflow_status"] == "running"
    assert incident["new_terminal_status"] is None
