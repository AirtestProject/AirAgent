# coding=utf-8
"""数字员工可执行性统一判定的单元测试。

覆盖 tasks.md 1.4 / 1.5（阶段一）：四种不可用面（NOT_FOUND / NOT_ENABLED /
NOT_DIGITAL_WORKER / NOT_VISIBLE）与可执行面，并回归 follow-up 复用后的行为
（提示文案与判定结果逐字不变）。
"""

import asyncio

from digital_worker.availability import (
    WorkerUnavailableReason,
    check_worker_availability,
    normalize_worker_agent,
)
from digital_worker.followup import resolve_follow_up_worker
from schema.agent_info import AgentInfo, AgentProto


def _worker(
    agent_id: str,
    *,
    follow_up_worker_id: str | None = None,
    status: str = "ENABLED",
    proto: AgentProto = AgentProto.AGNO,
    visible_scope: list[str] | None = None,
) -> AgentInfo:
    return AgentInfo(
        agent_id=agent_id,
        name=agent_id,
        description=f"{agent_id} 描述",
        version="1.0",
        proto=proto,
        endpoint=f"http://example/{agent_id}",
        visible_scope=visible_scope or ["public"],
        status=status,
        follow_up_worker_id=follow_up_worker_id,
    )


def _lookup(registry: dict[str, AgentInfo]):
    async def lookup(agent_id: str) -> AgentInfo | None:
        return registry.get(agent_id)

    return lookup


# ── 归一化 ──


def test_normalize_accepts_agent_info_and_internal_state_dict():
    worker = _worker("a")
    assert normalize_worker_agent(worker) is worker
    restored = normalize_worker_agent(worker.to_internal_state())
    assert restored is not None
    assert restored.agent_id == "a"


def test_normalize_dirty_values_return_none():
    assert normalize_worker_agent(None) is None
    assert normalize_worker_agent("a") is None
    assert normalize_worker_agent({"agent_id": "a"}) is None  # 缺必填字段
    assert normalize_worker_agent(123) is None


# ── 四种不可用面 ──


def test_not_found():
    availability = check_worker_availability(None)
    assert availability.reason == WorkerUnavailableReason.NOT_FOUND
    assert availability.available is False
    assert "未在注册中心找到该数字员工" in availability.detail


def test_not_enabled():
    for status in ("DISABLED", "DEPRECATED"):
        availability = check_worker_availability(_worker("a", status=status))
        assert availability.reason == WorkerUnavailableReason.NOT_ENABLED, status
        assert f"当前状态为 {status}，未上线" in availability.detail


def test_not_digital_worker():
    availability = check_worker_availability(_worker("a", proto=AgentProto.LOCAL))
    assert availability.reason == WorkerUnavailableReason.NOT_DIGITAL_WORKER
    assert availability.detail


def test_not_visible_project_and_user_scope():
    worker = _worker("a", visible_scope=["other-project"])
    availability = check_worker_availability(
        worker, project="proj", user_identifier="u@x.com"
    )
    assert availability.reason == WorkerUnavailableReason.NOT_VISIBLE
    assert "不在当前用户的可见范围内" in availability.detail

    # 用户维度越界：项目名不参与可见性匹配时也不放行
    worker = _worker("a", visible_scope=["who@x.com"])
    availability = check_worker_availability(
        worker, project="proj", user_identifier="u@x.com"
    )
    assert availability.reason == WorkerUnavailableReason.NOT_VISIBLE


def test_available_when_all_checks_pass():
    availability = check_worker_availability(_worker("a"))
    assert availability.available is True
    assert availability.reason is None
    assert availability.detail == ""

    # public 可见范围内项目/用户无关
    assert check_worker_availability(_worker("a"), project="p", user_identifier="u@x.com").available
    # 项目命中或邮箱命中（大小写不敏感）均视为可见
    assert check_worker_availability(
        _worker("a", visible_scope=["proj"]), project="proj", user_identifier="u@x.com"
    ).available
    assert check_worker_availability(
        _worker("a", visible_scope=["U@X.COM"]), project="proj", user_identifier="u@x.com"
    ).available


def test_check_order_status_before_proto():
    """状态先于 proto 判定（与既有 follow-up 判定顺序一致）。"""
    availability = check_worker_availability(
        _worker("a", status="DISABLED", proto=AgentProto.LOCAL)
    )
    assert availability.reason == WorkerUnavailableReason.NOT_ENABLED


# ── follow-up 复用后的行为回归（判定与文案） ──


def test_followup_unavailable_notice_text_unchanged():
    """复用统一判定后，follow-up 的三条既有提示文案逐字不变。"""
    cases = [
        (
            _worker("a", follow_up_worker_id="ghost"),
            {},
            "未在注册中心找到该数字员工（不存在或已下线）",
        ),
        (
            _worker("a", follow_up_worker_id="b"),
            {"b": _worker("b", status="DISABLED")},
            "当前状态为 DISABLED，未上线",
        ),
        (
            _worker("a", follow_up_worker_id="b"),
            {"b": _worker("b", proto=AgentProto.LOCAL)},
            "不是可串跑的数字员工类型",
        ),
    ]
    for predecessor, registry, reason in cases:
        resolution = asyncio.run(
            resolve_follow_up_worker(predecessor, _lookup(registry))
        )
        assert resolution.status == "unavailable"
        assert resolution.notice == (
            f"[提示] 数字员工 {predecessor.follow_up_worker_id} 不可用（{reason}），"
            "已跳过后置串跑，本次任务不受影响。"
        )


def test_followup_visibility_notice_text_unchanged():
    resolution = asyncio.run(
        resolve_follow_up_worker(
            _worker("a", follow_up_worker_id="b"),
            _lookup({"b": _worker("b", visible_scope=["other"])}),
            project="proj",
            user_identifier="u@x.com",
        )
    )
    assert resolution.status == "unavailable"
    assert "不在当前用户的可见范围内" in resolution.notice


def test_followup_available_path_unchanged():
    registry = {"a": _worker("a", follow_up_worker_id="b"), "b": _worker("b")}
    resolution = asyncio.run(resolve_follow_up_worker(registry["a"], _lookup(registry)))
    assert resolution.status == "available"
    assert resolution.worker is registry["b"]
