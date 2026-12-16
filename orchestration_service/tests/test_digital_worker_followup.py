# coding=utf-8
"""数字员工后置串跑（follow-up）配置模型与展开辅助的单元测试。

覆盖 tasks.md 1.5：
- ``AgentInfo`` follow_up 字段与 ``to_internal_state`` 序列化。
- ``DigitalWorkerResponse`` → ``to_AgentInfo`` 映射与旧响应兼容（缺省字段）。
- 后置不可用降级：未注册 / DISABLED / proto 非数字员工 / visible_scope 越界，
  以及自引用告警跳过（按"无 follow_up"处理、无用户提示）。
- 单跳语义（A→B、B→C 只展开 B）、合成步骤不再递归展开。
- 计划展开幂等、孤儿清理、多步骤各挂、下游依赖改挂/未展开不改挂、状态继承。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import asyncio
import copy

from digital_worker.followup import (
    SYNTHETIC_FIELD,
    SYNTHETIC_FOLLOW_UP,
    build_followup_instruction,
    expand_plan_follow_ups,
    followup_step_id,
    is_followup_step,
    resolve_follow_up_worker,
)
from schema.agent_info import AgentInfo, AgentProto
from webapi.models import DigitalWorkerResponse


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


def _step(
    step_id: str,
    agent_id: str,
    *,
    status: str = "pending",
    depends_on: list[str] | None = None,
    extra: dict | None = None,
) -> dict:
    step = {
        "step_id": step_id,
        "description": f"{agent_id} 的任务",
        "candidate_agent_ids": [agent_id],
        "agent_id": agent_id,
        "status": status,
        "depends_on": depends_on or [],
    }
    if extra:
        step.update(extra)
    return step


# ── 1.1 / 1.2 配置模型与同步映射 ──


def test_agent_info_internal_state_carries_follow_up_fields():
    """follow_up 字段是普通可序列化字段，需进内部态供执行侧读取。"""
    info = _worker("a", follow_up_worker_id="b")
    state = info.to_internal_state()
    assert state["follow_up_worker_id"] == "b"
    assert state["follow_up_trigger"] == "completed"
    restored = AgentInfo.model_validate(state)
    assert restored.follow_up_worker_id == "b"


def test_to_agentinfo_maps_follow_up_fields():
    """站点响应携带 follow_up 字段时映射到 AgentInfo。"""
    resp = DigitalWorkerResponse.model_validate(
        {
            "agent_url": "http://example/agents/x",
            "group_name": "g",
            "name": "x",
            "description": "d",
            "scope": ["public"],
            "is_online": True,
            "auth_enabled": False,
            "follow_up_worker_id": "g-y",
            "follow_up_trigger": "always",
        }
    )
    info = resp.to_AgentInfo()
    assert info.follow_up_worker_id == "g-y"
    assert info.follow_up_trigger == "always"


def test_to_agentinfo_old_response_compatible():
    """旧响应（站点未就绪、无 follow_up 字段）：缺省 None/completed，不报错。"""
    resp = DigitalWorkerResponse.model_validate(
        {
            "agent_url": "http://example/agents/x",
            "group_name": "",
            "name": "x",
            "description": "d",
            "scope": ["public"],
            "is_online": True,
            "auth_enabled": False,
        }
    )
    info = resp.to_AgentInfo()
    assert info.follow_up_worker_id is None
    assert info.follow_up_trigger == "completed"


def test_to_agentinfo_dirty_trigger_falls_back_completed():
    """trigger 脏值回落 completed，不让单条脏数据在转换期抛错。"""
    resp = DigitalWorkerResponse.model_validate(
        {
            "agent_url": "http://example/agents/x",
            "group_name": "",
            "name": "x",
            "description": "d",
            "scope": ["public"],
            "is_online": True,
            "auth_enabled": False,
            "follow_up_worker_id": "y",
            "follow_up_trigger": "whatever",
        }
    )
    assert resp.to_AgentInfo().follow_up_trigger == "completed"


# ── 1.4 解析与不可用降级 ──


def test_resolve_none_when_no_follow_up_configured():
    res = asyncio.run(resolve_follow_up_worker(_worker("a"), _lookup({})))
    assert res.status == "none"
    assert res.notice == ""


def test_resolve_available_and_worker_returned():
    reg = {"a": _worker("a", follow_up_worker_id="b"), "b": _worker("b")}
    res = asyncio.run(resolve_follow_up_worker(reg["a"], _lookup(reg)))
    assert res.status == "available"
    assert res.worker is reg["b"]


def test_resolve_self_reference_skipped_as_none():
    """自引用（A→A）：告警并按无 follow_up 处理，不出用户提示。"""
    reg = {"a": _worker("a", follow_up_worker_id="a")}
    res = asyncio.run(resolve_follow_up_worker(reg["a"], _lookup(reg)))
    assert res.status == "none"
    assert res.notice == ""


def test_resolve_unavailable_cases():
    """未注册 / DISABLED / proto 非数字员工 / visible_scope 越界 → unavailable + 提示。"""
    cases = [
        # (说明, 前置配置, 注册表, project, email)
        ("悬空引用", _worker("a", follow_up_worker_id="ghost"), {}, None, None),
        ("禁用", _worker("a", follow_up_worker_id="b"), {"b": _worker("b", status="DISABLED")}, None, None),
        ("废弃", _worker("a", follow_up_worker_id="b"), {"b": _worker("b", status="DEPRECATED")}, None, None),
        ("非数字员工proto", _worker("a", follow_up_worker_id="b"), {"b": _worker("b", proto=AgentProto.LOCAL)}, None, None),
        ("项目越界", _worker("a", follow_up_worker_id="b"), {"b": _worker("b", visible_scope=["other"])}, "proj", "u@x.com"),
        ("用户越界", _worker("a", follow_up_worker_id="b"), {"b": _worker("b", visible_scope=["who@x.com"])}, "proj", "u@x.com"),
    ]
    for label, pred, reg, project, email in cases:
        res = asyncio.run(
            resolve_follow_up_worker(pred, _lookup(reg), project=project, user_identifier=email)
        )
        assert res.status == "unavailable", label
        assert "不可用" in res.notice and "跳过" in res.notice, label
        assert res.worker is None, label


def test_resolve_visible_by_project_or_email():
    """可见性正向：项目命中或邮箱命中（大小写不敏感）均可串跑。"""
    b1 = _worker("b", visible_scope=["proj"])
    res = asyncio.run(
        resolve_follow_up_worker(_worker("a", follow_up_worker_id="b"), _lookup({"b": b1}), project="proj", user_identifier="u@x.com")
    )
    assert res.status == "available"
    b2 = _worker("b", visible_scope=["U@X.COM"])
    res = asyncio.run(
        resolve_follow_up_worker(_worker("a", follow_up_worker_id="b"), _lookup({"b": b2}), project="proj", user_identifier="u@x.com")
    )
    assert res.status == "available"


def test_resolve_always_trigger_stays_available():
    """always 首期按 completed 处理：仍 available（准入由调用方按 completed 执行），不报错。"""
    a = _worker("a", follow_up_worker_id="b")
    a.follow_up_trigger = "always"
    reg = {"a": a, "b": _worker("b")}
    res = asyncio.run(resolve_follow_up_worker(a, _lookup(reg)))
    assert res.status == "available"


# ── 1.4 计划展开：单跳 / 幂等 / 改挂 / 各挂 / 孤儿 / 继承 ──


def test_expand_single_hop_no_recursion():
    """A→B、B→C：计划中只编排 A 时，展开只引入 B，不递归出 C。"""
    reg = {
        "a": _worker("a", follow_up_worker_id="b"),
        "b": _worker("b", follow_up_worker_id="c"),
        "c": _worker("c"),
    }
    steps = [_step("step_a", "a")]
    expanded, notices = asyncio.run(expand_plan_follow_ups(steps, _lookup(reg)))
    ids = [s["step_id"] for s in expanded]
    assert ids == ["step_a", followup_step_id("step_a")]
    follow = expanded[1]
    assert follow["agent_id"] == "b"
    assert follow[SYNTHETIC_FIELD] == SYNTHETIC_FOLLOW_UP
    assert follow["depends_on"] == ["step_a"]
    assert is_followup_step(follow)
    assert notices == []


def test_expand_idempotent_and_orphan_cleanup():
    """对展开结果反复展开收敛不重复；删除前置后孤儿合成步骤被清理。"""
    reg = {
        "a": _worker("a", follow_up_worker_id="b"),
        "b": _worker("b"),
        "x": _worker("x"),
    }
    steps = [_step("step_a", "a"), _step("step_x", "x")]
    once, _ = asyncio.run(expand_plan_follow_ups(steps, _lookup(reg)))
    twice, _ = asyncio.run(expand_plan_follow_ups(copy.deepcopy(once), _lookup(reg)))
    assert [s["step_id"] for s in twice] == [s["step_id"] for s in once]
    # 合成步骤仍只有一个，且字段不漂移
    followups = [s for s in twice if is_followup_step(s)]
    assert len(followups) == 1
    assert followups[0]["depends_on"] == ["step_a"]

    # 模拟 LLM 回传：删除 A 步骤（合成步骤一并被 LLM 丢弃或保留），展开都应收敛为无合成
    without_a = [s for s in once if s["step_id"] != "step_a"]
    cleaned, _ = asyncio.run(expand_plan_follow_ups(without_a, _lookup(reg)))
    assert not any(is_followup_step(s) for s in cleaned)


def test_expand_llm_tampered_synthetics_self_heal():
    """LLM 篡改/删除合成步骤后重展开自愈：篡改 agent_id 的旧合成被重建。"""
    reg = {
        "a": _worker("a", follow_up_worker_id="b"),
        "b": _worker("b"),
        "evil": _worker("evil"),
    }
    steps = [_step("step_a", "a")]
    once, _ = asyncio.run(expand_plan_follow_ups(steps, _lookup(reg)))
    tampered = copy.deepcopy(once)
    tampered[1]["agent_id"] = "evil"
    healed, _ = asyncio.run(expand_plan_follow_ups(tampered, _lookup(reg)))
    assert len(healed) == 2
    assert healed[1]["agent_id"] == "b"
    assert healed[1]["status"] == "pending"


def test_expand_multi_steps_same_agent_each_get_followup():
    """同一员工多步骤各挂各的：followup::A1 与 followup::A2 独立存在。"""
    reg = {
        "a": _worker("a", follow_up_worker_id="b"),
        "b": _worker("b"),
    }
    steps = [_step("A1", "a"), _step("A2", "a")]
    expanded, _ = asyncio.run(expand_plan_follow_ups(steps, _lookup(reg)))
    ids = [s["step_id"] for s in expanded]
    assert ids == ["A1", followup_step_id("A1"), "A2", followup_step_id("A2")]
    assert expanded[1]["depends_on"] == ["A1"]
    assert expanded[3]["depends_on"] == ["A2"]


def test_expand_downstream_rehang_on_success():
    """展开成功后，依赖 A 的下游改挂 followup::A（A→B→下游串行）。"""
    reg = {
        "a": _worker("a", follow_up_worker_id="b"),
        "b": _worker("b"),
        "c": _worker("c"),
    }
    steps = [
        _step("step_a", "a"),
        _step("step_c", "c", depends_on=["step_a"]),
    ]
    expanded, _ = asyncio.run(expand_plan_follow_ups(steps, _lookup(reg)))
    step_c = next(s for s in expanded if s["step_id"] == "step_c")
    assert step_c["depends_on"] == [followup_step_id("step_a")]
    # 二次展开（下游已改挂）不二次改挂
    again, _ = asyncio.run(expand_plan_follow_ups(copy.deepcopy(expanded), _lookup(reg)))
    step_c2 = next(s for s in again if s["step_id"] == "step_c")
    assert step_c2["depends_on"] == [followup_step_id("step_a")]


def test_expand_downstream_kept_when_followup_unavailable():
    """后置不可用未展开：下游维持依赖前置不变，并产出用户可见提示。"""
    reg = {
        "a": _worker("a", follow_up_worker_id="ghost"),
        "c": _worker("c"),
    }
    steps = [
        _step("step_a", "a"),
        _step("step_c", "c", depends_on=["step_a"]),
    ]
    expanded, notices = asyncio.run(expand_plan_follow_ups(steps, _lookup(reg)))
    assert len(notices) == 1 and "ghost" in notices[0]
    assert [s["step_id"] for s in expanded] == ["step_a", "step_c"]
    step_c = next(s for s in expanded if s["step_id"] == "step_c")
    assert step_c["depends_on"] == ["step_a"]


def test_expand_carries_previous_status_and_instruction():
    """重展开继承旧合成步骤的状态与已物化 instruction，不重置执行进度。"""
    reg = {
        "a": _worker("a", follow_up_worker_id="b"),
        "b": _worker("b"),
    }
    steps = [_step("step_a", "a", status="succeeded")]
    once, _ = asyncio.run(expand_plan_follow_ups(steps, _lookup(reg)))
    once[1]["status"] = "failed"
    once[1]["instruction"] = "[历史上下文]\n旧终稿\n\n[当前任务]\n旧任务"
    twice, _ = asyncio.run(expand_plan_follow_ups(copy.deepcopy(once), _lookup(reg)))
    assert twice[1]["status"] == "failed"
    assert twice[1]["instruction"].startswith("[历史上下文]")


def test_build_followup_instruction_matches_existing_pattern():
    """物化格式与既有跨员工 [历史上下文] 注入完全同构。"""
    text = build_followup_instruction("A的完整终稿", "请基于上文归档")
    assert text == "[历史上下文]\nA的完整终稿\n\n[当前任务]\n请基于上文归档"
