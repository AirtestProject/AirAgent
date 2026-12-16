# coding=utf-8
"""编排途径 follow-up 计划展开的工具级测试（tasks 2.6）。

经真实的 ``task_update_plan_tool`` / ``task_execute_tool`` 路径验证：
- 展开幂等（多次计划更新收敛）、孤儿清理、LLM 篡改/删除合成步骤自愈；
- 同一员工多步骤各挂各的、下游依赖改挂串行、后置不可用未展开时不改挂；
- 恢复重入（携带合成步骤的 toolkit_state）不丢失、不重复展开；
- 合成步骤准入：仅前置 succeeded 才执行（failed/timeout/cancelled 拒绝且不改状态）；
- B 的 instruction 按既有跨员工 ``[历史上下文]`` 模式物化（含 A 完整终稿、覆盖
  LLM 传入文本）；retry B 不产生第二条链。

沿用 ``test_task_plan_tools.py`` 的 SimpleNamespace 假 run_context 模式；远程执行以
``_run_native_agent_stream`` 覆写打桩，不出网。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import asyncio
from types import SimpleNamespace

import pytest

from digital_worker import FOLLOWUP_STEP_ID_PREFIX, is_followup_step
from schema.agent_info import AgentInfo
from schema.result import NodeResult
from tools.task_tools import TaskToolkit


class _FakeStore:
    """async ``get`` 的注册表替身（与 InMemoryAgentStore 接口对齐）。"""

    def __init__(self, agents: dict[str, AgentInfo]) -> None:
        self._agents = agents

    async def get(self, agent_id: str) -> AgentInfo | None:
        return self._agents.get(agent_id)


class _StubbedToolkit(TaskToolkit):
    """把远程执行打桩为确定性成功/失败终态，捕获实际下发的 instruction。"""

    def __init__(self, store, results: dict[str, str]) -> None:
        super().__init__(agent_store=store)
        self.captured: list[tuple[str, str]] = []
        self._results = results

    async def _run_native_agent_stream(
        self,
        *,
        agent: AgentInfo,
        node_id: str,
        instruction: str,
        task_context,
        run_context,
        followup_step=False,
    ):
        self.captured.append((agent.agent_id, instruction))
        content = self._results.get(agent.agent_id, f"{agent.agent_id} 的终稿")
        yield NodeResult(node_id=node_id, agent_id=agent.agent_id, status="SUCCESS", payload={"content": content})


def _agent(agent_id: str, *, follow_up: str | None = None) -> dict:
    return AgentInfo(
        agent_id=agent_id,
        name=agent_id,
        description=f"{agent_id} 描述",
        version="1.0",
        endpoint=f"http://example/{agent_id}",
        visible_scope=["public"],
        follow_up_worker_id=follow_up,
    ).to_internal_state()


def _session_state() -> dict:
    return {
        "request_trace_id": "trace_1",
        "trace_id": "trace_1",
        "_project": "proj",
        "_user_email": "u@x.com",
        "_session_agents": {
            "a": _agent("a", follow_up="b"),
            "b": _agent("b"),
            "c": _agent("c"),
        },
    }


def _run_context(session_state: dict) -> SimpleNamespace:
    return SimpleNamespace(
        run_id="run_1",
        session_id="sess_1",
        user_id="u1",
        session_state=session_state,
    )


def _step(step_id: str, candidates: list[str], status: str = "pending", depends_on: list[str] | None = None) -> dict:
    return {
        "step_id": step_id,
        "description": f"{step_id} 任务",
        "candidate_agent_ids": candidates,
        "status": status,
        "depends_on": depends_on or [],
    }


async def _drive_update(toolkit, session_state, steps, goal="目标"):
    texts = []
    async for item in toolkit.task_update_plan_tool(steps=steps, goal=goal, run_context=_run_context(session_state)):
        if isinstance(item, str):
            texts.append(item)
    return texts


async def _drive_execute(toolkit, session_state, step_id, instruction="按步骤执行"):
    texts = []
    async for item in toolkit.task_execute_tool(step_id=step_id, instruction=instruction, run_context=_run_context(session_state)):
        if isinstance(item, str):
            texts.append(item)
    return texts


def _plan(toolkit, session_state):
    return session_state.setdefault("task_toolkit_state", {})["plan_steps"]


def test_followup_outside_explicit_worker_list_executes_from_registry():
    """显式选择 A/C 时，可见的后置 B 应从注册表解析并实际执行。"""
    session_state = _session_state()
    worker_b = AgentInfo.model_validate(session_state["_session_agents"].pop("b"))
    toolkit = _StubbedToolkit(_FakeStore({"b": worker_b}), {})

    async def scenario():
        await _drive_update(toolkit, session_state, [
            _step("step_a", ["a"]), _step("step_c", ["c"]),
        ])
        await _drive_execute(toolkit, session_state, "step_a")
        await _drive_execute(toolkit, session_state, "followup::step_a")

    asyncio.run(scenario())
    assert [agent_id for agent_id, _ in toolkit.captured] == ["a", "b"]
    followup = next(s for s in _plan(toolkit, session_state) if is_followup_step(s))
    assert followup["status"] == "succeeded"


@pytest.mark.parametrize("change", ["unavailable", "configuration_removed"])
def test_reexpansion_restores_downstream_dependency_when_followup_disappears(change):
    """后置下线或取消配置后，旧快照中的依赖应恢复到仍存在的前置步骤。"""
    session_state = _session_state()
    toolkit = _StubbedToolkit(_FakeStore({}), {})

    async def scenario():
        await _drive_update(toolkit, session_state, [
            _step("step_a", ["a"]),
            _step("step_c", ["c"], depends_on=["step_a"]),
        ])
        assert _plan(toolkit, session_state)[-1]["depends_on"] == ["followup::step_a"]
        if change == "unavailable":
            session_state["_session_agents"].pop("b")
        else:
            session_state["_session_agents"]["a"]["follow_up_worker_id"] = None
        await _drive_update(toolkit, session_state, [
            _step("step_a", ["a"]),
            _step("step_c", ["c"], depends_on=["followup::step_a"]),
        ])

    asyncio.run(scenario())
    plan = _plan(toolkit, session_state)
    assert [s["step_id"] for s in plan] == ["step_a", "step_c"]
    assert plan[-1]["depends_on"] == ["step_a"]


# ── 展开与计划写入集成 ──


def test_expansion_on_plan_write_and_idempotent_across_updates():
    """写入计划后自动展开 followup::step_a；多次更新收敛，不重复不丢失。"""
    toolkit = _StubbedToolkit(_FakeStore({}), {})
    session_state = _session_state()

    asyncio.run(_drive_update(toolkit, session_state, [_step("step_a", ["a"])]))
    plan = _plan(toolkit, session_state)
    assert [s["step_id"] for s in plan] == ["step_a", FOLLOWUP_STEP_ID_PREFIX + "step_a"]

    # 第二次更新（增删其他步骤、按契约回传快照——含合成步骤引用）：仍恰好一条链
    asyncio.run(
        _drive_update(
            toolkit,
            session_state,
            [
                _step("step_a", ["a"]),
                _step("step_c", ["c"], depends_on=[FOLLOWUP_STEP_ID_PREFIX + "step_a"]),
            ],
        )
    )
    plan = _plan(toolkit, session_state)
    followups = [s for s in plan if is_followup_step(s)]
    assert len(followups) == 1
    assert followups[0]["agent_id"] == "b"
    assert next(s for s in plan if s["step_id"] == "step_c")["depends_on"] == [
        FOLLOWUP_STEP_ID_PREFIX + "step_a"
    ]


def test_downstream_rehang_and_unavailable_keeps_dependency():
    """展开成功时下游改挂 followup；后置不可用未展开时下游维持依赖前置。"""
    # 可用：C 依赖 A → 改挂 followup::step_a
    toolkit = _StubbedToolkit(_FakeStore({}), {})
    session_state = _session_state()
    asyncio.run(
        _drive_update(
            toolkit,
            session_state,
            [_step("step_a", ["a"]), _step("step_c", ["c"], depends_on=["step_a"])],
        )
    )
    plan = _plan(toolkit, session_state)
    assert [s["step_id"] for s in plan] == ["step_a", FOLLOWUP_STEP_ID_PREFIX + "step_a", "step_c"]
    assert next(s for s in plan if s["step_id"] == "step_c")["depends_on"] == [
        FOLLOWUP_STEP_ID_PREFIX + "step_a"
    ]

    # 不可用（b 从注册表下线且不可回源）：不展开、下游维持依赖 A、返回用户提示
    store = _FakeStore({"a": AgentInfo.model_validate(_agent("a", follow_up="b")), "c": AgentInfo.model_validate(_agent("c"))})
    toolkit2 = _StubbedToolkit(store, {})
    session_state2 = _session_state()
    # 会话白名单移除 b：可见性回源 store 也查不到 → unavailable 提示
    session_state2["_session_agents"].pop("b")
    texts = asyncio.run(
        _drive_update(
            toolkit2,
            session_state2,
            [_step("step_a", ["a"]), _step("step_c", ["c"], depends_on=["step_a"])],
        )
    )
    plan2 = _plan(toolkit2, session_state2)
    assert not any(is_followup_step(s) for s in plan2)
    assert next(s for s in plan2 if s["step_id"] == "step_c")["depends_on"] == ["step_a"]
    assert any("[提示]" in t and "不可用" in t for t in texts)


def test_orphan_cleanup_and_llm_deletion_self_heal():
    """删除 A 步骤后合成步骤作为孤儿被清理；删除合成步骤本身由重展开恢复。"""
    toolkit = _StubbedToolkit(_FakeStore({}), {})
    session_state = _session_state()
    asyncio.run(_drive_update(toolkit, session_state, [_step("step_a", ["a"])]))

    # LLM 删除合成步骤（只回传 A）：重展开恢复
    asyncio.run(_drive_update(toolkit, session_state, [_step("step_a", ["a"])]))
    plan = _plan(toolkit, session_state)
    assert [s["step_id"] for s in plan] == ["step_a", FOLLOWUP_STEP_ID_PREFIX + "step_a"]

    # LLM 删除 A 步骤：合成步骤一并清理
    asyncio.run(_drive_update(toolkit, session_state, [_step("step_c", ["c"])]))
    plan = _plan(toolkit, session_state)
    assert [s["step_id"] for s in plan] == ["step_c"]


def test_llm_status_override_on_synthetics_ignored():
    """LLM 在快照中回传同 id 合成步骤并试图重置状态：旧状态权威，不被篡改。"""
    toolkit = _StubbedToolkit(_FakeStore({}), {})
    session_state = _session_state()
    asyncio.run(_drive_update(toolkit, session_state, [_step("step_a", ["a"])]))
    follow = _plan(toolkit, session_state)[1]
    follow["status"] = "failed"
    follow["instruction"] = "[历史上下文]\nA\n\n[当前任务]\n旧物化"

    # LLM 回传一个"同 id 普通步骤"（仅允许字段，candidates 篡改）：状态流转合法
    # 保持 failed，但 agent 指向与内容被重展开恢复为系统物化版本。
    texts = asyncio.run(
        _drive_update(
            toolkit,
            session_state,
            [
                _step("step_a", ["a"]),
                _step(FOLLOWUP_STEP_ID_PREFIX + "step_a", ["c"], status="failed"),
            ],
        )
    )
    assert not any("[参数校验失败]" in t for t in texts)
    follow = next(s for s in _plan(toolkit, session_state) if is_followup_step(s))
    assert follow["agent_id"] == "b"  # 篡改 candidates 无效
    assert follow["status"] == "failed"  # 旧权威状态保留
    assert follow["instruction"].startswith("[历史上下文]")


def test_multi_steps_same_agent_each_get_own_followup():
    """同一员工多步骤各挂各的。"""
    toolkit = _StubbedToolkit(_FakeStore({}), {})
    session_state = _session_state()
    asyncio.run(_drive_update(toolkit, session_state, [_step("A1", ["a"]), _step("A2", ["a"])]))
    plan = _plan(toolkit, session_state)
    assert [s["step_id"] for s in plan] == [
        "A1",
        FOLLOWUP_STEP_ID_PREFIX + "A1",
        "A2",
        FOLLOWUP_STEP_ID_PREFIX + "A2",
    ]


# ── 执行准入与输入物化 ──


def test_synthetics_execute_only_after_predecessor_succeeded():
    """前置 failed/timeout/cancelled 时合成步骤拒绝执行且不改自身状态。"""
    toolkit = _StubbedToolkit(_FakeStore({}), {})
    session_state = _session_state()
    asyncio.run(_drive_update(toolkit, session_state, [_step("step_a", ["a"])]))

    for bad_status in ("failed", "timeout", "cancelled", "pending"):
        plan = _plan(toolkit, session_state)
        plan[0]["status"] = bad_status
        texts = asyncio.run(_drive_execute(toolkit, session_state, FOLLOWUP_STEP_ID_PREFIX + "step_a"))
        assert any("[参数校验失败]" in t for t in texts), bad_status
        assert plan[1]["status"] == "pending", bad_status
    assert toolkit.captured == []  # 从未真正执行


def test_followup_instruction_materialized_with_predecessor_final():
    """前置成功后 B 执行：instruction 系统物化（含 A 完整终稿、覆盖 LLM 文本），retry 不产生第二条链。"""
    toolkit = _StubbedToolkit(_FakeStore({}), {"a": "A 的完整终稿内容"})
    session_state = _session_state()
    asyncio.run(_drive_update(toolkit, session_state, [_step("step_a", ["a"])]))

    # A 成功
    asyncio.run(_drive_execute(toolkit, session_state, "step_a"))
    assert toolkit.captured[-1][0] == "a"

    # B 执行：LLM 传的 instruction 被系统物化文本覆盖
    asyncio.run(_drive_execute(toolkit, session_state, FOLLOWUP_STEP_ID_PREFIX + "step_a", instruction="LLM 瞎写的指令"))
    agent_id, instruction = toolkit.captured[-1]
    assert agent_id == "b"
    assert instruction == "[历史上下文]\nA 的完整终稿内容\n\n[当前任务]\n" + next(
        s["description"] for s in _plan(toolkit, session_state) if is_followup_step(s)
    )
    # 物化结果回写计划步骤（持久化可复核）
    follow = next(s for s in _plan(toolkit, session_state) if is_followup_step(s))
    assert follow["instruction"] == instruction

    # B 失败后 retry：以普通步骤重新执行，不产生第二条链
    follow["status"] = "failed"
    asyncio.run(_drive_update(toolkit, session_state, [_step("step_a", ["a"], status="succeeded")]))
    plan = _plan(toolkit, session_state)
    assert sum(1 for s in plan if is_followup_step(s)) == 1
    plan = _plan(toolkit, session_state)
    plan[1]["status"] = "retry"
    asyncio.run(_drive_execute(toolkit, session_state, FOLLOWUP_STEP_ID_PREFIX + "step_a", instruction="x"))
    assert toolkit.captured[-1][0] == "b"
    assert toolkit.captured[-1][1] == instruction  # 重执行仍用系统物化输入


def test_recovery_reentry_keeps_synthetics_without_reexpansion():
    """恢复重入（不经写入钩子的 toolkit_state）：合成步骤保留、计划事件可重放。"""
    session_state = _session_state()
    session_state["task_toolkit_state"] = {
        "request_trace_id": "trace_1",
        "trace_id": "trace_1",
        "plan_id": "plan_9",
        "plan_goal": "目标",
        "plan_steps": [
            {
                "step_id": "step_a",
                "description": "step_a 任务",
                "candidate_agent_ids": ["a"],
                "agent_id": "a",
                "status": "succeeded",
                "depends_on": [],
            },
            {
                "step_id": FOLLOWUP_STEP_ID_PREFIX + "step_a",
                "description": "旧合成描述",
                "candidate_agent_ids": ["b"],
                "agent_id": "b",
                "status": "succeeded",
                "depends_on": ["step_a"],
                "synthetic": "follow_up",
            },
        ],
        "step_results": {
            "step_a": {
                "step_id": "step_a",
                "agent_id": "a",
                "status": "succeeded",
                "result_ref": "step_a",
                "result_summary": "ok",
                "result_text": "A 终稿",
            }
        },
    }
    toolkit = _StubbedToolkit(_FakeStore({}), {})

    replay = TaskToolkit.build_replay_plan_updated_event(session_state)
    assert replay is not None
    assert any(is_followup_step(s) for s in replay.steps)

    # 恢复后 LLM 再次更新计划（回传快照含合成步骤引用）：展开幂等，旧成功态保留
    asyncio.run(
        _drive_update(
            toolkit,
            session_state,
            [_step("step_a", ["a"], status="succeeded")],
        )
    )
    plan = _plan(toolkit, session_state)
    followups = [s for s in plan if is_followup_step(s)]
    assert len(followups) == 1
    assert followups[0]["status"] == "succeeded"
    assert followups[0]["agent_id"] == "b"
