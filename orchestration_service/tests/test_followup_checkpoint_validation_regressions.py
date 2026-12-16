# coding=utf-8
"""follow-up 与 checkpoint/计划校验边界的回归测试（问题 #2 / #6 防复发）。

覆盖两个曾被 review 确认、现已修复的缺陷的**期望行为**：

问题 #2（checkpoint schema 拒绝合成步骤 → 整轮语义 checkpoint 静默丢失）：
- ``expand_plan_follow_ups``/``build_followup_plan_step`` 会把带 ``synthetic``
  标记的合成步骤写入 ``session_state['task_toolkit_state']['plan_steps']``，
  执行后 ``_materialize_follow_up_instruction`` 还会追加 ``instruction`` 键；
- 修复：``TaskPlanStepCheckpointV1``（utils/workflow_checkpoint.py）把这两个
  系统键纳入 allowlist——否则 ``extra="forbid"`` 下 ``capture_semantic_state``
  抛 ValidationError，被 ``agno_monkey_patch.patched_checkpoint`` 吞成 warning
  （payload=None → 不写 checkpoint 行），整个 run 的全部计划状态（普通步骤、
  step_results）一起丢 checkpoint，fork/继续恢复不可用。

问题 #6（合成步骤回显被会话白名单校验拒绝 → scoped-route 会话计划更新死锁）：
- 计划展开用 ``_resolve_followup_agent``（白名单优先、回源 agent_store +
  可见性复核）解析后置员工 B，因此"可见但未路由"的 B 也能合法展开成
  ``followup::{X}`` 合成步骤；
- 修复：``_validate_plan_steps`` 对 follow-up 合成步骤的候选解析与展开/执行
  同源（回源注册表 + 可见性复核）。此前只查 ``_session_agents`` 白名单，
  LLM 按"回传完整快照"契约回显含 ``followup::{X}``（candidate=[B]）的快照时
  整批被拒"没有任何可用的 Agent"且无自愈出口，后续计划更新死锁。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import asyncio
from types import SimpleNamespace

import pytest

from digital_worker import FOLLOWUP_STEP_ID_PREFIX, is_followup_step
from digital_worker.followup import build_followup_plan_step
from schema.agent_info import AgentInfo
from schema.result import NodeResult
from tools.task_tools import TaskToolkit
from utils.workflow_checkpoint import capture_semantic_state


# ── 共用脚手架（与 test_task_followup_expansion.py 同款模式）──


class _FakeStore:
    """async ``get`` 的注册表替身（与 InMemoryAgentStore 接口对齐）。"""

    def __init__(self, agents: dict[str, AgentInfo]) -> None:
        self._agents = agents

    async def get(self, agent_id: str) -> AgentInfo | None:
        return self._agents.get(agent_id)


class _StubbedToolkit(TaskToolkit):
    """把远程执行打桩为确定性成功，不出网。"""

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
        yield NodeResult(
            node_id=node_id,
            agent_id=agent.agent_id,
            status="SUCCESS",
            payload={"content": content},
        )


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


def _step(
    step_id: str,
    candidates: list[str],
    status: str = "pending",
    depends_on: list[str] | None = None,
) -> dict:
    return {
        "step_id": step_id,
        "description": f"{step_id} 任务",
        "candidate_agent_ids": candidates,
        "status": status,
        "depends_on": depends_on or [],
    }


async def _drive_update(toolkit, session_state, steps, goal="目标"):
    texts = []
    async for item in toolkit.task_update_plan_tool(
        steps=steps, goal=goal, run_context=_run_context(session_state)
    ):
        if isinstance(item, str):
            texts.append(item)
    return texts


async def _drive_execute(toolkit, session_state, step_id, instruction="按步骤执行"):
    texts = []
    async for item in toolkit.task_execute_tool(
        step_id=step_id, instruction=instruction, run_context=_run_context(session_state)
    ):
        if isinstance(item, str):
            texts.append(item)
    return texts


def _plan(toolkit, session_state):
    return session_state.setdefault("task_toolkit_state", {})["plan_steps"]


# ── 问题 #2：checkpoint schema 拒绝 follow-up 合成步骤 ──


def _toolkit_state_with_synthetic() -> dict:
    """构造一份与生产完全同形的 task_toolkit_state（含合成步骤）。

    合成步骤直接取 ``build_followup_plan_step`` 的真实产物（带 ``synthetic``
    标记），并模拟执行后 ``_materialize_follow_up_instruction`` 回写的
    ``instruction`` 键——两个键正是 ``TaskPlanStepCheckpointV1``
    （extra="forbid"）未声明的字段。
    """
    predecessor = {
        "step_id": "step_a",
        "description": "step_a 任务",
        "candidate_agent_ids": ["a"],
        "agent_id": "a",
        "status": "succeeded",
        "depends_on": [],
    }
    worker = AgentInfo.model_validate(_agent("b"))
    synthetic = build_followup_plan_step(predecessor, worker)
    synthetic["status"] = "succeeded"
    synthetic["instruction"] = "[历史上下文]\nA 终稿\n\n[当前任务]\n" + synthetic["description"]
    return {
        "trace_id": "trace_1",
        "request_trace_id": "trace_1",
        "plan_id": "plan_1",
        "plan_goal": "把调研报告翻译成英文",
        "plan_steps": [predecessor, synthetic],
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


def test_capture_semantic_state_accepts_followup_synthetic_step():
    """checkpoint 捕获必须能容纳 follow-up 合成步骤，而不是整批抛错。"""
    state = _toolkit_state_with_synthetic()
    payload = capture_semantic_state({"task_toolkit_state": state})
    steps = payload.task_toolkit_state.plan_steps
    assert [s.step_id for s in steps] == ["step_a", FOLLOWUP_STEP_ID_PREFIX + "step_a"]
    # 普通步骤与其执行结果不受合成步骤污染，完整保留
    assert steps[0].status == "succeeded"
    assert payload.task_toolkit_state.step_results["step_a"].result_text == "A 终稿"


def test_capture_semantic_state_after_real_followup_execution():
    """经真实工具路径产出的计划快照（A→B 均成功）必须可通过 checkpoint 捕获。"""
    toolkit = _StubbedToolkit(_FakeStore({}), {"a": "A 的完整终稿内容"})
    session_state = _session_state()

    async def scenario():
        await _drive_update(toolkit, session_state, [_step("step_a", ["a"])])
        await _drive_execute(toolkit, session_state, "step_a")
        await _drive_execute(toolkit, session_state, FOLLOWUP_STEP_ID_PREFIX + "step_a")

    asyncio.run(scenario())
    plan = _plan(toolkit, session_state)
    # 前置校验（这部分行为正确且必须成立）：链已展开且双双成功
    followup = next(s for s in plan if is_followup_step(s))
    assert followup["status"] == "succeeded"
    assert "instruction" in followup and followup["synthetic"] == "follow_up"

    # 修复点：这份带 synthetic/instruction 键的 session_state 可通过 checkpoint 捕获
    payload = capture_semantic_state(session_state)
    assert len(payload.task_toolkit_state.plan_steps) == 2
    assert payload.task_toolkit_state.step_results["step_a"].result_text == "A 的完整终稿内容"


# ── 问题 #6：合成步骤回显被白名单候选校验拒绝（计划更新死锁）──


def test_snapshot_echo_of_synthetic_step_with_unrouted_agent_is_accepted():
    """B 可见但未路由（不在本轮白名单）时，含合成步骤的全量快照回显应被接受。"""
    session_state = _session_state()
    # B 从本轮路由白名单移除，但注册表仍可回源且对当前用户可见（public）
    worker_b = AgentInfo.model_validate(session_state["_session_agents"].pop("b"))
    toolkit = _StubbedToolkit(_FakeStore({"b": worker_b}), {})

    async def scenario():
        # 第一轮：展开走回源 → followup::step_a（candidate=[b]）合法物化（现状正确）
        texts1 = await _drive_update(toolkit, session_state, [_step("step_a", ["a"])])
        assert not any("[参数校验失败]" in t for t in texts1)
        plan = _plan(toolkit, session_state)
        followup = next(s for s in plan if is_followup_step(s))
        assert followup["agent_id"] == "b"

        # 第二轮：LLM 按工具契约"传入当前完整的步骤列表快照"回显（含合成步骤）。
        # 修复点：B 不在白名单时校验与展开/执行同源回源注册表，不再整批误拒。
        echo = [
            _step("step_a", ["a"]),
            _step(FOLLOWUP_STEP_ID_PREFIX + "step_a", ["b"]),
        ]
        texts2 = await _drive_update(toolkit, session_state, echo)
        assert not any("[参数校验失败]" in t for t in texts2), texts2
        # 更新落地：链保持恰好一条，且重展开后仍指向 b
        plan = _plan(toolkit, session_state)
        followups = [s for s in plan if is_followup_step(s)]
        assert len(followups) == 1 and followups[0]["agent_id"] == "b"

    asyncio.run(scenario())
