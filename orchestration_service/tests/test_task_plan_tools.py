# coding=utf-8
"""TaskToolkit 计划工具的多轮会话与重执行行为测试。

覆盖：
- ``_reset_plan_if_new_request`` 的 request_trace_id 判据：同会话跨轮次保留计划与
  步骤结果、request_trace_id 变化时重置、旧会话 toolkit_state 无该字段时迁移回填。
- ``_validate_status_transitions`` / ``_validate_single_status_transition`` 对
  ``succeeded → retry/pending`` 的放宽（重执行语义），以及仍被拒绝的非法流转。
- ``_validate_same_agent_chains`` 对"重执行既有步骤"的豁免。
- ``task_update_plan_tool`` 两轮端到端：第二轮基于第一轮计划增量调整（重置
  step_3/step_4 为 retry、保留 step_1/step_2 的 succeeded），并验证调整后
  ``task_get_result_tool`` 仍能读取第一轮的执行结果。

沿用 ``test_task_execute_jwt_header.py`` 的 ``SimpleNamespace`` 假 run_context 模式。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import asyncio
from types import SimpleNamespace

from tools.task_tools import TaskToolkit

AGENT_A = "agent_a"
AGENT_B = "agent_b"


def _run_context(session_state: dict, run_id: str = "run_1") -> SimpleNamespace:
    """构造测试用 run_context（沿用 test_task_execute_jwt_header 的 SimpleNamespace 模式）。"""
    return SimpleNamespace(
        run_id=run_id,
        session_id="sess_1",
        user_id="u1",
        session_state=session_state,
    )


def _step(
    step_id: str,
    description: str,
    candidates: list[str],
    status: str = "pending",
    depends_on: list[str] | None = None,
    agent_id: str | None = None,
) -> dict:
    """构造计划步骤字典。

    ``agent_id`` 仅在传入时写入：TaskPlanStepInput（extra="forbid"）不允许 agent_id
    字段，而直接调用 _validate_same_agent_chains 的测试需要它（与 _validate_plan_steps
    解析后的服务端步骤一致）。
    """
    step = {
        "step_id": step_id,
        "description": description,
        "candidate_agent_ids": candidates,
        "status": status,
        "depends_on": depends_on or [],
    }
    if agent_id is not None:
        step["agent_id"] = agent_id
    return step


async def _drive(tool, **kwargs):
    """驱动 async generator 工具，仅返回文本输出（过滤 PlanUpdatedEvent 等事件）。"""
    items = [item async for item in tool(**kwargs)]
    return [item for item in items if isinstance(item, str)]


# ── _reset_plan_if_new_request ──


def test_reset_preserves_plan_and_results_on_same_request_trace_id():
    """同一会话（request_trace_id 不变）跨轮次：即使 run_id 变化，计划与步骤结果都保留。"""
    toolkit = TaskToolkit(agent_store=None)
    session_state = {
        "request_trace_id": "trace_sess",
        "trace_id": "run_1",
        "task_toolkit_state": {
            "request_trace_id": "trace_sess",
            "trace_id": "run_1",
            "plan_id": "plan_1",
            "plan_goal": "目标",
            "plan_steps": [_step("step_1", "s1", [AGENT_A], "succeeded")],
            "step_results": {
                "step_1": {
                    "step_id": "step_1",
                    "agent_id": AGENT_A,
                    "status": "succeeded",
                    "result_ref": "step_1",
                    "result_summary": "ok",
                    "result_text": "结果文本",
                }
            },
        },
    }
    rc = _run_context(session_state, run_id="run_2")  # 新 run_id，同一 request_trace_id
    state = toolkit._reset_plan_if_new_request(rc)
    assert state["plan_id"] == "plan_1"
    assert state["plan_goal"] == "目标"
    assert len(state["plan_steps"]) == 1
    assert state["plan_steps"][0]["status"] == "succeeded"
    assert state["step_results"]["step_1"]["result_text"] == "结果文本"


def test_reset_clears_plan_and_results_on_new_request_trace_id():
    """request_trace_id 明确变化（新请求）：清空计划与步骤结果，生成新 plan_id。"""
    toolkit = TaskToolkit(agent_store=None)
    session_state = {
        "request_trace_id": "trace_new",
        "trace_id": "run_3",
        "task_toolkit_state": {
            "request_trace_id": "trace_old",
            "trace_id": "run_1",
            "plan_id": "plan_1",
            "plan_steps": [_step("step_1", "s1", [AGENT_A], "succeeded")],
            "step_results": {
                "step_1": {
                    "step_id": "step_1",
                    "agent_id": AGENT_A,
                    "status": "succeeded",
                    "result_ref": "step_1",
                    "result_summary": "ok",
                    "result_text": "结果文本",
                }
            },
        },
    }
    rc = _run_context(session_state, run_id="run_3")
    state = toolkit._reset_plan_if_new_request(rc)
    assert state["plan_id"] != "plan_1"
    assert state["plan_steps"] == []
    assert "step_results" not in state
    assert state["request_trace_id"] == "trace_new"


def test_reset_migrates_legacy_state_without_request_trace_id():
    """旧会话持久化的 toolkit_state 无 request_trace_id：视为同会话继续，保留计划并回填。"""
    toolkit = TaskToolkit(agent_store=None)
    session_state = {
        "request_trace_id": "trace_sess",
        "trace_id": "run_2",
        "task_toolkit_state": {
            "trace_id": "run_1",  # 旧会话：只有 trace_id，没有 request_trace_id
            "plan_id": "plan_1",
            "plan_steps": [_step("step_1", "s1", [AGENT_A], "succeeded")],
            "step_results": {
                "step_1": {
                    "step_id": "step_1",
                    "agent_id": AGENT_A,
                    "status": "succeeded",
                    "result_ref": "step_1",
                    "result_summary": "ok",
                    "result_text": "结果文本",
                }
            },
        },
    }
    rc = _run_context(session_state, run_id="run_2")
    state = toolkit._reset_plan_if_new_request(rc)
    assert state["plan_id"] == "plan_1"
    assert state["request_trace_id"] == "trace_sess"  # 回填
    assert len(state["plan_steps"]) == 1
    assert "step_results" in state  # 结果保留


# ── _validate_status_transitions ──


def test_status_transitions_allow_succeeded_to_retry_and_pending():
    """succeeded → retry/pending 放行（重执行），succeeded → succeeded 保持放行。"""
    current = [_step("step_1", "s1", [AGENT_A], "succeeded")]
    for target in ("retry", "pending"):
        errors = TaskToolkit._validate_status_transitions(
            steps=[_step("step_1", "s1", [AGENT_A], target)],
            current_plan_steps=current,
        )
        assert errors == [], f"succeeded→{target} 应被允许"
    assert (
        TaskToolkit._validate_status_transitions(
            steps=[_step("step_1", "s1", [AGENT_A], "succeeded")],
            current_plan_steps=current,
        )
        == []
    )


def test_status_transitions_still_reject_new_step_with_succeeded():
    """新增步骤（不在当前计划中）传 succeeded 仍被拒绝：只能 pending/retry/skipped。"""
    errors = TaskToolkit._validate_status_transitions(
        steps=[_step("step_2", "s2", [AGENT_A], "succeeded")],
        current_plan_steps=[_step("step_1", "s1", [AGENT_A], "succeeded")],
    )
    assert any("新增步骤只能设置为 pending、retry 或 skipped" in e for e in errors)


def test_status_transitions_reject_succeeded_to_skipped_and_failed():
    """succeeded → skipped/failed/timeout/cancelled 仍被拒绝（重执行仅允许 retry/pending）。"""
    current = [_step("step_1", "s1", [AGENT_A], "succeeded")]
    for target in ("skipped", "failed", "timeout", "cancelled"):
        errors = TaskToolkit._validate_status_transitions(
            steps=[_step("step_1", "s1", [AGENT_A], target)],
            current_plan_steps=current,
        )
        assert errors, f"succeeded→{target} 应被拒绝"


# ── _validate_single_status_transition ──


def test_single_status_transition_allows_succeeded_retry_pending_rejects_skipped():
    """单步状态工具：succeeded → retry/pending 放行；succeeded → skipped 拒绝。"""
    for target in ("retry", "pending"):
        assert (
            TaskToolkit._validate_single_status_transition(
                step_id="step_1",
                current_status="succeeded",
                target_status=target,
            )
            == ""
        ), f"succeeded→{target} 应被允许"
    assert (
        TaskToolkit._validate_single_status_transition(
            step_id="step_1",
            current_status="succeeded",
            target_status="skipped",
        )
        != ""
    ), "succeeded→skipped 应被拒绝"


# ── _validate_same_agent_chains ──


def test_same_agent_chains_exempts_reexecution_of_existing_steps():
    """重执行既有步骤（均已在当前计划中、同 agent、均 retry）不构成连续分配违规。"""
    steps = [
        _step("step_3", "s3", [AGENT_A], "retry", agent_id=AGENT_A),
        _step("step_4", "s4", [AGENT_A], "retry", depends_on=["step_3"], agent_id=AGENT_A),
    ]
    errors = TaskToolkit._validate_same_agent_chains(
        steps, current_plan_step_ids={"step_3", "step_4"}
    )
    assert errors == []


def test_same_agent_chains_exempts_new_step_depending_on_reexecuted_step():
    """在重执行结果上追加同 agent 续写步骤（依赖为重执行的既有步骤）不违规。"""
    steps = [
        _step("step_3", "s3", [AGENT_A], "retry", agent_id=AGENT_A),
        _step("step_5", "s5", [AGENT_A], "pending", depends_on=["step_3"], agent_id=AGENT_A),
    ]
    errors = TaskToolkit._validate_same_agent_chains(
        steps, current_plan_step_ids={"step_3"}
    )
    assert errors == []


def test_same_agent_chains_still_flags_new_chain():
    """全新步骤之间的同 agent 链仍被拦截（反过度拆分规则保留）。"""
    steps = [
        _step("step_a", "sa", [AGENT_A], "pending", agent_id=AGENT_A),
        _step("step_b", "sb", [AGENT_A], "pending", depends_on=["step_a"], agent_id=AGENT_A),
    ]
    errors = TaskToolkit._validate_same_agent_chains(steps)  # 无 current_plan_step_ids
    assert errors


# ── 两轮端到端 ──


def test_task_update_plan_tool_two_turn_reexecute():
    """第二轮基于第一轮计划增量调整：计划不被重置、succeeded→retry 通过、旧结果可读。"""
    toolkit = TaskToolkit(agent_store=None)
    session_state = {
        "request_trace_id": "trace_sess",
        "trace_id": "run_1",
    }

    # 第一轮：创建 4 步计划
    rc1 = _run_context(session_state, run_id="run_1")
    round1 = [
        _step("step_1", "查询竞品价格", [AGENT_A], "pending"),
        _step("step_2", "生成对比报告", [AGENT_B], "pending", depends_on=["step_1"]),
        _step("step_3", "补充查询市场", [AGENT_A], "pending", depends_on=["step_2"]),
        _step("step_4", "更新报告", [AGENT_B], "pending", depends_on=["step_3"]),
    ]
    out1 = asyncio.run(
        _drive(
            toolkit.task_update_plan_tool,
            steps=round1,
            goal="生成竞品价格对比报告",
            run_context=rc1,
        )
    )
    assert not any(o.startswith("[参数校验失败]") for o in out1), out1
    toolkit_state = session_state["task_toolkit_state"]
    assert len(toolkit_state["plan_steps"]) == 4
    plan_id = toolkit_state["plan_id"]

    # 模拟第一轮全部执行成功，并注入 step_1 的执行结果
    for step in toolkit_state["plan_steps"]:
        step["status"] = "succeeded"
    toolkit_state["step_results"] = {
        "step_1": {
            "step_id": "step_1",
            "agent_id": AGENT_A,
            "status": "succeeded",
            "result_ref": "step_1",
            "result_summary": "价格数据",
            "result_text": "价格数据明细",
        }
    }

    # 第二轮：用户要求重新执行 step_3 及后续（同 request_trace_id，新 run_id）
    rc2 = _run_context(session_state, run_id="run_2")
    round2 = [
        _step("step_1", "查询竞品价格", [AGENT_A], "succeeded"),
        _step("step_2", "生成对比报告", [AGENT_B], "succeeded", depends_on=["step_1"]),
        _step("step_3", "补充查询市场", [AGENT_A], "retry", depends_on=["step_2"]),
        _step("step_4", "更新报告", [AGENT_B], "retry", depends_on=["step_3"]),
    ]
    out2 = asyncio.run(
        _drive(
            toolkit.task_update_plan_tool,
            steps=round2,
            goal="生成竞品价格对比报告",
            run_context=rc2,
        )
    )
    assert not any(o.startswith("[参数校验失败]") for o in out2), out2
    assert toolkit_state["plan_id"] == plan_id  # 计划未被重置
    by_id = {step["step_id"]: step for step in toolkit_state["plan_steps"]}
    assert by_id["step_1"]["status"] == "succeeded"
    assert by_id["step_3"]["status"] == "retry"
    assert by_id["step_4"]["status"] == "retry"
    assert toolkit_state["plan_goal"] == "生成竞品价格对比报告"

    # 调整后仍能读取第一轮 step_1 的执行结果
    out3 = asyncio.run(
        _drive(toolkit.task_get_result_tool, step_id="step_1", run_context=rc2)
    )
    assert any("价格数据明细" in o for o in out3)


# ── task_execute_tool 续跑路径：终态内容未被流式捕获时附加 result_summary ──


def _exec_session_state() -> dict:
    """构造 task_execute_tool 可用会话态（plan step pending + 会话 Agent）。"""
    from schema.agent_info import AgentInfo, AgentProto

    agent = AgentInfo(
        agent_id="agent_a",
        name="agent_a",
        description="远程数字员工",
        version="1.0.0",
        proto=AgentProto.AGNO,
        endpoint="https://example.com/api/agents/agent_a",
        visible_scope=["public"],
        need_auth=False,
    )
    return {
        "_session_agents": {"agent_a": agent.to_internal_state()},
        "_session_extra_data": {"real_user_id": "proj_user@example.com"},
        "task_toolkit_state": {
            "plan_id": "plan_1",
            "plan_steps": [
                {
                    "step_id": "step_1",
                    "description": "测试任务",
                    "candidate_agent_ids": ["agent_a"],
                    "agent_id": "agent_a",
                    "status": "pending",
                    "depends_on": [],
                }
            ],
        },
        "trace_id": "trace_1",
        "real_user_id": "proj_user@example.com",
    }


async def _agen(item):
    yield item


def _drive_execute_with_terminal(terminal) -> list[str]:
    """patch 执行入口 ``DigitalWorker.arun`` 后驱动 task_execute_tool。

    返回其 yield 的文本（过滤 PlanStepStarted/Completed 等事件）。
    """
    from unittest.mock import patch

    class _StubWorker:
        """只产出给定终态的执行对象替身。"""

        def __init__(self, agent_info):
            self.agent_info = agent_info

        def arun(self, instruction, **kwargs):
            return _agen(terminal)

    toolkit = TaskToolkit(agent_store=None)
    run_context = _run_context(_exec_session_state())

    async def _drive():
        texts = []
        with patch("tools.task_tools.DigitalWorker", _StubWorker):
            async for item in toolkit.task_execute_tool(
                step_id="step_1",
                instruction="执行测试任务",
                run_context=run_context,
            ):
                if isinstance(item, str):
                    texts.append(item)
        return texts

    return asyncio.run(_drive())


def test_execute_success_omits_summary_when_streamed() -> None:
    """普通流式路径（content_may_exceed_streamed=False）：success 结果不附加
    result_summary（内容已由 RunContent 事件捕获，保持去重）。"""
    from digital_worker.types import DigitalWorkerTerminalState

    terminal = DigitalWorkerTerminalState(
        status="completed",
        accumulated_content="最终内容",
        content_may_exceed_streamed=False,
    )
    texts = _drive_execute_with_terminal(terminal)
    assert any("步骤执行完成" in t for t in texts), texts
    assert not any("结果摘要" in t for t in texts), texts


def test_execute_success_appends_summary_when_content_not_streamed() -> None:
    """续跑路径（content_may_exceed_streamed=True）：终态内容未经 RunContent
    增量流式，success 结果须附加 result_summary，避免主 Agent 拿不到最终内容。"""
    from digital_worker.types import DigitalWorkerTerminalState

    terminal = DigitalWorkerTerminalState(
        status="completed",
        accumulated_content="续跑后的最终内容",
        content_may_exceed_streamed=True,
    )
    texts = _drive_execute_with_terminal(terminal)
    assert any("步骤执行完成" in t for t in texts), texts
    assert any("结果摘要" in t and "续跑后的最终内容" in t for t in texts), texts
