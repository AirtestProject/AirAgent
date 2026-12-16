# coding=utf-8
"""跨数字员工上下文注入格式的单一实现与多处调用一致性的单元测试。

覆盖 tasks.md 1.3 / 1.5（阶段一）：格式只有一份实现（``[历史上下文]`` /
``[当前任务]``），直连换员工与 follow-up 串跑两处既有调用方输出逐字不变，
空指令时省略 ``[当前任务]`` 段。
"""

from types import SimpleNamespace

from agno.run.base import RunStatus

from digital_worker.context_injection import (
    HISTORY_HEADER,
    TASK_HEADER,
    build_context_injection,
)
from digital_worker.followup import build_followup_instruction
from workflow.orchestration_workflow import OrchestrationWorkflow


def _step_input_with_previous_direct_run(
    *,
    agent_id: str = "worker-a",
    output: str = "上一员工的执行结果",
) -> SimpleNamespace:
    """构造包含上一轮直连结果的最小 StepInput 替身。"""
    previous_run = SimpleNamespace(
        status=RunStatus.completed,
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content={
                    "is_direct_routing": True,
                    "agent_id": agent_id,
                    "digital_workers": [],
                },
            ),
            SimpleNamespace(step_name="loop_execute", content=output),
        ],
    )
    return SimpleNamespace(workflow_session=SimpleNamespace(runs=[previous_run]))


def test_format_is_byte_identical_to_legacy_literal():
    """两段都非空时的输出与引入本能力前的字面量逐字一致。"""
    assert (
        build_context_injection("A 的完整终稿", "请基于上文归档")
        == "[历史上下文]\nA 的完整终稿\n\n[当前任务]\n请基于上文归档"
    )
    assert HISTORY_HEADER == "[历史上下文]"
    assert TASK_HEADER == "[当前任务]"


def test_empty_task_omits_task_section():
    """空指令（默认空字符串）省略 ``[当前任务]`` 段，不留空标题段落。"""
    assert build_context_injection("会话终稿", "") == "[历史上下文]\n会话终稿"
    assert build_context_injection("会话终稿", "   ") == "[历史上下文]\n会话终稿"
    assert "[当前任务]" not in build_context_injection("会话终稿", "")


def test_all_empty_returns_empty_string():
    assert build_context_injection("", "") == ""
    assert build_context_injection() == ""


def test_empty_history_section_omitted():
    """历史上下文为空时同样整段省略（旧字面量会留下空的 [历史上下文] 段）。

    这是本能力刻意要求的行为（空段不产生空标题），与旧实现仅在"该段为空"时有差异；
    既有调用点（直连换员工、follow-up）传入的历史上下文均非空，故其输出逐字不变。
    """
    assert build_context_injection("", "本轮任务") == "[当前任务]\n本轮任务"
    assert build_context_injection("   ", "本轮任务") == "[当前任务]\n本轮任务"


def test_followup_instruction_delegates_to_shared_format():
    """follow-up 物化与共享实现同源（且与既有字面量一致）。"""
    text = build_followup_instruction("A的完整终稿", "请基于上文归档")
    assert text == build_context_injection("A的完整终稿", "请基于上文归档")
    assert text == "[历史上下文]\nA的完整终稿\n\n[当前任务]\n请基于上文归档"


def test_direct_instruction_delegates_to_shared_format():
    """直连换员工的注入与共享实现同源（且与既有字面量一致）。"""
    step_input = _step_input_with_previous_direct_run(output="A 的终稿")
    instruction, producer = OrchestrationWorkflow._build_direct_instruction(
        step_input,
        consumer_agent="worker-b",
        user_text="本轮任务",
    )
    assert producer == "worker-a"
    assert instruction == build_context_injection("A 的终稿", "本轮任务")
    assert instruction == "[历史上下文]\nA 的终稿\n\n[当前任务]\n本轮任务"


def test_direct_instruction_no_injection_without_previous_worker():
    """无上游员工注入时 instruction 就是用户原始输入（既有语义不变）。"""
    step_input = _step_input_with_previous_direct_run(agent_id="worker-b", output="上一轮终稿")
    instruction, producer = OrchestrationWorkflow._build_direct_instruction(
        step_input,
        consumer_agent="worker-b",
        user_text="本轮任务",
    )
    assert producer is None
    assert instruction == "本轮任务"
