"""HITL 表单聚合与展示投影的输出契约。"""

from copy import deepcopy
from types import SimpleNamespace

import pytest
from agno.models.response import ToolExecution
from agno.run.requirement import RunRequirement
from agno.tools.function import UserFeedbackQuestion, UserInputField
from agno.workflow.types import StepOutput, StepRequirement
from agno.workflow.types import UserInputField as StepInputField
from pydantic import BaseModel

from digital_worker.hitl.payloads import (
    AggregatedHITLPayload,
    extract_all_unanswered_hitl_payload,
    extract_hitl_schemas,
)
from digital_worker.hitl.presentation import (
    build_remote_hitl_review,
    extract_hitl_trigger_info,
)
from schema.task import TaskHITLInfo
from schema.task_events import RemoteAgentHITLRequestEvent


@pytest.mark.parametrize("kind", ["tool", "run", "step", "list", "legacy"])
def test_schema_serialization_preserves_source_and_field_ids(kind):
    """各类输入共享字段序列化，保留已有标识且不修改原表单。"""
    tool = ToolExecution(
        tool_call_id="request",
        requires_user_input=True,
        user_input_schema=[UserInputField(name="answer", field_type=str)],
        user_feedback_schema=[UserFeedbackQuestion(question="选择")],
    )
    tool.user_input_schema.append({"id": "field", "name": "extra"})
    original = deepcopy(tool)
    source = tool
    if kind == "run":
        source = RunRequirement(tool)
    elif kind == "step":
        source = StepRequirement(
            step_id="executor", requires_executor_input=True,
            executor_requirements=[RunRequirement(tool)],
        )
    elif kind == "list":
        source = [tool]
    elif kind == "legacy":
        source = [{
            "tool_call_id": "request",
            "user_input_schema": tool.user_input_schema,
            "user_feedback_schema": tool.user_feedback_schema,
        }, {"answered": True, "user_input_schema": [{"name": "ignored"}]}]

    inputs, feedback = extract_hitl_schemas(source)

    assert [field["id"] for field in inputs] == ["request", "field"]
    assert feedback[0]["id"] == "request"
    assert feedback[0]["allow_free_text"] is True
    assert tool == original


def test_executor_schema_falls_back_to_step_fields_when_no_tool_fields():
    """旧目标提取入口在执行器没有字段时仍使用步骤表单。"""
    step = StepRequirement(
        step_id="step", requires_executor_input=True,
        executor_requirements=[RunRequirement(ToolExecution(
            tool_call_id="confirm", requires_confirmation=True,
        ))],
        user_input_schema=[StepInputField(name="fallback", field_type="str")],
    )
    inputs, feedback = extract_hitl_schemas(step)
    assert inputs[0]["id"] == "step"
    assert inputs[0]["name"] == "fallback"
    assert feedback is None


@pytest.mark.parametrize("kind", ["tool", "run", "list", "aggregate"])
def test_external_execution_field_format(kind):
    """直接目标、工具列表与事件聚合使用相同的外部执行提示。"""
    tool = ToolExecution(
        tool_call_id="external", tool_name="调用",
        tool_args={"城市": "北京"}, external_execution_required=True,
    )
    if kind == "aggregate":
        inputs = extract_all_unanswered_hitl_payload(
            SimpleNamespace(tools=[tool])
        ).user_input_schema
    else:
        source = tool
        if kind == "run":
            source = RunRequirement(tool)
        elif kind == "list":
            source = [tool]
        inputs, feedback = extract_hitl_schemas(source)
        assert feedback is None
    assert inputs == [{
        "id": "external", "name": "result", "field_type": "str",
        "description": '工具 调用({"城市": "北京"}) 需要外部执行，请提供执行结果',
        "value": None,
    }]


def test_aggregate_four_categories_deduplicates_across_event_locations():
    """事件各位置重复携带的工具和步骤只聚合一次，且保留四类请求。"""
    tool = ToolExecution(
        tool_call_id="input", requires_user_input=True,
        user_input_schema=[UserInputField(name="answer", field_type=str)],
        user_feedback_schema=[UserFeedbackQuestion(question="选择")],
    )
    confirmation = ToolExecution(
        tool_call_id="confirm", tool_name="提交", tool_args={"值": 1},
        requires_confirmation=True, confirmation_note="有风险",
    )
    resolved = ToolExecution(
        tool_call_id="resolved", requires_confirmation=True, confirmed=False,
    )
    step = StepRequirement(
        step_id="step", requires_user_input=True, requires_confirmation=True,
        confirmation_message="继续？", requires_output_review=True,
        output_review_message="审核", is_post_execution=True,
        step_output=StepOutput(content="输出"),
        user_input_schema=[StepInputField(name="reason", field_type="str")],
    )
    source = SimpleNamespace(
        tools=[tool, confirmation, resolved],
        requirements=[RunRequirement(tool), RunRequirement(confirmation)],
        step_requirements=[step, step, StepRequirement(
            step_id="executor", requires_executor_input=True,
            executor_requirements=[RunRequirement(tool), RunRequirement(confirmation)],
        )],
    )
    original = deepcopy(source)
    payload = extract_all_unanswered_hitl_payload(source)
    assert [field["id"] for field in payload.user_input_schema] == ["input", "step"]
    assert [field["id"] for field in payload.user_feedback_schema] == ["input"]
    assert payload.confirmation_requests == [{
        "id": "confirm", "message": '请确认执行 提交({"值": 1})：有风险',
        "note": "有风险", "tool_name": "提交", "tool_args": {"值": 1},
    }, {"id": "step", "message": "继续？", "note": None}]
    assert payload.output_review_requests == [{
        "id": "step", "message": "审核",
        "step_output": step.step_output.to_dict(), "is_post_execution": True,
    }]
    assert source == original


@pytest.mark.parametrize("kind", ["tool", "step"])
def test_aggregate_without_ids_deduplicates_by_object_identity(kind):
    """没有请求标识时只合并同一对象，不丢弃不同的匿名请求。"""
    if kind == "tool":
        first = ToolExecution(requires_confirmation=True)
        second = ToolExecution(requires_confirmation=True)
        source = SimpleNamespace(tools=[first, first, second])
    else:
        first = StepRequirement(step_id="", requires_confirmation=True)
        second = StepRequirement(step_id="", requires_confirmation=True)
        source = SimpleNamespace(step_requirements=[first, first, second])
    assert len(extract_all_unanswered_hitl_payload(source).confirmation_requests) == 2


def test_rebuilt_executor_event_and_raw_requirements_share_deduplication():
    """工作流事件重建的执行器请求与原始字典列表共享工具去重规则。"""
    tool = ToolExecution(
        tool_call_id="input", requires_user_input=True,
        user_input_schema=[UserInputField(name="answer", field_type=str)],
    )
    requirement = RunRequirement(tool).to_dict()
    source = SimpleNamespace(
        step_id="executor", executor_requirements=[requirement],
        tools=[tool.to_dict()], requirements=[requirement],
        step_requirement={
            "step_id": "executor", "requires_executor_input": True,
            "executor_requirements": [requirement],
        },
    )
    payload = extract_all_unanswered_hitl_payload(source)
    assert [field["id"] for field in payload.user_input_schema] == ["input"]


@pytest.mark.parametrize("source", [None, SimpleNamespace(), SimpleNamespace(tools=[])])
def test_empty_payload_and_trigger_keep_none_categories(source):
    """空事件仍用空值表示未出现的表单与触发源类别。"""
    assert extract_all_unanswered_hitl_payload(source) == AggregatedHITLPayload()
    assert extract_hitl_trigger_info(source) == (None, None)


@pytest.mark.parametrize("kind", ["input", "confirmation", "external", "review"])
def test_resolved_requests_are_not_aggregated(kind):
    """已应答、已拒绝和已有执行结果的请求不再生成待响应表单。"""
    if kind == "review":
        source = SimpleNamespace(step_requirements=[StepRequirement(
            step_id="review", requires_output_review=True, confirmed=False,
        )])
    else:
        tool = ToolExecution(
            tool_call_id="resolved",
            requires_user_input=kind == "input", answered=True,
            user_input_schema=[UserInputField(name="answer", field_type=str)],
            requires_confirmation=kind == "confirmation", confirmed=False,
            external_execution_required=kind == "external", result="done",
        )
        source = SimpleNamespace(tools=[tool], requirements=[RunRequirement(tool)])
    assert extract_all_unanswered_hitl_payload(source) == AggregatedHITLPayload()


class ReviewOutput(BaseModel):
    """用于验证步骤审核中的模型输出序列化。"""

    answer: str = "结果"


@pytest.mark.parametrize("output", [None, {"answer": "结果"}, ["结果"], ReviewOutput()])
def test_output_review_serializes_plain_and_model_values(output):
    """审核输出兼容普通结构及模型，空值不被替换为字符串。"""
    source = SimpleNamespace(step_requirements=[StepRequirement(
        step_id="review", requires_output_review=True, step_output=output,
    )])
    review = extract_all_unanswered_hitl_payload(source).output_review_requests[0]
    assert review["step_output"] == (
        output.model_dump(mode="json") if isinstance(output, BaseModel) else output
    )


def test_trigger_details_keep_order_duplicates_and_answered_tools():
    """触发源是事件元数据，不按待响应状态筛选，也不沿用表单去重。"""
    tool = ToolExecution(tool_call_id="tool", tool_name="输入", answered=True)
    source = SimpleNamespace(
        tools=[tool.to_dict(), None],
        requirements=[RunRequirement(tool)],
        step_requirements=[StepRequirement(
            step_id="step", step_name="步骤", requires_executor_input=True,
            executor_requirements=[RunRequirement(tool)],
        )],
    )
    assert extract_hitl_trigger_info(source) == (
        [{"tool_call_id": "tool", "tool_name": "输入", "tool_args": {}}] * 3,
        [{"step_id": "step", "step_name": "步骤"}],
    )
    assert extract_hitl_trigger_info(SimpleNamespace(step_name="最小步骤")) == (
        None, [{"step_id": "", "step_name": "最小步骤"}],
    )


@pytest.mark.parametrize("populated", [False, True])
def test_remote_review_projects_only_frontend_fields(populated):
    """审核详情仅投影前端字段，缺失属性保持旧快照的默认值。"""
    fields = {
        "hitl_id": "hitl", "user_input_schema": [{"name": "answer"}],
        "user_feedback_schema": [{"question": "选择"}],
        "confirmation_requests": [{"id": "confirm"}],
        "output_review_requests": [{"id": "review"}], "external_execution": True,
    } if populated else {}
    event = RemoteAgentHITLRequestEvent(**fields) if populated else SimpleNamespace()
    assert build_remote_hitl_review(event) == TaskHITLInfo(**fields)


def test_top_level_facade_preserves_implementation_identity():
    """顶层包门面按原名称提供同一投影函数，不增加兼容包装。"""
    import digital_worker

    assert digital_worker.build_remote_hitl_review is build_remote_hitl_review
