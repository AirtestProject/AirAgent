"""基础职责迁移的兼容、边界与快照契约。"""

from __future__ import annotations
import digital_worker.streaming as dw_streaming
import digital_worker.request_context as dw_request_context

import ast
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest
from agno.models.response import ToolExecution
from agno.run.agent import RunPausedEvent
from agno.run.requirement import RunRequirement
from agno.run.team import RunPausedEvent as TeamRunPausedEvent
from agno.run.workflow import StepExecutorPausedEvent
from agno.tools.function import UserInputField
from agno.workflow.types import StepRequirement

from digital_worker import events, ids
from digital_worker.hitl.payloads import extract_all_unanswered_hitl_payload
from digital_worker.hitl.requirements import (
    build_executor_step_requirement,
    coerce_run_requirement,
    coerce_step_requirement,
    coerce_tool_execution,
    extract_hitl_target,
    extract_primary_paused_tool,
)
from digital_worker.hitl.responses import apply_user_payload_to_hitl_target
from digital_worker.request_context import (
    filter_remote_arun_kwargs,
    remote_session_state,
    resolve_auth_token,
)
from digital_worker.types import DigitalWorkerPauseSignal


@pytest.mark.parametrize("workflow_run_id", [None, "workflow"])
@pytest.mark.parametrize("step_id", ["direct", "followup:step:worker"])
def test_run_identity_roundtrip_and_compatibility(step_id, workflow_run_id):
    """旧双段和当前三段标识均可回到原始运行标识。"""
    event = SimpleNamespace(run_id="remote")
    assert ids.rewrite_run_id(event, step_id, workflow_run_id) == "remote"
    assert ids.extract_real_run_id(event.run_id, step_id, workflow_run_id) == "remote"


@pytest.mark.parametrize(
    ("session_id", "expected"),
    [(None, None), ("", None), ("session", "session"),
     ("session:worker", "session"), ("session:loop", "session")],
)
def test_session_identity_boundaries(session_id, expected):
    """子会话标识归一为父会话标识，覆盖空值与带后缀的两种历史格式。"""
    assert ids.extract_parent_session_id(session_id) == expected


def test_child_session_suffix_builder_is_gone():
    """直连会话不再追加员工后缀，唯一构造入口随 ``direct`` 恒等化一并删除。"""
    assert not hasattr(ids, "build_child_session_id")


def test_run_facts_attachment_is_gone():
    """生命周期读模型删除后，事件与终态不再附加只写不读的私有运行事实。"""
    assert not hasattr(events, "RemoteRunFacts")
    assert not hasattr(events, "attach_remote_run_facts")


def test_request_projection_does_not_mutate_live_state():
    """出站投影仅播种本次清单，不泄漏凭证、配置及本地评估数据。"""
    live = {
        "real_user_id": "",
        "_session_extra_data": {
            "real_user_id": None,
            "digital_workers": ["private"],
            "post_hook": {"private": True},
            "project": "demo",
        },
        "_workflow_run_id": "workflow",
        "_l3_worker_report": {"refs": ["old"]},
        "_l3_evaluate": {"private": True},
        "session_data": {"access_token": "private"},
        "connectors": ["private"],
        "_session_agents": {"private": True},
        "upstream_context": {"text": "shared"},
    }
    previous = deepcopy(live)
    forwarded = remote_session_state(live, workflow_run_id="workflow", step_id="direct")
    assert live == previous
    assert forwarded is not live
    assert forwarded["_session_extra_data"] == {
        "real_user_id": None, "project": "demo",
    }
    assert forwarded["real_user_id"] == ""
    assert "_l3_worker_report" not in forwarded
    assert not {
        "_l3_evaluate", "session_data", "connectors", "_session_agents",
    } & forwarded.keys()
    assert forwarded["upstream_context"] is live["upstream_context"]
    assert dw_request_context.remote_session_state is remote_session_state
    assert dw_streaming._resolve_auth_token is resolve_auth_token


@pytest.mark.parametrize("session_state", [None, {}])
def test_empty_session_does_not_seed_report(session_state):
    """无会话与空会话不额外播种自报。"""
    assert remote_session_state(session_state, workflow_run_id="workflow", step_id="direct") == {}
    if session_state is not None:
        assert session_state == {}


def test_forward_kwargs_preserve_false_values_and_exclude_local_objects():
    """白名单保留显式假值，丢弃空值、本地上下文和用户伪造的鉴权参数。"""
    assert filter_remote_arun_kwargs({
        "debug_mode": False,
        "background": False,
        "metadata": {},
        "images": None,
        "run_context": object(),
        "auth_token": "untrusted",
    }) == {"debug_mode": False, "background": False, "metadata": {}}


def _pending_tool():
    """构造带表单的待响应工具。"""
    return ToolExecution(
        tool_call_id="pending",
        tool_name="ask",
        requires_user_input=True,
        user_input_schema=[UserInputField(name="answer", field_type=str)],
    )


@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
def test_paused_inputs_apply_latest_response(kind):
    """三类暂停输入都只更新最新待响应项。"""
    old_tool = _pending_tool()
    old_tool.tool_call_id = "answered"
    old_tool.answered = True
    old_tool.user_input_schema[0].value = "old"
    pending_tool = _pending_tool()
    requirements = [RunRequirement(old_tool), RunRequirement(pending_tool)]
    if kind == "agent":
        source = RunPausedEvent(
            tools=[old_tool, pending_tool], run_id="remote",
        )
    elif kind == "team":
        source = TeamRunPausedEvent(
            requirements=requirements, run_id="remote",
        )
    else:
        source = StepExecutorPausedEvent(
            step_id="inner", executor_run_id="executor",
            executor_requirements=requirements, run_id="remote",
        )
    aggregated = extract_all_unanswered_hitl_payload(source)
    assert [field["id"] for field in aggregated.user_input_schema] == ["pending"]
    target = extract_hitl_target(source)
    assert target is not None
    apply_user_payload_to_hitl_target(target, {
        "user_inputs": [{"id": "pending", "name": "answer", "value": "new"}],
    })
    if isinstance(target, StepRequirement):
        updated = [coerce_run_requirement(item) for item in target.executor_requirements]
        assert updated[0].tool_execution.user_input_schema[0].value == "old"
        updated_tool = updated[-1].tool_execution
    else:
        updated_tool = target.tool_execution if isinstance(target, RunRequirement) else target
    assert updated_tool.answered is True
    assert updated_tool.user_input_schema[0].value == "new"


def test_boundary_data_degrades_to_empty():
    """缺失可选字段或畸形框架对象在边界降级为空。"""
    restored = SimpleNamespace(tools=[_pending_tool().to_dict()])
    assert extract_primary_paused_tool(restored).tool_call_id == "pending"
    assert coerce_tool_execution(None) is None
    assert coerce_run_requirement({"unexpected": True}).tool_execution.tool_name == "unknown"
    assert coerce_run_requirement({"user_input_schema": True}) is None
    assert coerce_step_requirement({"unexpected": True}) is None


def test_executor_and_workflow_identity_remain_separate():
    """工作流续跑使用外层标识，步骤请求保留内部执行器标识。"""
    pause = DigitalWorkerPauseSignal(
        remote_run_id="workflow",
        executor_run_id="executor",
        pause_event=SimpleNamespace(
            event="RunPaused", run_id="followup:step:executor:workflow",
            step_id="inner",
        ),
        accumulated_content="",
        runnable=None,
    )
    requirement = build_executor_step_requirement(
        _pending_tool(), pause, step_id="followup:step", workflow_run_id="workflow",
    )
    assert pause.remote_run_id == "workflow"
    assert requirement.executor_run_id == "executor"
    assert requirement.requires_executor_input is True
    assert build_executor_step_requirement(
        requirement, pause, step_id="followup:step",
    ) is requirement
    pause.executor_run_id = None
    assert build_executor_step_requirement(
        _pending_tool(), pause, step_id="followup:step", workflow_run_id="workflow",
    ).executor_run_id == "executor"


def test_foundation_dependencies_and_direct_contract_stay_off_implementations():
    """基础层不反向依赖执行流或兼容层，直连契约模块不依赖任何数字员工模块。"""
    source_root = Path(__file__).resolve().parents[1] / "src"
    modules = (
        source_root / "digital_worker/ids.py",
        source_root / "digital_worker/request_context.py",
        source_root / "digital_worker/hitl/requirements.py",
        source_root / "digital_worker/hitl/payloads.py",
        source_root / "digital_worker/hitl/presentation.py",
        source_root / "digital_worker/hitl/responses.py",
    )
    for path in modules:
        tree = ast.parse(path.read_text("utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                assert node.module not in {
                    "digital_worker", "digital_worker.hitl",
                }
                if node.module.startswith("digital_worker."):
                    assert all(not alias.name.startswith("_") for alias in node.names)
    direct = ast.parse((source_root / "digital_worker/direct.py").read_text("utf-8"))
    for node in ast.walk(direct):
        if isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith("digital_worker")
        elif isinstance(node, ast.Import):
            assert all(
                not alias.name.startswith("digital_worker") for alias in node.names
            )


def test_primary_selection_decodes_each_boundary_tool_once(monkeypatch):
    """三个优先级共用已还原的工具列表，不重复解析原始字典。"""
    import digital_worker.hitl.requirements as requirements

    original = requirements.coerce_tool_execution
    calls = []

    def coerce(source):
        calls.append(source)
        return original(source)

    monkeypatch.setattr(requirements, "coerce_tool_execution", coerce)
    confirmation = ToolExecution(
        tool_call_id="confirm", requires_confirmation=True,
    ).to_dict()
    external = ToolExecution(
        tool_call_id="external", external_execution_required=True,
    ).to_dict()
    result = requirements.extract_primary_paused_tool(
        SimpleNamespace(tools=[confirmation, external])
    )
    assert result.tool_call_id == "confirm"
    assert len(calls) == 2
