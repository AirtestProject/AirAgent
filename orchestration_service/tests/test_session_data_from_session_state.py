# coding=utf-8
"""首步会话额外数据的来源优先级：``session_state["session_data"]`` 优先，不可用时回退平台接口。

覆盖：

- 请求方下发且形状合契约时直接采用（**不再请求平台接口**），且 ``access_token`` 仍只进
  ``session_data["extra_data"]``、不进步骤结果；
- ``user_input`` 恒以本轮输入为准（下发那份可能带上一轮的值），且不回写请求方下发的原始 dict；
- 键缺失 / 值为空（``None`` / ``{}`` / ``""`` / ``[]``）/ 值非空但形状不符（非对象、校验不通过）
  都回退平台接口，且既有降级行为（失败形态）不变。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from types import SimpleNamespace
from typing import Any

import pytest
from agno.session.workflow import WorkflowSession

from schema.task import InputPart, TaskContext
from webapi.models.session import SesssionExtraDataResponse
from workflow.session_data_step import SESSION_DATA_FAILED_KEY

# 请求方随 session_state 下发的会话数据（与 ``/agent/session/data`` 响应体同格式）
STATE_SESSION_DATA: dict[str, Any] = {
    "session_id": "sess_1",
    "skills": [{"skill_id": "s1", "skill_name": "demo", "url": "https://f/demo.zip"}],
    "bm_docsets": [],
    "attachments": [],
    "digital_workers": [
        {"name": "w1", "agent_url": "http://w1", "agent_id": "grp-w1", "visibility": ["public"]}
    ],
    "post_hook": {"digital_worker": "grp-post", "when": ["always"]},
    "model": "state-model",
    "access_token": "state-secret",
    "user_input": "上一轮的输入",
    # 未声明的未知字段也要带出（与平台接口路径同一口径）
    "brand_new": {"a": 1},
}

# 平台接口返回的会话额外数据（对照用：内容与下发那份不同，便于区分来源）
API_SESSION_DATA: dict[str, Any] = {
    "session_id": "sess_1",
    "skills": [],
    "bm_docsets": [],
    "attachments": [],
    "model": "api-model",
}

EXPERT_TEAMS = [
    {
        "team_id": "team_a1b2c3d4e5f6", "title": "Review", "description": "Review defects",
        "members": [{
            "name": "reviewer", "agent_url": "https://example.test/reviewer",
            "description": "Reviews results", "display_name": "Reviewer",
        }],
    },
    {"team_id": "team_a1b2c3d4e5f7", "title": "Empty", "description": "", "members": []},
]


class _WorkflowStub:
    """``_prepare_session_data`` 需要协作的成员替身（其余成员不参与该步骤）。"""

    class _ShutdownManager:
        @staticmethod
        def is_accepting_requests() -> bool:
            return True

    _graceful_shutdown_manager = _ShutdownManager()

    def __init__(self) -> None:
        # 会话 post-run 配置的 run 级缓存（本步骤解析后写入），此处只记录供断言
        self._post_run_configs_by_run_id: dict[str, Any] = {}

    def _remember_post_run_config(self, run_id, config) -> None:
        if config is not None:
            self._post_run_configs_by_run_id[run_id or ""] = config

    @staticmethod
    def _get_task_context(step_input) -> TaskContext:
        return TaskContext(
            trace_id="trace_1",
            request_id="req_1",
            session_id="sess_1",
            user_id="u1",
            inputs=[InputPart(type="text", text="执行任务")],
        )


def _step_input(
    session_state: Any = None, extra_data: dict | None = None
) -> SimpleNamespace:
    """构造最小 StepInput 替身：只提供 ``_prepare_session_data`` 读取的字段。"""
    session_data: dict = {}
    if extra_data is not None:
        session_data["extra_data"] = dict(extra_data)
    if session_state is not None:
        session_data["session_state"] = session_state
    return SimpleNamespace(
        workflow_session=WorkflowSession(session_id="sess_1", session_data=session_data)
    )


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch):
    """装上 ``WebApiClient`` 替身；返回调用记录与可改写的响应/异常开关。"""

    calls: list[str] = []
    state: dict[str, Any] = {"payload": dict(API_SESSION_DATA), "error": None}

    class _Client:
        def __init__(self):
            self.session = SimpleNamespace(
                get_session_extra_data=self._get_session_extra_data
            )

        async def _get_session_extra_data(self, session_id: str):
            calls.append(session_id)
            if state["error"] is not None:
                raise state["error"]
            return SesssionExtraDataResponse.model_validate(state["payload"])

    monkeypatch.setattr("webapi.provider.get_default_webapi_client", _Client)
    return calls, state


# ── 优先 session_state ──


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("channel_state", "direct"),
    [
        ({"_awareness": {"rule_id": 1, "rule_description": "inspect"}}, False),
        ({"_awareness": None, "_awareness_origin": True}, False),
        ({}, True),
    ],
    ids=["awareness", "awareness-follow-up", "ordinary"],
)
async def test_awareness_session_disables_direct_route(channel_state, direct):
    """群聊感知会话（含后续补充轮）不走单员工直连，普通会话照常直连。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow
    from workflow.session_data_step import STEP_PREPARE_SESSION_DATA

    step_input = _step_input({
        "session_data": dict(STATE_SESSION_DATA),
        **channel_state,
    })
    prepared = await OrchestrationWorkflow._prepare_session_data(
        _WorkflowStub(), step_input, SimpleNamespace(run_id="run-1", session_state={}),
    )
    assert not prepared.stop
    step_input.get_step_output = lambda name: prepared if name == STEP_PREPARE_SESSION_DATA else None
    workflow = SimpleNamespace(_read_session_state=OrchestrationWorkflow._read_session_state)
    route = (await OrchestrationWorkflow._resolve_digital_workers(workflow, step_input)).content
    assert route.is_direct_routing is direct
    assert [worker.agent_id for worker in route.digital_workers] == ["grp-w1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["state", "api"])
async def test_prepare_preserves_expert_teams_from_both_sources(api, source):
    """下发与平台回退均完整保留有序快照。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls, api_state = api
    api_state["payload"]["expert_teams"] = EXPERT_TEAMS
    state = {"session_data": {**STATE_SESSION_DATA, "expert_teams": EXPERT_TEAMS}}
    step_input = _step_input(state if source == "state" else {})

    output = await OrchestrationWorkflow._prepare_session_data(_WorkflowStub(), step_input)

    assert calls == ([] if source == "state" else ["sess_1"])
    assert output.content["expert_teams"] == EXPERT_TEAMS
    assert step_input.workflow_session.session_data["extra_data"]["expert_teams"] == EXPERT_TEAMS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("teams", "channel_state", "mode", "direct"),
    [
        ([], {"_force_orchestration": True}, "normal", False),
        (EXPERT_TEAMS[-1:], {}, "normal", False),
        (EXPERT_TEAMS, {"_awareness_origin": True, "_force_orchestration": True}, "normal", False),
        (EXPERT_TEAMS, {}, "checkpoint", False),
        (EXPERT_TEAMS, {}, "post-run", True),
    ],
)
async def test_expert_teams_in_persisted_route(teams, channel_state, mode, direct, monkeypatch):
    """专家团独立禁用直连，检查点保留团队，后置轮使用覆盖路由。"""
    from utils.workflow_checkpoint import checkpoint_restore_runtime
    import workflow.orchestration_workflow as ow

    extra_data = {**STATE_SESSION_DATA, "expert_teams": teams}
    step_input = _step_input(channel_state, extra_data)
    step_input.get_step_output = lambda name: None
    workflow = object.__new__(ow.OrchestrationWorkflow)
    if mode == "post-run":
        monkeypatch.setattr(ow, "current_post_run_runtime", lambda: ow.PostRunRuntime(agent_id="post"))
    token = checkpoint_restore_runtime.set(object() if mode == "checkpoint" else None)
    try:
        route = (await workflow._resolve_digital_workers(step_input)).content
    finally:
        checkpoint_restore_runtime.reset(token)

    assert route.is_direct_routing is direct
    assert [worker.agent_id for worker in route.digital_workers] == [
        "post" if mode == "post-run" else "grp-w1"
    ]
    persisted = route.model_dump()
    assert persisted["expert_teams"] == ([] if mode == "post-run" else teams)
    step_input.get_step_output = lambda name: SimpleNamespace(content=persisted)
    assert workflow._get_digital_worker_route(step_input) == route
    del persisted["expert_teams"]
    assert workflow._get_digital_worker_route(step_input).expert_teams == []


@pytest.mark.asyncio
async def test_prefers_state_data_and_skips_api(api):
    """下发数据可用时直接采用，不请求平台接口。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls, _ = api
    workflow = _WorkflowStub()
    state_session_data = dict(STATE_SESSION_DATA)
    step_input = _step_input({"session_data": state_session_data})

    output = await OrchestrationWorkflow._prepare_session_data(
        workflow, step_input, SimpleNamespace(run_id="run-1")
    )

    assert calls == []  # 未触网
    assert output.content["model"] == "state-model"
    assert output.content["brand_new"] == {"a": 1}
    # 数据经 DTO 归一（缺省字段被补齐，与平台接口路径同一口径）
    assert output.content["skills"][0]["skill_id"] == "s1"
    assert output.content["skills"][0]["url"] == "https://f/demo.zip"
    assert output.content["digital_workers"][0]["agent_id"] == "grp-w1"
    # user_input 恒为本轮输入，不沿用下发那份里的旧值；下发的那份不被就地改写
    assert output.content["user_input"] == "执行任务"
    assert state_session_data["user_input"] == "上一轮的输入"
    # access_token 只进会话数据存储，不外泄到步骤结果
    assert "access_token" not in output.content
    stored = step_input.workflow_session.session_data["extra_data"]
    assert stored["access_token"] == "state-secret"
    assert stored["user_input"] == "执行任务"
    # 下发数据里的 post-run 配置照常解析（两条来源共用同一后续处理）
    assert workflow._post_run_configs_by_run_id["run-1"].digital_worker == "grp-post"


# ── 回退平台接口 ──


@pytest.mark.asyncio
async def test_falls_back_to_api_when_key_missing(api):
    """未携带会话数据键时走既有接口路径，行为不变。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls, _ = api
    step_input = _step_input({"real_user_id": "proj_u@x.com"})

    output = await OrchestrationWorkflow._prepare_session_data(_WorkflowStub(), step_input)

    assert calls == ["sess_1"]
    assert output.content["model"] == "api-model"


@pytest.mark.asyncio
@pytest.mark.parametrize("empty", [None, {}, "", []])
async def test_falls_back_to_api_when_value_empty(api, empty):
    """值视为空时同样回退接口（不把空值当成"本轮无额外数据"）。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls, _ = api
    step_input = _step_input({"session_data": empty})

    output = await OrchestrationWorkflow._prepare_session_data(_WorkflowStub(), step_input)

    assert calls == ["sess_1"]
    assert output.content["model"] == "api-model"


@pytest.mark.asyncio
@pytest.mark.parametrize("session_state", ["not-a-dict", ["not", "a", "dict"], 42])
async def test_falls_back_to_api_when_session_state_is_not_mapping(api, session_state):
    """会话态本身不可用时按"未下发"处理，回退接口且不抛异常。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls, _ = api
    step_input = _step_input(session_state)

    output = await OrchestrationWorkflow._prepare_session_data(_WorkflowStub(), step_input)

    assert calls == ["sess_1"]
    assert output.content["model"] == "api-model"


@pytest.mark.asyncio
@pytest.mark.parametrize("dirty", ["not-a-dict", ["not", "an", "object"], 42])
async def test_falls_back_to_api_when_value_is_not_object(api, dirty, monkeypatch):
    """取值不是对象时回退接口，并留下不带取值的 warning 日志。"""
    import workflow.orchestration_workflow as ow_module
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls, _ = api
    captured: list[str] = []
    monkeypatch.setattr(
        ow_module,
        "log_warning",
        lambda msg, *args, **kwargs: captured.append(msg % args if args else msg),
    )
    step_input = _step_input({"session_data": dirty})

    output = await OrchestrationWorkflow._prepare_session_data(_WorkflowStub(), step_input)

    assert calls == ["sess_1"]
    assert output.content["model"] == "api-model"
    assert len(captured) == 1
    assert "不是对象" in captured[0]
    assert type(dirty).__name__ in captured[0]


@pytest.mark.asyncio
async def test_falls_back_to_api_when_validation_fails(api, monkeypatch):
    """形状不符（校验不通过）时回退接口，日志只带字段路径、绝不回显取值。"""
    import workflow.orchestration_workflow as ow_module
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls, _ = api
    captured: list[str] = []
    monkeypatch.setattr(
        ow_module,
        "log_warning",
        lambda msg, *args, **kwargs: captured.append(msg % args if args else msg),
    )
    step_input = _step_input(
        {"session_data": {"session_id": "s", "access_token": "SHORTTOKEN12345678"}}
    )

    output = await OrchestrationWorkflow._prepare_session_data(_WorkflowStub(), step_input)

    assert calls == ["sess_1"]
    assert output.content["model"] == "api-model"
    joined = "\n".join(captured)
    assert "ValidationError" in joined
    assert "skills:missing" in joined
    assert "SHORTTOKEN12345678" not in joined


@pytest.mark.asyncio
async def test_state_unusable_keeps_api_failure_behaviour(api):
    """下发数据不可用且接口也失败时，仍是失败形态（既有降级行为不变）。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls, state = api
    state["error"] = RuntimeError("boom")
    step_input = _step_input({"session_data": {}})

    output = await OrchestrationWorkflow._prepare_session_data(_WorkflowStub(), step_input)

    assert calls == ["sess_1"]
    assert output.content[SESSION_DATA_FAILED_KEY] is True
    assert output.content["error"] == {"type": "RuntimeError", "detail": "boom"}
