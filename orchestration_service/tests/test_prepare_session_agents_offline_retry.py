# coding=utf-8
"""``_prepare_session_agents`` 数字员工不在线重试等待测试。

覆盖：
- 员工不在线（agent_store 无记录）→ 等待重试，期间 yield ``RunContentEvent``
  等待消息，等待时长读取 ``AGENT_SYNC_INTERVAL_SECONDS``，员工恢复后正常继续；
- 重试 3 次仍不在线 → ``DIGITAL_WORKER_UNAVAILABLE`` 失败终态（stop=True），
  文案标注"等待重试 3 次后仍不在线"；
- 员工存在但被可见性过滤 → 不等待立即失败，文案标注"不可见或未启用"；
- 无数字员工路由 → 直接透出全部可用 agent，行为不变。
"""
from __future__ import annotations

import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

# 沙箱配置在模块导入期校验服务地址，测试不发起真实网络请求。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_K8S_HOST", "https://k8s.test")

from agno.run.agent import RunContentEvent  # noqa: E402
from agno.workflow.types import StepOutput  # noqa: E402

import workflow.orchestration_workflow as ow  # noqa: E402
from schema.agent_info import AgentInfo  # noqa: E402
from schema.result import AggregationResult  # noqa: E402
from tools.task_tools import TaskToolkit  # noqa: E402
from workflow.expert_team_scope import parse_expert_teams  # noqa: E402
from workflow.prompts.orchestration import build_available_agents_message  # noqa: E402

_AGENT = AgentInfo(
    agent_id="dw-1",
    name="测试员工",
    version="1.0.0",
    endpoint="http://dw-1.test",
    visible_scope=["public"],
)


class _FakeAgentStore:
    """按预设序列依次返回 list_all 结果的假 agent_store。"""

    def __init__(self, snapshots: list[list[AgentInfo]]) -> None:
        self._snapshots = snapshots
        self.calls = 0

    async def list_all(self) -> list[AgentInfo]:
        snapshot = self._snapshots[min(self.calls, len(self._snapshots) - 1)]
        self.calls += 1
        return snapshot


def _make_workflow_skeleton(store: _FakeAgentStore) -> SimpleNamespace:
    """构造 _prepare_session_agents 依赖的最小 self 桩。

    用 ``object.__new__`` 造真实实例再覆盖少数依赖方法：这样新增的实例方法
    （后置员工准备相关的私有方法）也走真实实现，只桩掉三个 step_input 解析辅助方法、
    agent_store 与 post-run 配置缓存，其余逻辑（重试循环 / 过滤 / 失败路径）真实执行。
    """
    task_context = SimpleNamespace(trace_id="trace_1", user_id="user@test")
    digital_worker = SimpleNamespace(agent_id="dw-1", display_name="测试员工")
    workflow = object.__new__(ow.OrchestrationWorkflow)
    workflow._agent_store = store
    workflow._post_run_configs_by_run_id = {}
    workflow._get_task_context = lambda step_input: task_context
    workflow._get_digital_worker_route = lambda step_input: SimpleNamespace(
        digital_workers=[digital_worker], expert_teams=[]
    )
    workflow._get_visibility_user_id = lambda step_input, task_context: "user@test"
    return workflow


def _make_step_input() -> SimpleNamespace:
    return SimpleNamespace(
        workflow_session=SimpleNamespace(session_id="sess_1", session_data={})
    )


def _split_events(items: list) -> tuple[list[str], list[StepOutput]]:
    """把 yield 序列拆为 (RunContentEvent 等待消息列表, StepOutput 列表)。"""
    contents = [
        item.content for item in items if isinstance(item, RunContentEvent)
    ]
    outputs = [item for item in items if isinstance(item, StepOutput)]
    return contents, outputs


@pytest.fixture()
def patched_externals(monkeypatch: pytest.MonkeyPatch):
    """屏蔽外部副作用：任务状态上报与等待 sleep（记录调用参数）。"""
    sync_mock = SimpleNamespace(name="sync")
    monkeypatch.setattr(
        ow, "sync_task_activity", lambda *args, **kwargs: sync_mock
    )
    sleep_mock = AsyncMock(return_value=None)
    monkeypatch.setattr(ow, "_cancellation_aware_sleep", sleep_mock)
    return SimpleNamespace(sleep_mock=sleep_mock)


@pytest.mark.asyncio
async def test_offline_worker_recovers_after_wait(
    monkeypatch: pytest.MonkeyPatch, patched_externals
) -> None:
    """员工首轮不在线 → 等待一个同步周期后恢复 → 正常输出 SessionAgents。"""
    monkeypatch.setenv("AGENT_SYNC_INTERVAL_SECONDS", "2")
    store = _FakeAgentStore(snapshots=[[], [_AGENT]])
    skeleton = _make_workflow_skeleton(store)

    items = [
        item
        async for item in ow.OrchestrationWorkflow._prepare_session_agents(
            skeleton, _make_step_input(), SimpleNamespace(run_id="run_1")
        )
    ]
    contents, outputs = _split_events(items)

    # 等待消息恰一次，且同步周期等待时长来自环境变量
    assert len(contents) == 1
    assert "测试员工(dw-1) 暂不在线" in contents[0]
    assert "1/3" in contents[0]
    patched_externals.sleep_mock.assert_awaited_once_with(2.0, "run_1")
    # 恢复后正常输出，无失败终态
    assert len(outputs) == 1
    assert not outputs[0].stop
    assert "dw-1" in outputs[0].content.agents


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("explicit", "members", "expected"),
    [
        (["dw-1"], ["member", "dw-1", "hidden", "missing"], ["dw-1", "grp-member"]),
        ([], ["member", "hidden"], ["grp-member"]),
        ([], ["hidden", "missing"], ["dw-1", "grp-member", "outside"]),
        ([], [], ["dw-1", "grp-member", "outside"]),
        (["hidden"], ["member", "hidden"], None),
    ],
    ids=["union", "team-only", "all-dropped", "empty-team", "explicit-unavailable"],
)
async def test_expert_team_scope_in_preparation(
    explicit, members, expected, patched_externals, monkeypatch,
):
    """团队范围同时约束提示词和派单，缺失成员只记日志，不等待。"""
    team_agent = _AGENT.model_copy(update={"agent_id": "grp-member", "platform_agent_key": "member"})
    hidden = _AGENT.model_copy(update={"agent_id": "hidden", "visible_scope": ["other@test"]})
    outside = _AGENT.model_copy(update={"agent_id": "outside"})
    store = _FakeAgentStore([[_AGENT, team_agent, hidden, outside]])
    workflow = _make_workflow_skeleton(store)
    workflow._get_digital_worker_route = lambda step_input: ow.DigitalWorkerRoute(
        digital_workers=[
            ow.DigitalWorkerModel(name=agent_id, agent_id=agent_id, agent_url="")
            for agent_id in explicit
        ],
        expert_teams=parse_expert_teams([{
            "team_id": "team", "title": "team-title", "description": "team-description",
            "members": [{"name": name} for name in members],
        }]),
    )
    info, warnings = [], []
    monkeypatch.setattr(ow, "log_info", info.append)
    monkeypatch.setattr(ow, "log_warning", warnings.append)

    items = [item async for item in workflow._prepare_session_agents(_make_step_input())]
    assert store.calls == 1
    patched_externals.sleep_mock.assert_not_awaited()
    assert len(items) == 1 and isinstance(items[0], StepOutput)
    output = items[0]
    if expected is None:
        assert output.stop
        assert output.content["errors"][0].startswith("DIGITAL_WORKER_UNAVAILABLE:")
        return

    assert not output.stop
    assert list(output.content.agents) == expected
    state = output.content.to_internal_state()
    assert list(state) == expected
    prompt = build_available_agents_message(output.content.list_agents()).content
    for agent_id in expected:
        assert f'id="{agent_id}"' in prompt
    assert 'id="hidden"' not in prompt
    assert "team-title" not in prompt and "team-description" not in prompt
    if "hidden" in members:
        assert any("team_id=team name=hidden reason=not_visible" in log for log in info)
    if "missing" in members:
        assert any("team_id=team name=missing reason=not_found" in log for log in info)
    if "outside" in expected:
        warning, = warnings
        if members:
            assert "not_visible" in warning and "not_found" in warning
    else:
        assert warnings == []
        assert 'id="outside"' not in prompt
        run_context = SimpleNamespace(run_id="run_1", session_state={"_session_agents": state})
        responses = [
            item async for item in TaskToolkit(agent_store=None).task_update_plan_tool(
                steps=[{"step_id": "step", "description": "inspect", "candidate_agent_ids": ["outside"]}],
                goal="inspect", run_context=run_context,
            )
        ]
        assert any("没有任何可用的 Agent" in item for item in responses if isinstance(item, str))


@pytest.mark.asyncio
async def test_offline_worker_exhausts_retries(
    monkeypatch: pytest.MonkeyPatch, patched_externals
) -> None:
    """重试 3 次仍不在线 → DIGITAL_WORKER_UNAVAILABLE 失败终态。"""
    monkeypatch.setenv("AGENT_SYNC_INTERVAL_SECONDS", "2")
    store = _FakeAgentStore(snapshots=[[]])
    skeleton = _make_workflow_skeleton(store)

    items = [
        item
        async for item in ow.OrchestrationWorkflow._prepare_session_agents(
            skeleton, _make_step_input(), SimpleNamespace(run_id="run_1")
        )
    ]
    contents, outputs = _split_events(items)

    # 恰 3 条等待消息（第 1/2/3 次重试前），失败文案标注已等待次数
    assert len(contents) == 3
    assert "1/3" in contents[0] and "3/3" in contents[2]
    assert len(outputs) == 1
    assert outputs[0].stop is True
    result = AggregationResult.model_validate(outputs[0].content)
    assert result.status == "FAILED"
    assert result.errors[0].startswith("DIGITAL_WORKER_UNAVAILABLE:")
    assert "等待重试 3 次后仍不在线" in result.errors[0]


@pytest.mark.asyncio
async def test_filtered_worker_fails_immediately_without_wait(
    monkeypatch: pytest.MonkeyPatch, patched_externals
) -> None:
    """员工在 store 但被可见性过滤 → 不等待，立即失败且文案区分原因。"""
    monkeypatch.setenv("AGENT_SYNC_INTERVAL_SECONDS", "2")
    # 员工始终在 store（不属"不在线"），但可见性过滤后为空
    store = _FakeAgentStore(snapshots=[[_AGENT]])
    skeleton = _make_workflow_skeleton(store)

    with patch.object(ow, "filter_agents_by_visibility", return_value=[]):
        items = [
            item
            async for item in ow.OrchestrationWorkflow._prepare_session_agents(
                skeleton, _make_step_input(), SimpleNamespace(run_id="run_1")
            )
        ]

    contents, outputs = _split_events(items)

    # 不产生等待消息、不等待
    assert contents == []
    patched_externals.sleep_mock.assert_not_awaited()
    assert len(outputs) == 1
    assert outputs[0].stop is True
    result = AggregationResult.model_validate(outputs[0].content)
    assert result.errors[0].startswith("DIGITAL_WORKER_UNAVAILABLE:")
    assert "不可见或未启用" in result.errors[0]


@pytest.mark.asyncio
async def test_no_digital_workers_passes_through(
    monkeypatch: pytest.MonkeyPatch, patched_externals
) -> None:
    """无数字员工路由 → 不进入重试逻辑，直接透出全部可用 agent。"""
    task_context = SimpleNamespace(trace_id="trace_1", user_id="user@test")
    skeleton = object.__new__(ow.OrchestrationWorkflow)
    skeleton._agent_store = _FakeAgentStore(snapshots=[[_AGENT]])
    skeleton._post_run_configs_by_run_id = {}
    skeleton._get_task_context = lambda step_input: task_context
    skeleton._get_digital_worker_route = lambda step_input: SimpleNamespace(
        digital_workers=[], expert_teams=[]
    )
    skeleton._get_visibility_user_id = lambda step_input, task_context: "user@test"

    items = [
        item
        async for item in ow.OrchestrationWorkflow._prepare_session_agents(
            skeleton, _make_step_input(), SimpleNamespace(run_id="run_1")
        )
    ]
    contents, outputs = _split_events(items)

    assert contents == []
    patched_externals.sleep_mock.assert_not_awaited()
    assert len(outputs) == 1
    assert not outputs[0].stop
    assert "dw-1" in outputs[0].content.agents
