"""实际工具名称以及启动冻结的契约。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from extensions import lifecycle, main_agent_tools, resources
from extensions.bootstrap import describe_extensions, freeze_extensions
from mixin.response_stream_mixin import ResponseStreamMixin


def test_dict_tool_names_participate_in_capability_filter():
    """字典工具是 agno 支持的形态，必须参与能力过滤。"""
    from agents.capabilities import CAPABILITIES
    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    capability = CAPABILITIES["hitl"]
    name = next(iter(capability.tools))

    agent = SimpleNamespace(tools=[{"name": name}])
    LoopOrchestrationAgent._apply_capability_tools(agent, {capability.key: False})
    assert agent.tools == []


def test_main_agent_tools_are_created_per_agent():
    """空装配不增加工具，安装后不同主 Agent 不共享工具实例。"""
    from agno.db.in_memory import InMemoryDb
    from agno.tools.toolkit import Toolkit
    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    main_agent_tools.reset()
    assert main_agent_tools.collect_tools() == []
    provider = SimpleNamespace(build_tools=lambda: [Toolkit(name="sample_tools")])
    main_agent_tools.register("sample", provider)
    assert "main_agent_tools=sample" in describe_extensions()
    agent = LoopOrchestrationAgent(db=InMemoryDb())
    clone = agent.clone_for_checkpoint_continue()
    first, = [tool for tool in agent.tools if tool.name == "sample_tools"]
    second, = [tool for tool in clone.tools if tool.name == "sample_tools"]
    assert first is not second


@pytest.mark.asyncio
async def test_workflow_cleanup_notifies_extensions_even_if_one_fails(monkeypatch):
    """完成与取消均传递主 Agent 会话，读取运行失败时回退到取消请求的会话。"""
    import workflow.orchestration_workflow as workflow_module
    from utils.cancel_user_context import bind_cancel_session_id

    lifecycle.reset()
    broken = AsyncMock(side_effect=RuntimeError("unavailable"))
    observer = AsyncMock()
    lifecycle.register("broken", SimpleNamespace(on_session_cleanup=broken))
    lifecycle.register("observer", SimpleNamespace(on_session_cleanup=observer))
    workflow_type = workflow_module.OrchestrationWorkflow
    workflow = workflow_type.__new__(workflow_type)
    agent = object()
    workflow._loop_orchestration_agent = agent
    workflow._pop_loop_main_agent_hitl_tracker = lambda session_id: object()
    monkeypatch.setattr(workflow_module, "sync_task_activity", lambda *args, **kwargs: None)
    monkeypatch.setattr(workflow_module, "read_workflow_cancel_output", AsyncMock(return_value=None))

    await workflow._cleanup_on_completion(session_id="session", run_id="first")
    with bind_cancel_session_id("session"):
        await workflow._handle_run_cancelled("second")
    assert [call.args[0] for call in observer.await_args_list] == [
        lifecycle.SessionCleanupEvent(agent, "session", "first", "completed"),
        lifecycle.SessionCleanupEvent(agent, "session", "second", "cancelled"),
    ]


def test_resources_and_model_hooks_are_frozen():
    """冻结后不能新增资源或模型钩子。"""
    freeze_extensions()
    with pytest.raises(RuntimeError):
        main_agent_tools.register("late", SimpleNamespace(build_tools=lambda: []))
    with pytest.raises(RuntimeError):
        resources.register("late", lambda transport: transport)
    with pytest.raises(RuntimeError):
        ResponseStreamMixin.register_hook(lambda context: None)
