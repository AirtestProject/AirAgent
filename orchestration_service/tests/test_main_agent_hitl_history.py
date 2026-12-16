"""验证主智能体完成人工交互后，下一轮仍能读取完整历史。"""

from copy import deepcopy
from types import SimpleNamespace

import pytest
from agno.db.sqlite import SqliteDb
from agno.models.message import Message
from agno.models.openai import OpenAIChat
from agno.models.response import ModelResponse, ModelResponseEvent, ToolExecution
from agno.run.agent import RunInput, RunOutput
from agno.run.base import RunStatus
from agno.run.requirement import RunRequirement
from agno.run.workflow import WorkflowRunOutput
from agno.session.agent import AgentSession
from agno.tools.function import UserFeedbackOption, UserFeedbackQuestion, UserInputField
from agno.workflow import Step


@pytest.mark.asyncio
@pytest.mark.parametrize("tool_name", ["ask_user", "get_user_input"])
@pytest.mark.parametrize("hitl_rounds", [1, 3])
async def test_completed_hitl_run_is_in_next_run_history(
    tmp_path, monkeypatch, tool_name, hitl_rounds
):
    """从工作流暂停快照续跑并落库，重新创建智能体后验证模型实际收到的历史。"""
    monkeypatch.setenv("SANDBOX_SERVER", "http://localhost:1")
    monkeypatch.setenv("SANDBOX_SELF_SERVER", "http://localhost:1")
    from agents.loop_orchestration_agent import LoopOrchestrationAgent
    from workflow.orchestration_workflow import OrchestrationWorkflow

    db = SqliteDb(db_file=str(tmp_path / "history.db"))
    captured = []

    async def respond(self, messages, **kwargs):
        """隔离外部模型，保留框架的恢复、工具响应和历史加载流程。"""
        captured.append(deepcopy(messages))
        if len(captured) < hitl_rounds:
            next_tool = deepcopy(tool)
            next_tool.tool_call_id = f"hitl-call-{len(captured) + 1}"
            messages.append(
                Message(
                    role="assistant",
                    tool_calls=[
                        {
                            "id": next_tool.tool_call_id,
                            "type": "function",
                            "function": {"name": tool_name, "arguments": "{}"},
                        }
                    ],
                )
            )
            yield ModelResponse(
                event=ModelResponseEvent.tool_call_paused.value,
                tool_executions=[next_tool],
            )
            return
        messages.append(Message(role="assistant", content="已按用户选择完成第一轮"))
        yield ModelResponse(
            content="已按用户选择完成第一轮",
            event=ModelResponseEvent.assistant_response.value,
        )

    monkeypatch.setattr(OpenAIChat, "aresponse_stream", respond)

    def make_agent():
        """模拟跨请求重新构造智能体，不使用会话缓存。"""
        agent = LoopOrchestrationAgent(db=db, id="main-agent")
        agent.model = OpenAIChat(id="offline", api_key="offline")
        agent.fallback_config = None
        agent.checkpoint = None
        agent.compress_tool_results = False
        return agent

    tool = ToolExecution(
        tool_call_id="hitl-call", tool_name=tool_name, requires_user_input=True
    )
    if tool_name == "get_user_input":
        tool.tool_args = {
            "user_input_fields": [
                {
                    "field_name": "city",
                    "field_type": "str",
                    "field_description": "查询目标城市名称",
                }
            ]
        }
        tool.user_input_schema = [UserInputField(name="city", field_type=str)]
    else:
        tool.tool_args = {
            "questions": [
                {
                    "question": "查询哪个城市？",
                    "header": "城市",
                    "options": [{"label": "北京"}, {"label": "上海"}],
                }
            ]
        }
        tool.user_feedback_schema = [
            UserFeedbackQuestion(
                question="查询哪个城市？",
                header="城市",
                options=[
                    UserFeedbackOption(label="北京"),
                    UserFeedbackOption(label="上海"),
                ],
            )
        ]
    requirement = RunRequirement(tool_execution=tool)
    agent = make_agent()
    paused = RunOutput(
        run_id="first-run",
        session_id="same-session:loop",
        agent_id=agent.id,
        user_id="user",
        status=RunStatus.paused,
        input=RunInput(input_content="第一轮的原始任务"),
        messages=[
            Message(role="user", content="第一轮的原始任务"),
            Message(
                role="assistant",
                tool_calls=[
                    {
                        "id": "hitl-call",
                        "type": "function",
                        "function": {"name": tool_name, "arguments": "{}"},
                    }
                ],
            ),
        ],
        tools=[tool],
        requirements=[requirement],
    )
    db.upsert_session(
        AgentSession(
            session_id=paused.session_id,
            agent_id=agent.id,
            user_id="user",
            runs=[deepcopy(paused)],
            created_at=1,
        )
    )
    # 工作流内嵌结果带父标识，独立智能体会话中的原始暂停结果不带父标识。
    snapshot = deepcopy(paused)
    snapshot.parent_run_id = "workflow-run"
    workflow_run = WorkflowRunOutput(
        run_id="workflow-run", session_id="same-session", step_executor_runs=[snapshot]
    )
    workflow = object.__new__(OrchestrationWorkflow)
    step = Step(name="loop_execute", agent=agent)
    current = snapshot
    try:
        for index in range(hitl_rounds):
            call_id = "hitl-call" if index == 0 else f"hitl-call-{index + 1}"
            answer = ["北京", "上海", "北京"][index]
            answered = deepcopy(
                next(
                    req
                    for req in current.requirements
                    if req.tool_execution.tool_call_id == call_id
                )
            )
            if tool_name == "get_user_input":
                answered.provide_user_input({"city": answer})
            else:
                answered.provide_user_feedback({"查询哪个城市？": [answer]})
            step_req = SimpleNamespace(
                executor_run_id="first-run", executor_requirements=[answered.to_dict()]
            )
            # 每次恢复都反序列化工作流快照，覆盖跨请求、跨进程恢复。
            workflow_run = WorkflowRunOutput.from_dict(workflow_run.to_dict())
            prepared = workflow._prepare_loop_main_agent_continue(
                step_req=step_req, workflow_run_response=workflow_run
            )
            agent = make_agent()
            outputs = [
                event
                async for event in agent.acontinue_run(
                    run_response=prepared,
                    stream=True,
                    stream_events=True,
                    yield_run_output=True,
                )
            ]
            current = next(
                event for event in reversed(outputs) if isinstance(event, RunOutput)
            )
            assert any(
                message.role == "tool"
                and message.tool_call_id == call_id
                and answer in str(message.content)
                for message in captured[-1]
            )
            expected_status = (
                RunStatus.completed if index == hitl_rounds - 1 else RunStatus.paused
            )
            assert current.status == expected_status
            # 使用框架实际的追加存储行为，保留同一运行的多个暂停快照。
            step._store_executor_response(workflow_run, current)
        stored = await agent.aget_session(session_id=paused.session_id)
        assert stored.runs[0].status == RunStatus.completed

        second_agent = make_agent()
        async for _ in second_agent.arun(
            "继续上一轮",
            session_id=paused.session_id,
            user_id="user",
            session_state={},
            stream=True,
            stream_events=True,
        ):
            pass
        history = [message for message in captured[-1] if message.from_history]
        assert any(message.content == "第一轮的原始任务" for message in history)
        assert any(message.content == "已按用户选择完成第一轮" for message in history)
        assert any(
            message.role == "tool" and "北京" in str(message.content)
            for message in history
        )
        for index in range(hitl_rounds):
            call_id = "hitl-call" if index == 0 else f"hitl-call-{index + 1}"
            answer = ["北京", "上海", "北京"][index]
            assert any(
                message.role == "tool"
                and message.tool_call_id == call_id
                and answer in str(message.content)
                for message in history
            )
        assert stored.runs[0].parent_run_id is None
        assert snapshot.parent_run_id == "workflow-run"
        assert snapshot.status == RunStatus.paused
    finally:
        db.db_engine.dispose()
