"""多轮、多次人工交互的消息完整性回归测试。"""

from collections import Counter
from copy import deepcopy
from types import SimpleNamespace

import pytest
from agno.agent import Agent
from agno.db.sqlite import SqliteDb
from agno.models.message import Message
from agno.models.openai import OpenAIChat
from agno.models.response import ModelResponse, ModelResponseEvent, ToolExecution
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.tools.function import UserFeedbackOption, UserFeedbackQuestion, UserInputField
from agno.workflow import Step


@pytest.mark.asyncio
@pytest.mark.parametrize("store_history", [True, False])
@pytest.mark.parametrize("checkpoint", [None, "tool-batch"])
async def test_three_turns_with_repeated_mixed_hitl(
    tmp_path, monkeypatch, store_history, checkpoint
):
    """每轮三批交互，每批混合两个工具；验证恢复与下一轮均不遗漏或重复消息。"""
    monkeypatch.setenv("SANDBOX_SERVER", "http://localhost:1")
    monkeypatch.setenv("SANDBOX_SELF_SERVER", "http://localhost:1")
    from agents.loop_orchestration_agent import LoopOrchestrationAgent
    from digital_worker import extract_hitl_schemas
    from workflow.orchestration_workflow import OrchestrationWorkflow

    db = SqliteDb(db_file=str(tmp_path / "multiturn.db"))
    expected_answers = {}
    request_counts = Counter()
    turn = 0

    def verify_messages(messages):
        """逐条核验任务、工具调用和用户答案，防止仅靠存在性检查漏掉重复消息。"""
        calls = Counter(
            call["id"] for message in messages for call in message.tool_calls or []
        )
        results = Counter(
            message.tool_call_id for message in messages if message.role == "tool"
        )
        assert calls == results == Counter({key: 1 for key in expected_answers})
        for call_id, answer in expected_answers.items():
            assert any(
                message.role == "tool"
                and message.tool_call_id == call_id
                and answer in str(message.content)
                for message in messages
            )
        for previous in range(turn + 1):
            marker = f"任务标记_{previous}"
            assert (
                sum(
                    message.role == "user" and marker in str(message.content)
                    for message in messages
                )
                == 1
            )
        for previous in range(turn):
            assert (
                sum(
                    message.role == "assistant"
                    and message.content == f"完成标记_{previous}"
                    for message in messages
                )
                == 1
            )

    async def respond(self, messages, **kwargs):
        """模拟确定性的模型工具选择，实际恢复和消息拼装仍由 Agno 执行。"""
        verify_messages(messages)
        batch = request_counts[turn]
        request_counts[turn] += 1
        if batch == 3:
            content = f"完成标记_{turn}"
            messages.append(Message(role="assistant", content=content))
            yield ModelResponse(content=content)
            return
        tools = []
        for name in ("ask_user", "get_user_input"):
            call_id = f"turn-{turn}-batch-{batch}-{name}"
            tool = ToolExecution(
                tool_call_id=call_id, tool_name=name, requires_user_input=True
            )
            if name == "get_user_input":
                tool.tool_args = {
                    "user_input_fields": [
                        {
                            "field_name": "answer",
                            "field_type": "str",
                            "field_description": "本次需要填写的答案",
                        }
                    ]
                }
                tool.user_input_schema = [UserInputField(name="answer", field_type=str)]
            else:
                tool.tool_args = {"questions": []}
                tool.user_feedback_schema = [
                    UserFeedbackQuestion(
                        question="请选择本次答案？",
                        header="选择",
                        options=[
                            UserFeedbackOption(label=f"答案_{call_id}"),
                            UserFeedbackOption(label="其他"),
                        ],
                    )
                ]
            tools.append(tool)
        messages.append(
            Message(
                role="assistant",
                tool_calls=[
                    {
                        "id": tool.tool_call_id,
                        "type": "function",
                        "function": {"name": tool.tool_name, "arguments": "{}"},
                    }
                    for tool in tools
                ],
            )
        )
        for tool in tools:
            yield ModelResponse(
                event=ModelResponseEvent.tool_call_paused.value,
                tool_executions=[tool],
            )

    monkeypatch.setattr(OpenAIChat, "aresponse_stream", respond)

    def make_agent():
        """每次请求创建独立智能体，历史只能来自数据库或工作流快照。"""
        agent = LoopOrchestrationAgent(db=db, id="main-agent")
        agent.model = OpenAIChat(id="offline", api_key="offline")
        agent.fallback_config = None
        agent.checkpoint = checkpoint
        agent.compress_tool_results = False
        return agent

    workflow = object.__new__(OrchestrationWorkflow)
    step = Step(name="loop_execute", agent=Agent(store_history_messages=store_history))
    try:
        for turn in range(3):
            agent = make_agent()
            events = [
                event
                async for event in agent.arun(
                    f"任务标记_{turn}",
                    run_id=f"agent-run-{turn}",
                    session_id="session:loop",
                    user_id="user",
                    session_state={},
                    stream=True,
                    stream_events=True,
                    yield_run_output=True,
                )
            ]
            current = next(
                event for event in reversed(events) if isinstance(event, RunOutput)
            )
            workflow_run = WorkflowRunOutput(
                run_id=f"workflow-run-{turn}", session_id="session"
            )
            for batch in range(3):
                assert current.status == RunStatus.paused
                inputs, feedback = extract_hitl_schemas(current.requirements)
                assert {item["id"] for item in inputs or []} == {
                    f"turn-{turn}-batch-{batch}-get_user_input"
                }
                assert {item["id"] for item in feedback or []} == {
                    f"turn-{turn}-batch-{batch}-ask_user"
                }
                step._store_executor_response(workflow_run, current)
                workflow_run = WorkflowRunOutput.from_dict(workflow_run.to_dict())
                requirements = []
                for requirement in current.requirements:
                    if requirement.is_resolved():
                        continue
                    answered = deepcopy(requirement)
                    call_id = answered.tool_execution.tool_call_id
                    answer = f"答案_{call_id}"
                    if answered.tool_execution.tool_name == "get_user_input":
                        answered.provide_user_input({"answer": answer})
                    else:
                        answered.provide_user_feedback({"请选择本次答案？": [answer]})
                    expected_answers[call_id] = answer
                    requirements.append(answered.to_dict())
                assert len(requirements) == 2
                prepared = workflow._prepare_loop_main_agent_continue(
                    step_req=SimpleNamespace(
                        executor_run_id=current.run_id,
                        executor_requirements=requirements,
                    ),
                    workflow_run_response=workflow_run,
                )
                agent = make_agent()
                events = [
                    event
                    async for event in agent.acontinue_run(
                        run_response=prepared,
                        stream=True,
                        stream_events=True,
                        yield_run_output=True,
                    )
                ]
                current = next(
                    event for event in reversed(events) if isinstance(event, RunOutput)
                )
            assert current.status == RunStatus.completed
            step._store_executor_response(workflow_run, current)
            session = await agent.aget_session(session_id="session:loop")
            assert len(session.runs) == turn + 1
            assert all(
                run.status == RunStatus.completed and run.parent_run_id is None
                for run in session.runs
            )
        assert request_counts == Counter({0: 4, 1: 4, 2: 4})
        assert len(expected_answers) == 18
    finally:
        db.db_engine.dispose()
