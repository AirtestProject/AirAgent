"""验证同会话换名单时的模型请求、会话态和缓存边界。"""

import json
from xml.etree import ElementTree

import httpx
import pytest
from agno.agent import Agent
from agno.db.in_memory import InMemoryDb
from agno.models.message import Message
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.session.agent import AgentSession

from agents.loop_orchestration_agent import LoopOrchestrationAgent
from agents.worker_snapshot import WORKER_SNAPSHOT_DEPENDENCY
from model_provider import OpenAICompatible
from schema.agent_info import AgentInfo
from workflow.expert_team_scope import merge_scope_agents, parse_expert_teams, resolve_team_agents
from workflow.orchestration_workflow import OrchestrationWorkflow
from workflow.prompts.orchestration import render_current_plan_xml


def _workers(*worker_ids):
    return {
        worker_id: AgentInfo(
            agent_id=worker_id,
            name=worker_id,
            version="1.0",
            endpoint="https://worker.invalid",
            visible_scope=["public"],
        ).to_internal_state()
        for worker_id in worker_ids
    }


def _worker_ids(content):
    start = content.index("<available_agents>")
    end = content.index("</available_agents>") + len("</available_agents>")
    return [node.attrib["id"] for node in ElementTree.fromstring(content[start:end])]


@pytest.mark.asyncio
async def test_worker_changes_keep_cached_history_and_replace_stored_state(monkeypatch):
    agent = LoopOrchestrationAgent(db=InMemoryDb(), id="snapshot-test")
    agent.fallback_config = None
    agent.checkpoint = None
    agent.compress_tool_results = False
    agent.num_history_runs = 2
    monkeypatch.setattr(type(agent.skills), "preheat", lambda *_: None)
    requests = []

    def respond(request):
        requests.append(json.loads(request.content))
        chunk = {
            "id": "snapshot-reply", "created": 1700000000,
            "model": "claude-test", "object": "chat.completion.chunk",
            "choices": [{
                "index": 0, "delta": {"role": "assistant", "content": "Reply"},
                "finish_reason": "stop",
            }],
        }
        return httpx.Response(
            200, text=f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n",
            headers={"content-type": "text/event-stream"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        agent.model = OpenAICompatible(
            id="claude-test", api_key="test-key",
            base_url="https://model.invalid/v1", http_client=client,
        )
        registry = [AgentInfo.model_validate(raw) for raw in _workers("old", "shared", "new").values()]
        cases = [
            (("old", "shared"), True), (("shared", "old"), False),
            (("old", "shared"), False), (("old", "shared"), False),
            (("shared", "new"), True), (("shared", "new"), False),
            ((), True), ((), False),
        ]
        for turn, (worker_ids, expected_notice) in enumerate(cases, 1):
            teams = parse_expert_teams([{
                "team_id": "team", "title": f"Team revision {turn}",
                "members": [{"name": worker_id} for worker_id in worker_ids],
            }])
            resolved = resolve_team_agents(teams, registry, project=None, user_identifier=None)
            scoped = merge_scope_agents([], resolved.teams)
            state = {"_session_agents": {worker.agent_id: worker.to_internal_state() for worker in scoped}}
            if turn == 1:
                state["unrelated_state"] = {"saved": True}
            else:
                state["task_toolkit_state"] = {"plan_steps": [
                    {"step_id": "pending", "status": "pending", "agent_id": "old",
                     "candidate_agent_ids": ["old", "new"]},
                    {"step_id": "completed", "status": "succeeded", "agent_id": "old",
                     "candidate_agent_ids": ["old"]},
                ]}
            async for _event in agent.arun(
                f"turn {turn}", session_id="worker-snapshot:loop", session_state=state, stream=True,
            ):
                pass

            outgoing = requests[-1]["messages"]
            assert len(requests) == turn
            notices = [msg for msg in outgoing if msg.get("name") == "available_agents"]
            assert set(_worker_ids(notices[-1]["content"])) == set(worker_ids)
            assert (outgoing[-2].get("name") == "available_agents") is expected_notice
            assert outgoing[0] == requests[0]["messages"][0]
            if turn == 2:
                assert outgoing[:3] == requests[0]["messages"]
            if turn == 4:
                assert notices == [requests[0]["messages"][-2]]

            stored = await agent.aget_session(session_id="worker-snapshot:loop")
            assert set(stored.session_data["session_state"]["_session_agents"]) == set(worker_ids)
            assert stored.session_data["session_state"]["unrelated_state"] == {"saved": True}
            canonical = stored.runs[-1].messages
            assert sum(msg.name == "available_agents" for msg in canonical) == int(expected_notice)
            if turn > 1:
                pending, completed = stored.session_data["session_state"]["task_toolkit_state"]["plan_steps"]
                assert pending["agent_id"] == ("old" if "old" in worker_ids else "")
                assert pending["candidate_agent_ids"] == [worker_id for worker_id in ("old", "new") if worker_id in worker_ids]
                assert completed["agent_id"] == "old"


@pytest.mark.asyncio
async def test_hitl_uses_paused_scope_and_current_restriction():
    paused = RunOutput(
        session_id="snapshot-hitl:loop", run_id="paused", status=RunStatus.paused,
        session_state={"_session_agents": _workers("removed", "shared")},
        messages=[
            Message(role="system", content="rules"),
            Message(role="system", name="available_agents", content="<available_agents/>"),
            Message(role="user", content="request"),
        ],
    )
    live_state = {"_session_agents": _workers("shared", "later")}
    workflow = object.__new__(OrchestrationWorkflow)
    context = workflow._build_loop_continue_run_context(
        session_state=live_state, paused_run_response=paused,
    )
    assert list(context.dependencies[WORKER_SNAPSHOT_DEPENDENCY]) == ["shared"]
    live_state["_session_agents"].update(_workers("removed"))
    agent = LoopOrchestrationAgent(db=InMemoryDb(), id="snapshot-hitl")
    await agent.aget_tools(
        run_response=paused, run_context=context,
        session=AgentSession(session_id="snapshot-hitl:loop"),
    )
    assert list(live_state["_session_agents"]) == ["shared"]
    assert _worker_ids(paused.messages[-2].content) == ["shared"]


@pytest.mark.asyncio
async def test_hitl_keeps_unchanged_worker_notice_in_history():
    agent = LoopOrchestrationAgent(db=InMemoryDb(), id="snapshot-hitl")
    state = {"_session_agents": _workers("shared")}
    paused = RunOutput(
        session_id="snapshot-hitl:loop", run_id="paused", status=RunStatus.paused,
        session_state=state, messages=[Message(role="user", content="request")],
    )
    earlier = RunOutput(
        run_id="earlier", status=RunStatus.completed,
        messages=[agent._build_available_agents_message(state)],
    )
    workflow = object.__new__(OrchestrationWorkflow)
    context = workflow._build_loop_continue_run_context(
        session_state=state, paused_run_response=paused,
    )
    await agent.aget_tools(
        run_response=paused, run_context=context,
        session=AgentSession(session_id="snapshot-hitl:loop", runs=[earlier, paused]),
    )
    assert [message.name for message in paused.messages] == [None]
    assert list(state["_session_agents"]) == ["shared"]


@pytest.mark.asyncio
async def test_checkpoint_rebuilds_old_prompt_with_current_workers(monkeypatch):
    agent = LoopOrchestrationAgent(db=InMemoryDb(), id="snapshot-checkpoint")
    state = {
        "_session_agents": _workers("new"),
        "task_toolkit_state": {"plan_steps": [{
            "step_id": "pending", "status": "pending", "agent_id": "old",
            "candidate_agent_ids": ["old", "new"],
        }]},
    }
    restored = RunOutput(
        session_id="snapshot-checkpoint:loop", run_id="restored",
        messages=[
            Message(role="system", content="rules"),
            Message(role="system", name="available_agents", content="<available_agents/>"),
            Message(role="user", content=render_current_plan_xml("selected_agent=old") + "\nrequest"),
        ],
    )
    calls = []

    async def continue_run(self, *, run_response, run_context, **kwargs):
        calls.append(run_context)
        outgoing = run_response.messages
        assert _worker_ids(outgoing[-2].content) == ["new"]
        assert "selected_agent=old" not in outgoing[-1].content
        assert "candidates=['new']" in outgoing[-1].content
        yield run_response

    monkeypatch.setattr(Agent, "acontinue_run", continue_run)
    async for _event in agent.acontinue_from_checkpoint(
        run_response=restored, session_state=state, workflow_id="workflow",
        workflow_run_id="restored-workflow", continuation_text=None, user_id=None,
    ):
        pass
    assert list(calls[0].dependencies[WORKER_SNAPSHOT_DEPENDENCY]) == ["new"]
