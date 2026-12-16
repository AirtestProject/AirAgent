# coding=utf-8
"""opencode HITL 适配器在 agno 3.x 上的回归测试。

被测代码位于 ``cloudagent_sandbox/agno-agent-main``（沙箱内 AgentOS 实例），不随主项目
部署，但必须与沙箱 venv 中的 agno 版本（3.1.12）匹配，因此这里直接用当前 venv 的 agno
加载它。

覆盖 agno 3 升级后暴露出的三类问题：

1. run 必须写入独立 runs 表（``upsert_session`` 自 agno 3 起只写 session 行）；
2. 暂停必须先落库再发 ``RunPausedEvent``，否则客户端紧接着的 ``/continue`` 读不到记录；
3. ``/continue`` 的 ``background=True`` 分支要求产出 SSE 字符串，否则路由侧断流。

不启动 opencode：桩子类只替换 chat 事件源与 question 回复，``_arun_stream``、
``acontinue_run``、落库逻辑与 AgentOS 路由都是真实代码。
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, Iterator, List
from uuid import uuid4

import httpx
import pytest

_SANDBOX_AGENT_DIR = Path(__file__).resolve().parents[1] / "cloudagent_sandbox" / "agno-agent-main"
if str(_SANDBOX_AGENT_DIR) not in sys.path:
    sys.path.insert(0, str(_SANDBOX_AGENT_DIR))

from agno.db.sqlite import SqliteDb  # noqa: E402
from agno.models.response import ToolExecution  # noqa: E402
from agno.os import AgentOS  # noqa: E402
from agno.run.agent import RunContentEvent, RunPausedEvent  # noqa: E402
from agno.run.requirement import RunRequirement  # noqa: E402
from agno.tools.function import UserFeedbackOption, UserFeedbackQuestion  # noqa: E402

import hitl_opencode_agent as opencode_agent  # noqa: E402

# 测试需要直接构造适配器的进程内运行态（_LiveRun）来模拟 opencode 的 question 暂停，
# 生产代码不应引用该私有类型。
_LiveRun = opencode_agent._LiveRun

_QUESTION = {
    "question": "用哪个包管理器？",
    "header": "包管理器",
    "options": [{"label": "uv", "description": "fast"}, {"label": "pip"}],
    "multiple": False,
}


class _DummyClient:
    """替代 AsyncOpencode：适配器只用到 close()。"""

    async def close(self) -> None:
        return None


class StubOpencodeAgent(opencode_agent.HITLOpencodeAgent):
    """受控事件源：先输出一段文本，按 ``pause_at_start`` 决定结尾是否暂停等用户回答。"""

    pause_at_start = True

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        # 续跑时 reply 的答案，供断言使用
        self.replied_answers: List[List[str]] = []
        self._current_live: Any = None

    async def _arun_adapter_stream(self, input: Any, *, history: Any = None, **kwargs: Any):
        run_id = kwargs.get("run_id") or str(uuid4())
        session_id = kwargs.get("session_id") or str(uuid4())
        loop = asyncio.get_running_loop()
        live = _LiveRun(
            run_id=run_id,
            user_id=kwargs.get("user_id"),
            input_text=str(input),
            opencode_session_id="ses_stub",
            event_queue=asyncio.Queue(),
            question_future=loop.create_future(),
            answer_future=loop.create_future(),
        )
        live.client = _DummyClient()  # type: ignore[attr-defined]
        live.accumulated_content = "working"
        self._current_live = live
        self._live_runs[session_id] = live

        yield RunContentEvent(
            run_id=run_id,
            agent_id=self.get_id(),
            agent_name=self.name or "",
            session_id=session_id,
            content="working",
        )
        if not self.pause_at_start:
            self._live_runs.pop(session_id, None)
            return

        # 模拟 opencode 的 question 工具：服务端已把 chat 挂在 deferred 上等回复
        live.pending_request_id = "que_stub_1"
        live.pending_questions_in_order = [_QUESTION]
        live.pending_question = {"question": "question", "questions": [_QUESTION]}
        live.question_future.set_result(live.pending_question)

        tool_exec = self._build_pause_tool_execution(live)
        requirement = RunRequirement(tool_execution=tool_exec)
        yield RunPausedEvent(
            run_id=run_id,
            agent_id=self.get_id(),
            agent_name=self.name or "",
            session_id=session_id,
            tools=[tool_exec],
            requirements=[requirement],
        )

    async def _reply_to_question(self, request_id: str, answers: List[List[str]]) -> None:
        """替代真实 HTTP 回复：记录答案并推入后续事件，驱动真实的 drain 逻辑。"""
        self.replied_answers.append(answers)
        live = self._current_live
        assert live is not None
        live.accumulated_content += " done"
        session_id = next(sid for sid, value in self._live_runs.items() if value is live)
        await live.event_queue.put(
            RunContentEvent(
                run_id=live.run_id,
                agent_id=self.get_id(),
                agent_name=self.name or "",
                session_id=session_id,
                content=" done",
            )
        )
        await live.event_queue.put(None)


@pytest.fixture()
def db_file() -> Iterator[str]:
    """每个用例一个独立 SQLite 文件（不依赖 pytest 的 tmp_path，便于受限环境运行）。"""
    path = Path(tempfile.gettempdir()) / f"opencode-agno3-{uuid4().hex}.db"
    try:
        yield str(path)
    finally:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


def _stub_agent(db: SqliteDb, *, pause_at_start: bool) -> StubOpencodeAgent:
    agent = StubOpencodeAgent(
        name="Opencode Agent",
        provider_id="openai",
        model_id="deepseek-flash",
        db=db,
    )
    agent.pause_at_start = pause_at_start
    return agent


def _http(db: SqliteDb, agent: StubOpencodeAgent) -> httpx.AsyncClient:
    app = AgentOS(agents=[agent], db=db).get_app()
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", timeout=30
    )


async def _post_stream(
    http: httpx.AsyncClient, path: str, data: Dict[str, str]
) -> List[Dict[str, Any]]:
    """POST 一个 SSE 端点，按事件聚合返回 ``[{"event": ..., "data": ...}]``。"""
    frames: List[Dict[str, Any]] = []
    async with http.stream("POST", path, data=data) as response:
        assert response.status_code == 200, await response.aread()
        event_name = None
        async for line in response.aiter_lines():
            if line.startswith("event:"):
                event_name = line[len("event:"):].strip()
            elif line.startswith("data:"):
                raw = line[len("data:"):].strip()
                try:
                    payload = json.loads(raw)
                except json.JSONDecodeError:
                    payload = {}
                frames.append({"event": event_name, "data": payload})
    return frames


def _run_id_of(frames: List[Dict[str, Any]], event: str) -> str:
    return next(frame["data"]["run_id"] for frame in frames if frame["event"] == event)


def _tools_payload() -> str:
    """前端回传的 tools：已选中 uv。"""
    tool = ToolExecution(
        tool_call_id="que_stub_1",
        tool_name="question",
        tool_args={"questions": [_QUESTION]},
        requires_user_input=True,
        user_feedback_schema=[
            UserFeedbackQuestion(
                question=_QUESTION["question"],
                header=_QUESTION["header"],
                options=[UserFeedbackOption(label="uv"), UserFeedbackOption(label="pip")],
                multi_select=False,
                selected_options=["uv"],
            )
        ],
        answered=True,
    )
    return json.dumps([tool.to_dict()])


@pytest.mark.asyncio
async def test_completed_run_is_persisted_and_next_turn_works(db_file: str) -> None:
    """agno 3：run 必须进 runs 表，否则历史丢失、后续轮次无从续接。"""
    db = SqliteDb(db_file=db_file)
    agent = _stub_agent(db, pause_at_start=False)
    session_id = str(uuid4())

    async with _http(db, agent) as http:
        for turn in (1, 2):
            frames = await _post_stream(
                http,
                "/agents/opencode-agent/runs",
                {"message": f"turn {turn}", "stream": "true", "session_id": session_id},
            )
            assert [frame["event"] for frame in frames][-1] == "RunCompleted"

    session = await agent.aget_session(session_id)
    assert session is not None
    runs = list(session.runs or [])
    assert [getattr(run.status, "value", run.status) for run in runs] == ["COMPLETED", "COMPLETED"]
    assert [run.content for run in runs] == ["working", "working"]
    # messages 是 agno 3 提取会话历史的依据
    assert all(run.messages for run in runs)
    # AgentOS 会强制 store_events=True，事件应随 run 落库以支持回放
    assert all(run.events for run in runs)


@pytest.mark.asyncio
async def test_paused_run_is_persisted_with_requirements(db_file: str) -> None:
    """暂停：RunPaused 事件对外可见的同时，库里必须已有一条 paused run。"""
    db = SqliteDb(db_file=db_file)
    agent = _stub_agent(db, pause_at_start=True)
    session_id = str(uuid4())

    async with _http(db, agent) as http:
        frames = await _post_stream(
            http,
            "/agents/opencode-agent/runs",
            {"message": "初始化项目", "stream": "true", "session_id": session_id},
        )

    paused_frame = next(frame for frame in frames if frame["event"] == "RunPaused")
    feedback = paused_frame["data"]["tools"][0]["user_feedback_schema"]
    assert feedback[0]["question"] == _QUESTION["question"]
    assert [option["label"] for option in feedback[0]["options"]] == ["uv", "pip"]
    assert paused_frame["data"]["requirements"][0]["tool_execution"]["tool_call_id"] == "que_stub_1"

    session = await agent.aget_session(session_id)
    assert session is not None
    run = (session.runs or [])[0]
    assert getattr(run.status, "value", run.status) == "PAUSED"
    assert run.content == "working"
    assert len(run.requirements or []) == 1
    assert run.requirements[0].tool_execution.tool_name == opencode_agent.ASK_USER_TOOL
    assert run.messages


@pytest.mark.asyncio
async def test_continue_resolves_answers_and_completes_run(db_file: str) -> None:
    """续跑：答案取自前端回传的 tools，完成后 run 状态与内容都要更新。"""
    db = SqliteDb(db_file=db_file)
    agent = _stub_agent(db, pause_at_start=True)
    session_id = str(uuid4())

    async with _http(db, agent) as http:
        frames = await _post_stream(
            http,
            "/agents/opencode-agent/runs",
            {"message": "初始化项目", "stream": "true", "session_id": session_id},
        )
        run_id = _run_id_of(frames, "RunPaused")

        continued = await _post_stream(
            http,
            f"/agents/opencode-agent/runs/{run_id}/continue",
            {"tools": _tools_payload(), "stream": "true", "session_id": session_id},
        )

    assert [frame["event"] for frame in continued] == ["RunContinued", "RunContent", "RunCompleted"]
    assert agent.replied_answers == [[["uv"]]]
    session = await agent.aget_session(session_id)
    assert session is not None
    run = (session.runs or [])[0]
    assert getattr(run.status, "value", run.status) == "COMPLETED"
    assert run.content == "working done"


@pytest.mark.asyncio
async def test_continue_with_background_yields_sse_strings(db_file: str) -> None:
    """background=True 的 /continue 由 resumable 流式器直接转发产出，必须是 SSE 字符串。"""
    db = SqliteDb(db_file=db_file)
    agent = _stub_agent(db, pause_at_start=True)
    session_id = str(uuid4())

    async with _http(db, agent) as http:
        frames = await _post_stream(
            http,
            "/agents/opencode-agent/runs",
            {"message": "初始化项目", "stream": "true", "background": "true", "session_id": session_id},
        )
        run_id = _run_id_of(frames, "RunPaused")

        continued = await _post_stream(
            http,
            f"/agents/opencode-agent/runs/{run_id}/continue",
            {
                "tools": _tools_payload(),
                "stream": "true",
                "background": "true",
                "session_id": session_id,
            },
        )

    assert [frame["event"] for frame in continued] == ["RunContinued", "RunContent", "RunCompleted"]
    session = await agent.aget_session(session_id)
    assert session is not None
    run = (session.runs or [])[0]
    assert getattr(run.status, "value", run.status) == "COMPLETED"


@pytest.mark.asyncio
async def test_new_turn_while_paused_is_refused(db_file: str) -> None:
    """暂停中的 run 占用 session：新 turn 应得到明确报错，而不是并发写同一份 live 状态。"""
    db = SqliteDb(db_file=db_file)
    agent = _stub_agent(db, pause_at_start=True)
    session_id = str(uuid4())

    async with _http(db, agent) as http:
        first = await _post_stream(
            http,
            "/agents/opencode-agent/runs",
            {"message": "初始化项目", "stream": "true", "session_id": session_id},
        )
        run_id = _run_id_of(first, "RunPaused")

        second = await _post_stream(
            http,
            "/agents/opencode-agent/runs",
            {"message": "再说一句", "stream": "true", "session_id": session_id},
        )
        assert [frame["event"] for frame in second] == ["RunError"]
        assert "already has run" in second[0]["data"]["content"]

        # 暂停中的 run 仍可正常续跑
        continued = await _post_stream(
            http,
            f"/agents/opencode-agent/runs/{run_id}/continue",
            {"tools": _tools_payload(), "stream": "true", "session_id": session_id},
        )

    assert [frame["event"] for frame in continued] == ["RunContinued", "RunContent", "RunCompleted"]


@pytest.mark.asyncio
async def test_continue_non_stream_returns_persisted_run(db_file: str) -> None:
    """非流式续跑：返回落库后的 RunOutput（依赖 3.x 的 run 写入路径）。"""
    db = SqliteDb(db_file=db_file)
    agent = _stub_agent(db, pause_at_start=True)
    session_id = str(uuid4())

    async with _http(db, agent) as http:
        frames = await _post_stream(
            http,
            "/agents/opencode-agent/runs",
            {"message": "初始化项目", "stream": "true", "session_id": session_id},
        )
        run_id = _run_id_of(frames, "RunPaused")

    updated_tools = [ToolExecution.from_dict(item) for item in json.loads(_tools_payload())]
    run_output = await agent.acontinue_run(
        run_id=run_id,
        updated_tools=updated_tools,
        session_id=session_id,
        stream=False,
    )
    assert getattr(run_output.status, "value", run_output.status) == "COMPLETED"
    assert run_output.content == "working done"


def test_continue_rejects_unsupported_modes(db_file: str) -> None:
    """fork/regenerate/continue_from 依赖 agno 重建对话，必须显式拒绝而不是静默忽略。"""
    db = SqliteDb(db_file=db_file)
    agent = _stub_agent(db, pause_at_start=True)

    with pytest.raises(ValueError):
        agent.acontinue_run(run_id="run-1", session_id="session-1", fork=True, stream=True)
    with pytest.raises(ValueError):
        agent.acontinue_run(run_id="run-1", session_id="session-1", regenerate=True, stream=True)
    with pytest.raises(ValueError):
        agent.acontinue_run(run_id="run-1", session_id="session-1", continue_from=0, stream=True)


def test_sdk_identifier_uses_sdk_name(db_file: str) -> None:
    """agno 3：集成标识用类属性 ``_sdk_name`` 声明，``framework`` 只是指向 sdk 的只读别名。"""
    db = SqliteDb(db_file=db_file)
    agent = _stub_agent(db, pause_at_start=False)

    assert agent.sdk == "opencode-sdk-hitl"
    assert agent.framework == agent.sdk
    # 不能再把 framework 声明成 dataclass 字段：那会遮蔽基类别名属性并让 sdk 走 legacy 回退
    assert "framework" not in {item.name for item in dataclasses.fields(agent)}
    assert "framework" not in vars(agent)
