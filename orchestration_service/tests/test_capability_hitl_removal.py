"""HITL（移除型）能力开关的验收与端到端回归测试。

覆盖：
- 关闭时工具列表与 schema 不含 `get_user_input` / `ask_user`，其它工具 schema 逐字不变；
- 关闭态本轮不产生暂停（缺信息任务以文本说明收尾）；
- 模型凭空生成已移除工具调用时得到"工具不存在"结果（不执行、不暂停、配对保持）；
- 继承脱离 workflow 直接跑 `arun`，并断言以 loop 会话 id 调用了 `aget_session`；
- 脏值降级（非 dict / 非 bool → 默认全开 + 告警，请求不失败）；
- 同会话并发 run 以最后一次写入为准（判定日志可事后追溯）；
- HITL 续跑轮的工具装配与生效状态一致（additional_input 保持 None，不重建尾部块）。
"""

import copy
import logging
import os
import sys
from types import SimpleNamespace

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

os.environ.setdefault("SANDBOX_SERVER", "http://localhost:1")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://localhost:1")

import pytest  # noqa: E402
from agno.db.sqlite import SqliteDb  # noqa: E402
from agno.models.message import Message  # noqa: E402
from agno.models.openai import OpenAIChat  # noqa: E402
from agno.models.response import ModelResponse, ModelResponseEvent  # noqa: E402
from agno.run.agent import RunOutput  # noqa: E402
from agno.run.base import RunStatus  # noqa: E402

from agents.capabilities import (  # noqa: E402
    CAPABILITY_FEATURE_KEY,
    CapabilityStateError,
    normalize_feature_state,
)

HITL_TOOLS = {"get_user_input", "ask_user"}


def _function_map(agent) -> dict[str, object]:
    """收集主 Agent 当前装配的 Function（name -> Function）。"""
    functions: dict[str, object] = {}
    seen: set[int] = set()
    for tool in agent.tools:
        for getter_name in ("get_functions", "get_async_functions"):
            getter = getattr(tool, getter_name, None)
            if not callable(getter):
                continue
            for name, function in (getter() or {}).items():
                if id(function) not in seen:
                    seen.add(id(function))
                    functions[name] = function
    return functions


def _model_tool_names(captured_tools) -> set[str]:
    """从发给模型的 tools 参数中提取工具名（防御式，兼容 dict / 对象形态）。"""
    names: set[str] = set()
    for tool in captured_tools or []:
        if isinstance(tool, dict):
            function = tool.get("function") or {}
            name = function.get("name") or tool.get("name")
        else:
            name = getattr(tool, "name", None) or (
                getattr(getattr(tool, "function", None), "name", None)
            )
        if name:
            names.add(name)
    return names


def _make_agent(db):
    """构造离线主 Agent（隔离外部模型与压缩）。"""
    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    agent = LoopOrchestrationAgent(db=db, id="main-agent")
    agent.model = OpenAIChat(id="offline", api_key="offline")
    agent.fallback_config = None
    agent.checkpoint = None
    agent.compress_tool_results = False
    return agent


class TestToolListWithoutHitlTools:
    """关闭 hitl 时工具列表与 schema 的变化只发生在受控工具上。"""

    def test_removed_tools_absent_and_other_schemas_unchanged(self):
        from agents.loop_orchestration_agent import LoopOrchestrationAgent

        full_agent = LoopOrchestrationAgent(db=None, id="main-agent-full")
        disabled_agent = LoopOrchestrationAgent(db=None, id="main-agent-disabled")

        full_map = _function_map(full_agent)
        assert HITL_TOOLS <= set(full_map)

        disabled_agent._apply_capability_tools({"hitl": False, "multimodal": True})
        disabled_map = _function_map(disabled_agent)

        assert not (HITL_TOOLS & set(disabled_map))
        # 其它工具的 schema 逐字不变（同一 Function 对象未被改动）
        for name, function in disabled_map.items():
            assert function.to_dict() == full_map[name].to_dict(), name


class TestDisabledRunDoesNotPause:
    """关闭态运行：不暂停、不等待用户响应、模型拿到的工具不含 HITL 工具。"""

    @pytest.mark.asyncio
    async def test_missing_info_task_completes_with_text(self, monkeypatch, tmp_path):
        captured = {}

        async def respond(self, messages, **kwargs):
            captured["tools"] = kwargs.get("tools")
            yield ModelResponse(
                content="缺少完成任务所需的目标文件路径，无法继续，请补充后重试。",
                event=ModelResponseEvent.assistant_response.value,
            )

        monkeypatch.setattr(OpenAIChat, "aresponse_stream", respond)

        db = SqliteDb(db_file=str(tmp_path / "hitl-off.db"))
        agent = _make_agent(db)
        final = None
        async for event in agent.arun(
            "帮我查这个文件的数据",
            session_id="sess-cap-off:loop",
            session_state={CAPABILITY_FEATURE_KEY: {"hitl": False}},
            stream=True,
            yield_run_output=True,
        ):
            if isinstance(event, RunOutput):
                final = event

        assert final is not None
        assert final.status == RunStatus.completed
        assert final.content and "缺少" in str(final.content)
        names = _model_tool_names(captured["tools"])
        assert not (HITL_TOOLS & names)
        # 其它工具仍在（避免"全部工具被移除"的假阳性）
        assert "task_update_plan_tool" in names
        db.db_engine.dispose()


class TestHallucinatedRemovedToolCall:
    """模型凭空生成已移除工具的调用：得到"工具不存在"结果，不执行、不暂停。"""

    def test_removed_tool_call_yields_error_result_and_keeps_pairing(self):
        from agents.loop_orchestration_agent import LoopOrchestrationAgent

        agent = LoopOrchestrationAgent(db=None, id="main-agent")
        agent._apply_capability_tools({"hitl": False, "multimodal": True})
        functions = _function_map(agent)

        assistant_message = Message(
            role="assistant",
            tool_calls=[
                {
                    "id": "hallucinated-call",
                    "type": "function",
                    "function": {"name": "get_user_input", "arguments": "{}"},
                }
            ],
        )
        messages: list[Message] = []
        calls = agent.model.get_function_calls_to_run(
            assistant_message, messages, functions=functions
        )
        # 不构造 FunctionCall（不执行、不会触发暂停），并写入错误 tool 结果保持配对
        assert calls == []
        assert len(messages) == 1
        assert messages[0].role == "tool"
        assert messages[0].tool_call_id == "hallucinated-call"
        assert "does not exist" in str(messages[0].content)


class TestInheritanceAcrossRequests:
    """继承：脱离 workflow 直接跑 arun，未传 _feature 时沿用上一轮。"""

    @pytest.mark.asyncio
    async def test_second_run_inherits_disabled_state(self, monkeypatch, tmp_path):
        captured = []

        async def respond(self, messages, **kwargs):
            captured.append(kwargs.get("tools"))
            yield ModelResponse(
                content="已收到任务。",
                event=ModelResponseEvent.assistant_response.value,
            )

        monkeypatch.setattr(OpenAIChat, "aresponse_stream", respond)

        db = SqliteDb(db_file=str(tmp_path / "hitl-inherit.db"))
        # 第一轮：显式关闭 hitl
        first = _make_agent(db)
        async for _ in first.arun(
            "第一轮任务",
            session_id="sess-cap-inherit:loop",
            session_state={CAPABILITY_FEATURE_KEY: {"hitl": False}},
            stream=True,
        ):
            pass

        # 第二轮：新的请求级副本（不传 _feature），spy aget_session 的入参
        second = _make_agent(db)
        session_ids = []
        original_aget_session = second.aget_session

        async def spy_aget_session(*, session_id):
            session_ids.append(session_id)
            return await original_aget_session(session_id=session_id)

        second.aget_session = spy_aget_session
        async for _ in second.arun(
            "第二轮任务",
            session_id="sess-cap-inherit:loop",
            session_state={},
            stream=True,
        ):
            pass

        # 以 loop 会话 id 调用了 aget_session（不重复拼接 ":loop"）
        assert "sess-cap-inherit:loop" in session_ids
        assert not any(sid.endswith(":loop:loop") for sid in session_ids)
        # 继承生效：第二轮模型拿到的工具仍不含 HITL 工具
        assert not (HITL_TOOLS & _model_tool_names(captured[1]))
        db.db_engine.dispose()


class TestDirtyValuesDegrade:
    """脏值：非 dict / 非 bool → 默认全开 + 告警，请求不失败。"""

    def test_normalize_degrades(self):
        assert normalize_feature_state("garbage") == {}
        assert normalize_feature_state({"hitl": "false"}) == {}
        assert normalize_feature_state({"unknown_cap": False}) == {}

    @pytest.mark.asyncio
    async def test_dirty_feature_run_succeeds_all_open(self, monkeypatch, tmp_path):
        captured = {}

        async def respond(self, messages, **kwargs):
            captured["tools"] = kwargs.get("tools")
            yield ModelResponse(
                content="已收到任务。",
                event=ModelResponseEvent.assistant_response.value,
            )

        monkeypatch.setattr(OpenAIChat, "aresponse_stream", respond)

        db = SqliteDb(db_file=str(tmp_path / "hitl-dirty.db"))
        agent = _make_agent(db)
        final = None
        async for event in agent.arun(
            "任务",
            session_id="sess-cap-dirty:loop",
            session_state={CAPABILITY_FEATURE_KEY: "garbage"},
            stream=True,
            yield_run_output=True,
        ):
            if isinstance(event, RunOutput):
                final = event

        assert final is not None and final.status == RunStatus.completed
        assert HITL_TOOLS <= _model_tool_names(captured["tools"])
        db.db_engine.dispose()


class TestConcurrentLastWriterWins:
    """同一会话并发 run：以最后一次写入为准；判定留痕可事后追溯。"""

    @pytest.mark.asyncio
    async def test_last_writer_wins_with_decision_log(self):
        agent = _make_agent(db=None)

        # 并发 run A：关闭 hitl（回写共享会话态）；随后 run B：重新开启（后写覆盖）
        session_state = {CAPABILITY_FEATURE_KEY: {"hitl": False}}
        current_a, previous_a, source_a = await agent._resolve_and_stamp_feature_state(
            session_id="sess-cap-conc:loop",
            session_state=session_state,
        )
        session_state[CAPABILITY_FEATURE_KEY] = {"hitl": True}
        current_b, previous_b, source_b = await agent._resolve_and_stamp_feature_state(
            session_id="sess-cap-conc:loop",
            session_state=session_state,
        )

        # 最后一次写入生效
        assert session_state[CAPABILITY_FEATURE_KEY] == current_b
        assert current_b == {"hitl": True, "multimodal": True}
        assert source_a == "请求参数"
        assert source_b == "请求参数"

        # 两轮判定均留痕（previous/current/source/action），可事后判定交叉覆盖
        agno_logger = logging.getLogger("agno")
        records: list = []

        class _Handler(logging.Handler):
            def emit(self, record):
                records.append(record)

        handler = _Handler(level=logging.DEBUG)
        agno_logger.addHandler(handler)
        old_level = agno_logger.level
        agno_logger.setLevel(logging.DEBUG)
        # 两轮判定均无翻转（A 沿用、B 沿用各自请求值），只产生 DEBUG 记录，
        # 需临时开启 agno debug 门控
        from agno.utils.log import set_log_level_to_debug, set_log_level_to_info

        set_log_level_to_debug()
        try:
            agent._log_capability_decisions(
                current=current_a,
                previous=previous_a,
                source=source_a,
                session_id="sess-cap-conc:loop",
                session_state={},
            )
            agent._log_capability_decisions(
                current=current_b,
                previous=previous_b,
                source=source_b,
                session_id="sess-cap-conc:loop",
                session_state={},
            )
        finally:
            set_log_level_to_info()
            agno_logger.removeHandler(handler)
            agno_logger.setLevel(old_level)

        messages = [record.message for record in records if "能力开关判定" in record.message]
        assert len(messages) >= 2
        assert any("current=False" in message for message in messages)
        assert any("current=True" in message for message in messages)
        assert all("session_id=sess-cap-conc:loop" in message for message in messages)


class TestContinueKeepsPausedRoundAssembly:
    """续跑使用与会话能力开关一致的工具列表。"""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("from_checkpoint", [False, True])
    async def test_continue_filters_disabled_tools(self, monkeypatch, tmp_path, from_checkpoint):
        from agno.models.response import ToolExecution
        from agno.run.agent import RunInput
        from agno.run.base import RunContext
        from agno.run.requirement import RunRequirement
        from agno.session.agent import AgentSession
        from agno.tools.function import UserInputField

        captured = {}

        async def respond(self, messages, **kwargs):
            captured["tools"] = kwargs.get("tools")
            yield ModelResponse(
                content="已按用户输入完成。",
                event=ModelResponseEvent.assistant_response.value,
            )

        monkeypatch.setattr(OpenAIChat, "aresponse_stream", respond)

        db = SqliteDb(db_file=str(tmp_path / "hitl-continue.db"))
        agent = _make_agent(db)
        tool = ToolExecution(
            tool_call_id="hitl-call",
            tool_name="get_user_input",
            requires_user_input=True,
        )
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
        requirement = RunRequirement(tool_execution=tool)
        paused = RunOutput(
            run_id="paused-run",
            session_id="sess-cap-cont:loop",
            agent_id=agent.id,
            user_id="user",
            status=RunStatus.paused,
            input=RunInput(input_content="第一轮任务"),
            messages=[
                Message(role="user", content="第一轮任务"),
                Message(
                    role="assistant",
                    tool_calls=[
                        {
                            "id": "hitl-call",
                            "type": "function",
                            "function": {"name": "get_user_input", "arguments": "{}"},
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
                runs=[copy.deepcopy(paused)],
                created_at=1,
            )
        )
        answered = copy.deepcopy(requirement)
        answered.provide_user_input({"city": "北京"})

        run_response = copy.deepcopy(paused)
        run_response.requirements = [answered]
        run_response.status = RunStatus.paused

        session_state = {CAPABILITY_FEATURE_KEY: {"hitl": False, "multimodal": False}}
        if from_checkpoint:
            stream = agent.acontinue_from_checkpoint(
                run_response=run_response,
                session_state=session_state,
                workflow_id="wf",
                workflow_run_id="wf-run",
                continuation_text=None,
                user_id="user",
            )
        else:
            stream = agent.acontinue_run(
                run_response=run_response,
                run_context=RunContext(
                    run_id=run_response.run_id,
                    session_id=run_response.session_id,
                    user_id="user",
                    session_state=session_state,
                ),
                stream=True,
            )
        async for _ in stream:
            pass

        disabled_tools = HITL_TOOLS | {"call_multimodal_subagent"}
        assert not (disabled_tools & _model_tool_names(captured["tools"]))
        assert agent.additional_input is None
        db.db_engine.dispose()
