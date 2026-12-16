# coding=utf-8
"""第二轮起每轮对话开始前向主 Agent 上下文注入最新计划状态的测试。

覆盖：
- ``build_orchestration_prompt_for_agent`` 的 ``plan_detail`` 渲染：提供计划时注入
  ``<current_plan>`` XML 块（与其他运行时上下文块结构一致），未提供时省略。
- ``workflow.load_persisted_plan_state`` 从 loop 主 Agent 持久化会话预加载上一轮
  遗留计划：plan_steps 非空返回快照；无会话 / 无计划 / 计划为空 / loop_agent 为
  None / 读取失败时返回 None（静默降级）。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import asyncio
from xml.etree import ElementTree

from agents.loop_orchestration_agent import build_orchestration_prompt_for_agent
from schema.task import InputPart, TaskContext
from tools.task_tools import TaskToolkit
from workflow.orchestration_workflow import load_persisted_plan_state


def _task_context(text: str = "生成竞品价格对比报告") -> TaskContext:
    return TaskContext(
        trace_id="trace_sess",
        request_id="req_1",
        session_id="sess_1",
        user_id="u1",
        source="chat",
        inputs=[InputPart(type="text", text=text)],
    )


def _extract_plan_block(prompt: str) -> str:
    """截取 prompt 中的 ``<current_plan>`` 块，便于校验其内部结构。"""
    start = prompt.index("<current_plan")
    end = prompt.index("</current_plan>") + len("</current_plan>")
    return prompt[start:end]


# ── build_orchestration_prompt_for_agent ──


def test_build_prompt_includes_plan_detail():
    """提供 plan_detail 时，prompt 以 <current_plan> XML 块注入计划状态。"""
    plan = (
        "当前执行计划（plan_id=p1）\n"
        "目标：生成竞品价格对比报告\n"
        "- step_1 [succeeded] selected_agent=agent_a candidates=['agent_a']: 查询"
    )
    prompt = build_orchestration_prompt_for_agent(_task_context(), plan_detail=plan)
    assert "<current_plan" in prompt
    assert "</current_plan>" in prompt
    assert "step_1 [succeeded]" in prompt
    # 计划块位于用户任务之前
    assert prompt.index("<current_plan") < prompt.index("请完成以下用户任务：")
    # 块内为合法 XML，且承载计划快照正文
    plan_element = ElementTree.fromstring(_extract_plan_block(prompt))
    assert plan_element.tag == "current_plan"
    assert "step_1 [succeeded]" in plan_element.text


def test_plan_detail_is_escaped_inside_xml_block():
    """计划描述中的 XML 敏感字符必须转义，避免破坏块边界。"""
    plan = "当前执行计划（plan_id=p1）\n- step_1 [pending] 价格 < 100 & 库存 > 0"
    prompt = build_orchestration_prompt_for_agent(_task_context(), plan_detail=plan)
    block = _extract_plan_block(prompt)
    assert "价格 < 100" not in block
    assert "价格 < 100 & 库存 > 0" in ElementTree.fromstring(block).text


def test_build_prompt_omits_plan_section_when_none():
    """未提供 plan_detail（首轮 / 无遗留计划）时不注入计划段。"""
    prompt = build_orchestration_prompt_for_agent(_task_context())
    assert "<current_plan" not in prompt


def test_format_plan_detail_callable_via_class():
    """arun 注入分支以 TaskToolkit.format_plan_detail(toolkit_state) 类级调用。

    format_plan_detail 是 @staticmethod，类级调用只传 toolkit_state 即可；
    若误写成实例方法，此处会抛 missing positional argument 的 TypeError。
    """
    toolkit_state = {
        "plan_id": "p1",
        "plan_goal": "生成竞品价格对比报告",
        "plan_steps": [
            {
                "step_id": "step_1",
                "description": "查询竞品价格",
                "status": "succeeded",
                "agent_id": "agent_a",
                "candidate_agent_ids": ["agent_a"],
                "depends_on": [],
            }
        ],
    }
    detail = TaskToolkit.format_plan_detail(toolkit_state)
    assert "当前执行计划（plan_id=p1）" in detail
    assert "step_1 [succeeded]" in detail


# ── load_persisted_plan_state ──


class _FakeSession:
    def __init__(self, session_data: dict | None):
        self.session_data = session_data


class _FakeLoopAgent:
    def __init__(self, session):
        self._session = session

    async def aget_session(self, session_id=None, user_id=None):
        return self._session


def _session_with_plan(plan_steps: list):
    return _FakeSession(
        {
            "session_state": {
                "task_toolkit_state": {"plan_id": "p1", "plan_steps": plan_steps}
            }
        }
    )


def test_load_persisted_plan_state_returns_plan():
    """plan_steps 非空时返回上一轮遗留的计划快照。"""
    agent = _FakeLoopAgent(_session_with_plan([{"step_id": "step_1"}]))
    plan = asyncio.run(load_persisted_plan_state(agent, "sess_1:loop"))
    assert plan is not None
    assert plan["plan_id"] == "p1"
    assert plan["plan_steps"] == [{"step_id": "step_1"}]


def test_load_persisted_plan_state_returns_none_for_empty_or_missing():
    """无 loop_agent / 无 session / 无计划 / 计划为空 时返回 None（静默降级）。"""
    assert asyncio.run(load_persisted_plan_state(None, "sess_1:loop")) is None
    assert (
        asyncio.run(
            load_persisted_plan_state(
                _FakeLoopAgent(_session_with_plan([{"step_id": "step_1"}])), ""
            )
        )
        is None
    )
    assert (
        asyncio.run(load_persisted_plan_state(_FakeLoopAgent(None), "sess_1:loop"))
        is None
    )
    assert (
        asyncio.run(
            load_persisted_plan_state(
                _FakeLoopAgent(_FakeSession({"session_state": {}})), "sess_1:loop"
            )
        )
        is None
    )
    assert (
        asyncio.run(
            load_persisted_plan_state(
                _FakeLoopAgent(_session_with_plan([])), "sess_1:loop"
            )
        )
        is None
    )
    assert (
        asyncio.run(
            load_persisted_plan_state(_FakeLoopAgent(_FakeSession(None)), "sess_1:loop")
        )
        is None
    )
