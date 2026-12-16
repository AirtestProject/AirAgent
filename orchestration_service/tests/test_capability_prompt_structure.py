"""工具调用说明归所属 Toolkit 管理。"""

import pytest

from agents.capabilities import tool_names
from agents.loop_orchestration_agent import LoopOrchestrationAgent


@pytest.fixture
def main_agent():
    """构造主 Agent 以检查其基础指令与工具说明。"""
    return LoopOrchestrationAgent(db=None, id="main-agent")


def test_base_prompt_has_no_tool_names(main_agent):
    """主 Agent 的基础指令不绑定具体工具。"""
    names = set().union(*(tool_names(tool) for tool in main_agent.tools))
    assert names
    assert all(f"`{name}`" not in main_agent.instructions for name in names)
    assert "不得臆测" in main_agent.instructions


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("user_control_flow_tools", ("get_user_input", "field_description", "不重复已完成步骤")),
        ("user_feedback_tools", ("ask_user", "2–4 个选项", "不重复已完成步骤")),
        ("wait_tools", ("严禁用 `wait` 等用户回答",)),
        ("workspace_tools", ("query_group_workspace=True",)),
        ("qa_platform_knowledge_tools", ("<doc_links>",)),
        ("sandbox_tools", ("不得用 `sandbox_bash` 复测",)),
        ("scheduled_task_tools", ("`create_scheduled_task`",)),
    ],
)
def test_toolkit_owns_instruction(main_agent, name, expected):
    """用于决策和校验的说明随所属工具集启用。"""
    toolkit = next(tool for tool in main_agent.tools if tool.name == name)
    assert toolkit.add_instructions
    for phrase in expected:
        assert phrase in toolkit.instructions
        assert phrase not in main_agent.instructions
