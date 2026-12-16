# coding=utf-8
"""``available_agents`` 清单的 ``priority`` 标注与提示词口径测试。

背景：清单原先输出原始 ``visible_scope``（含他人邮箱与项目名）。模型据此也做不出
比运行期保底判定更优的选择，因此改为只输出派生的 ``priority`` 属性
（high / normal / low），模型据此把候选从高到低排列。

覆盖：
- 三档判定：用户邮箱命中 → high（大小写不敏感）、项目名命中 → normal、public → low；
- 未命中（缺 project / user 上下文）→ low，保证三档标签齐备；
- 渲染结果不再出现 ``visible_scope``，也不再泄漏他人邮箱（项目代号仍经 ``agent_id``
  出现，那是模型委派所必需的）；
- 逐个 agent 核对 ``priority`` 归属（属性整体错位也必须被抓住）；
- ``build_available_agents_message`` 把项目与邮箱透传到渲染。

渲染唯一入口是 ``workflow.prompts.orchestration.build_available_agents_message``：
``utils.render.render_agents_xml`` 同构副本已删除，测试统一走公共门面。
"""

from __future__ import annotations

import re

import pytest

from schema.agent_info import AgentInfo
from workflow.agent_filter import (
    PRIORITY_HIGH,
    PRIORITY_LOW,
    PRIORITY_NORMAL,
    agent_priority,
)
from workflow.prompts.orchestration import build_available_agents_message


def _agent(agent_id: str = "grp-w1", **overrides) -> AgentInfo:
    base = {
        "agent_id": agent_id,
        "name": agent_id,
        "version": "1.0",
        "endpoint": "http://dw.test/agents/w1",
        "description": "负责生成测试用例",
        "visible_scope": ["public"],
    }
    base.update(overrides)
    return AgentInfo(**base)


@pytest.mark.parametrize(
    ("scope", "project", "user_identifier", "expected"),
    [
        # 用户专属：大小写不敏感命中邮箱条目
        (["p1", "A@X.com"], "p1", "a@x.com", PRIORITY_HIGH),
        (["a@x.com"], None, "a@x.com", PRIORITY_HIGH),
        # 项目专属
        (["p1", "other@x.com"], "p1", "a@x.com", PRIORITY_NORMAL),
        (["p1"], "p1", None, PRIORITY_NORMAL),
        # public
        (["public"], "p1", "a@x.com", PRIORITY_LOW),
        # 未命中：缺上下文时降级为最低档，标签仍齐备
        (["p1"], None, None, PRIORITY_LOW),
        (["p9"], "p1", "a@x.com", PRIORITY_LOW),
    ],
)
def test_agent_priority_levels(scope, project, user_identifier, expected) -> None:
    """三档优先级判定与降级口径。"""
    assert agent_priority(_agent(visible_scope=scope), project, user_identifier) == expected


def _priority_by_agent_id(rendered: str) -> dict[str, str]:
    """从清单里提取 ``agent_id → priority`` 映射，用于逐个核对属性归属。"""
    result: dict[str, str] = {}
    for attrs in re.findall(r"<agent\b([^>]*)>", rendered):
        id_match = re.search(r'\bid="([^"]*)"', attrs)
        priority_match = re.search(r'\bpriority="([^"]*)"', attrs)
        if id_match and priority_match:
            result[id_match.group(1)] = priority_match.group(1)
    return result


def test_render_marks_priority_per_agent_and_hides_other_emails() -> None:
    """逐个 agent 核对 priority 归属；他人邮箱不得进入提示词。

    项目代号仍会经 ``agent_id``（站点按 ``{group_name}-{name}`` 拼装）出现在清单里，
    不在"不再泄漏"之列；本次去掉的是原始可见范围，它会把他人邮箱一并带进上下文。
    """
    workers = [
        _agent("p1-user-agent", visible_scope=["p1", "ME@EXAMPLE.COM"]),
        _agent("p1-proj-agent", visible_scope=["p1", "someone-else@example.com"]),
        _agent("p7-public-agent", visible_scope=["public"]),
    ]
    current_user = "me@EXAMPLE.com"
    expected = {
        "p1-user-agent": "high",
        "p1-proj-agent": "normal",
        "p7-public-agent": "low",
    }

    rendered = build_available_agents_message(
        workers, project="p1", user_identifier=current_user
    ).content

    # 逐个核对归属：标签整体错位、张冠李戴都必须失败
    assert _priority_by_agent_id(rendered) == expected
    # 原始可见范围（含他人邮箱与当前用户自己的邮箱）不得进入提示词
    assert "visible_scope" not in rendered
    assert "someone-else@example.com" not in rendered
    assert "ME@EXAMPLE.COM" not in rendered


def test_available_agents_message_passes_priority_context() -> None:
    """注入消息把项目与邮箱透传给渲染，缺省上下文时全部为 low。"""
    worker = _agent("w-project", visible_scope=["p1"])

    with_context = build_available_agents_message(
        [worker], project="p1", user_identifier="me@example.com"
    )
    without_context = build_available_agents_message([worker])

    assert with_context.name == "available_agents"
    assert 'id="w-project" priority="normal"' in with_context.content
    assert 'id="w-project" priority="low"' in without_context.content
