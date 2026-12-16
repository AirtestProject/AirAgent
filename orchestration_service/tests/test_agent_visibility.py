"""共享可见性匹配及编排过滤、执行准入的一致性测试。"""

import pytest

from digital_worker.availability import (
    WorkerUnavailableReason,
    check_worker_availability,
)
from registry.visibility import match_agent_visibility
from schema.agent_info import AgentInfo
from workflow.agent_filter import (
    PRIORITY_HIGH,
    PRIORITY_LOW,
    PRIORITY_NORMAL,
    agent_priority,
    filter_agents_by_visibility,
)


def _agent(agent_id: str, scope: list[str]) -> AgentInfo:
    """构造指定标识和可见范围的已启用数字员工。"""
    return AgentInfo(
        agent_id=agent_id,
        name=agent_id,
        version="1.0",
        endpoint=f"http://example/{agent_id}",
        visible_scope=scope,
    )


@pytest.mark.parametrize(
    ("scope", "project", "user_identifier", "expected"),
    [
        (["public"], None, None, "public"),
        (["public"], "", "", "public"),
        (["public"], "project", "user@example.com", "public"),
        (["project"], "project", None, "project"),
        (["project"], "Project", None, None),
        (["project"], None, "project", None),
        (["project"], "", "", None),
        (["project"], "other", None, None),
        (["User@Example.com"], None, "user@example.com", "user"),
        (["user@example.com"], None, "USER@EXAMPLE.COM", "user"),
        (["user@example.com"], None, None, None),
        (["user@example.com"], None, "other@example.com", None),
        (["project", "User@Example.com"], "project", "user@example.com", "user"),
        (["project", "user@example.com"], "project", "other@example.com", "project"),
    ],
)
def test_visibility_rules_are_shared(
    scope, project, user_identifier, expected,
) -> None:
    """匹配类别、候选过滤、可执行性和提示词标签使用相同规则。"""
    agent = _agent("worker", scope)

    assert match_agent_visibility(agent, project, user_identifier) == expected
    filtered = filter_agents_by_visibility([agent], project, user_identifier)
    assert filtered == ([agent] if expected is not None else [])
    availability = check_worker_availability(
        agent, project=project, user_identifier=user_identifier,
    )
    assert availability.available is (expected is not None)
    assert availability.reason == (
        None if expected is not None else WorkerUnavailableReason.NOT_VISIBLE
    )
    expected_priority = {
        "user": PRIORITY_HIGH,
        "project": PRIORITY_NORMAL,
    }.get(expected, PRIORITY_LOW)
    assert agent_priority(agent, project, user_identifier) == expected_priority


def test_filter_keeps_scope_order_and_input_order_within_each_scope() -> None:
    """用户、项目、公开依次排列，各组内保持输入顺序并排除不可见员工。"""
    public_first = _agent("public-first", ["public"])
    project_first = _agent("project-first", ["project"])
    user_first = _agent("user-first", ["user@example.com"])
    public_second = _agent("public-second", ["public"])
    project_second = _agent("project-second", ["project"])
    user_second = _agent("user-second", ["USER@EXAMPLE.COM"])
    hidden = _agent("hidden", ["other"])

    assert filter_agents_by_visibility(
        [
            public_first, project_first, user_first, hidden,
            public_second, project_second, user_second,
        ],
        "project", "user@example.com",
    ) == [
        user_first, user_second, project_first, project_second,
        public_first, public_second,
    ]


@pytest.mark.parametrize("reverse", [False, True])
def test_same_id_prefers_user_then_project_then_public(reverse) -> None:
    """同标识优先选择用户专属，其次项目专属，不受输入顺序影响。"""
    public_agent = _agent("worker", ["public"])
    project_agent = _agent("worker", ["project"])
    user_agent = _agent("worker", ["user@example.com"])
    agents = [public_agent, project_agent, user_agent]
    if reverse:
        agents.reverse()

    selected = filter_agents_by_visibility(agents, "project", "user@example.com")
    assert len(selected) == 1
    assert selected[0] is user_agent
    selected = filter_agents_by_visibility(agents, "project", "other@example.com")
    assert len(selected) == 1
    assert selected[0] is project_agent


def test_same_id_and_scope_keep_last_entry_without_repeating_objects() -> None:
    """同标识同范围保留最后一个条目，同一对象重复出现时只产出一次。"""
    previous = _agent("worker", ["project"])
    latest = _agent("worker", ["project"])

    selected = filter_agents_by_visibility([previous, latest, latest], "project")

    assert len(selected) == 1
    assert selected[0] is latest
