"""专家团载荷降级、注册表匹配和有序范围合并测试。"""

import pytest

from digital_worker.availability import WorkerUnavailableReason as Reason
from schema.agent_info import AgentInfo, AgentProto
from webapi.models.session import SesssionExtraDataResponse
from workflow.expert_team_scope import (
    merge_scope_agents,
    parse_expert_teams,
    resolve_team_agents,
)


@pytest.mark.parametrize(
    ("payload", "expected_members"),
    [
        ({}, []),
        ({"expert_teams": None}, []),
        ({"expert_teams": "invalid"}, []),
        ({"expert_teams": [None, 3, {"members": "invalid"}]}, [[]]),
        (
            {
                "expert_teams": [
                    {
                        "title": 3,
                        "description": None,
                        "team_id": [],
                        "members": [
                            None,
                            {},
                            {"name": 3},
                            {"name": " "},
                            {
                                "name": " worker ",
                                "agent_url": {},
                                "description": [],
                                "display_name": 3,
                            },
                        ],
                    }
                ]
            },
            [["worker"]],
        ),
    ],
)
def test_dirty_team_payload_does_not_discard_other_fields(payload, expected_members):
    """脏团队字段逐级降级，其他会话配置仍可正常使用。"""
    data = {
        "skills": [
            {
                "skill_id": "skill",
                "skill_name": "demo",
                "url": "https://example.test/s.zip",
            }
        ],
        "bm_docsets": [{"env": "test", "name": "docs", "docset_id": "docs"}],
        "attachments": [],
        "digital_workers": [
            {"name": "worker", "agent_url": "https://example.test/worker"}
        ],
        "post_hook": {"digital_worker": "post"},
    }
    baseline = SesssionExtraDataResponse.model_validate(data)
    response = SesssionExtraDataResponse.model_validate(data | payload)
    teams = parse_expert_teams(payload.get("expert_teams"))
    assert teams == response.expert_teams
    assert parse_expert_teams(response.model_dump()["expert_teams"]) == teams
    assert [
        [member.name for member in team.members] for team in teams
    ] == expected_members
    assert response.model_dump(exclude={"expert_teams"}) == baseline.model_dump(
        exclude={"expert_teams"}
    )
    for team in teams:
        assert (team.team_id, team.title, team.description) == ("", "", "")
        for member in team.members:
            assert (member.agent_url, member.description, member.display_name) == (
                "",
                "",
                "",
            )


def _agent(agent_id, key="", **overrides):
    """构造支持状态、协议和可见性覆盖的注册表员工。"""
    return AgentInfo(
        agent_id=agent_id,
        name=agent_id,
        platform_agent_key=key,
        version="1",
        endpoint="https://example.test/worker",
        **({"visible_scope": ["public"]} | overrides),
    )


def _team(team_id, *names):
    """生成保留成员顺序的团队载荷。"""
    return {"team_id": team_id, "members": [{"name": name} for name in names]}


def test_resolution_prefers_exact_id_then_platform_key_and_merges_in_order():
    """两级精确匹配优先于后缀，显式员工及首次出现的团队成员优先。"""
    explicit = _agent("explicit", "explicit-key")
    exact = _agent("grp-exact")
    keyed = _agent("grp-a-b", "b")
    suffix = _agent("grp-suffix")
    other = _agent("grp-b", "grp-exact")
    teams = parse_expert_teams(
        [
            _team("first", "grp-exact", "b", "grp-a-b", "explicit-key"),
            _team("second", "b", "suffix"),
            _team("empty"),
        ]
    )

    result = resolve_team_agents(
        teams,
        [other, keyed, exact, suffix, explicit],
        project=None,
        user_identifier=None,
        exclude={explicit.agent_id},
    )

    assert result.dropped == []
    assert [(team.team_id, team.agents) for team in result.teams] == [
        ("first", [exact, keyed]),
        ("second", [keyed, suffix]),
        ("empty", []),
    ]
    assert merge_scope_agents([explicit, explicit], result.teams) == [
        explicit,
        exact,
        keyed,
        suffix,
    ]


def test_resolution_drops_ambiguity_and_preserves_unavailable_reason():
    """匹配歧义直接降级，匹配到隐藏条目后不能换成可见的后缀条目。"""
    agents = [
        _agent("grp-hidden", "hidden", visible_scope=["another@example.test"]),
        _agent("other-hidden"),
        _agent("grp-disabled", "disabled", status="DISABLED"),
        _agent("grp-local", "local", proto=AgentProto.LOCAL),
        _agent("grp-a-b"),
        _agent("grp-b"),
        _agent("grp-first", "duplicate"),
        _agent("grp-second", "duplicate"),
        _agent("grp-duplicate"),
    ]
    teams = parse_expert_teams(
        [_team("team", "hidden", "disabled", "local", "b", "duplicate", "missing")]
    )
    result = resolve_team_agents(
        teams, agents, project=None, user_identifier="user@example.test"
    )

    assert result.teams[0].agents == []
    assert [
        (member.team_id, member.name, member.reason) for member in result.dropped
    ] == [
        ("team", "hidden", Reason.NOT_VISIBLE),
        ("team", "disabled", Reason.NOT_ENABLED),
        ("team", "local", Reason.NOT_DIGITAL_WORKER),
        ("team", "b", Reason.NOT_FOUND),
        ("team", "duplicate", Reason.NOT_FOUND),
        ("team", "missing", Reason.NOT_FOUND),
    ]
