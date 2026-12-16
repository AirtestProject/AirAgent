# coding=utf-8
"""``get_all_online_agents`` 脏数据容错与 ``SkillsResponse`` 缺省字段测试。

背景：后端拉取技能详情失败（如请求人无权限）时会在 skills 里下发仅含 ``error``
的残缺条目（无 url/version）。此前 ``SkillsResponse`` 必填字段会让
``DigitalWorkerResponse.model_validate`` 抛 ValidationError，经列表推导整体上抛后
拖垮 ``AgentSyncScheduler`` 的整批同步，使在线员工永远进不了 agent_store
（prepare_session_agents 表现为"等待重试 3 次后仍不在线"）。

覆盖：
- 含残缺 skill 条目的在线员工能正常解析返回（不再整批炸）；
- 单条非法员工数据只跳过该条，其余照常返回；
- ``is_online=False`` 仍被过滤；
- 残缺 skill 的 error 文案透传进 ``AgentInfo.skills``；
- ``category_name``（员工类别）透传进 ``AgentInfo`` 及其序列化态，缺省为空串；
- ``display_name``（员工展示名）透传进 ``AgentInfo`` 及其序列化态；缺省/``null``/
  非字符串/纯空白一律归一为空串，不得让员工整条被跳过。
"""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest

from webapi.transport import WebPlatformTransport
from webapi import WebApiClient


def _worker(**overrides) -> dict:
    base = {
        "agent_url": "http://sb-ep:7777/agents/claude-code-agent",
        "group_name": "grp",
        "name": "w1",
        "description": "d",
        "scope": ["public"],
        "is_online": True,
        "auth_enabled": False,
        "signing_key": None,
        "skills": [],
        "worker_type": "default",
        "sandbox_id": "",
        "cli": "claudecode",
    }
    base.update(overrides)
    return base


class FakeResponse:
    def __init__(self, data):
        self._data = data

    def raise_for_status(self) -> None:
        pass

    def json(self):
        return self._data


def _patch_request(monkeypatch, data: list[dict]) -> None:
    @asynccontextmanager
    async def fake_request(self, url, method="GET", **kwargs):
        yield FakeResponse(data)

    # 拦截传输层公开缝（原先是客户端私有方法 ``_async_request``）
    monkeypatch.setattr(WebPlatformTransport, "request", fake_request)


class TestGetAllOnlineAgentsTolerance:
    @pytest.mark.asyncio
    async def test_broken_skill_entry_does_not_break_batch(self, monkeypatch) -> None:
        """残缺 skill（仅 error、无 url/version）的员工应正常返回，而非整批失败。"""
        broken_skill = {
            "error": "获取技能详情失败: HTTP 403",
            "skill_id": "skill_0b24",
            "skill_name": "w-skills",
            "display_name": "",
        }
        _patch_request(monkeypatch, [
            _worker(
                name="skill-w",
                worker_type="skills",
                sandbox_id="sb-1",
                skills=[broken_skill],
            )
        ])
        agents = await WebApiClient().workers.get_all_online_agents()

        assert [a.agent_id for a in agents] == ["grp-skill-w"]
        # error 文案透传到 AgentInfo.skills，供恢复预检生成可读原因
        assert agents[0].skills[0]["error"] == "获取技能详情失败: HTTP 403"
        assert agents[0].skills[0]["url"] == ""

    @pytest.mark.asyncio
    async def test_invalid_worker_skipped_others_survive(self, monkeypatch) -> None:
        """单条非法员工（缺必填 auth_enabled）只跳过自身，其余照常返回。"""
        bad = _worker(name="bad")
        del bad["auth_enabled"]
        _patch_request(monkeypatch, [
            bad,
            _worker(name="good"),
            _worker(name="offline", is_online=False),
        ])
        agents = await WebApiClient().workers.get_all_online_agents()

        assert [a.agent_id for a in agents] == ["grp-good"]

    @pytest.mark.asyncio
    async def test_to_agent_info_failure_skipped_others_survive(self, monkeypatch) -> None:
        """转换期才炸的脏数据（scope 混用 public）也只跳过自身，不拖垮整批。

        ``DigitalWorkerResponse.scope`` 仅要求 list[str]，["public", "grp"] 能通过
        源模型校验；但 ``AgentInfo.visible_scope`` 的业务校验（public 不可与其他
        范围混用）会在 ``to_AgentInfo()`` 抛 ValueError。该转换必须处于逐条容错的
        try 内，否则单条这样的员工会让整批同步整体上抛、store 冻结旧快照。
        """
        _patch_request(monkeypatch, [
            _worker(name="mixed-scope", scope=["public", "grp"]),
            _worker(name="good"),
        ])
        agents = await WebApiClient().workers.get_all_online_agents()

        assert [a.agent_id for a in agents] == ["grp-good"]

    @pytest.mark.asyncio
    async def test_skills_response_optional_fields(self) -> None:
        """SkillsResponse 的 url/version/error 有缺省值，残缺条目可解析。"""
        from webapi.models import SkillsResponse

        s = SkillsResponse.model_validate(
            {"skill_id": "sk1", "skill_name": "n1", "error": "boom"}
        )
        assert s.url == "" and s.version == "" and s.default_mount is False
        assert s.error == "boom"

    @pytest.mark.asyncio
    async def test_category_name_passes_into_agent_info_state(self, monkeypatch) -> None:
        """员工类别透传进 ``AgentInfo`` 及其序列化态（L3 报告按类别推导 stage 的输入）。"""
        _patch_request(monkeypatch, [_worker(name="good", category_name="用例生成")])
        agents = await WebApiClient().workers.get_all_online_agents()

        assert agents[0].category_name == "用例生成"
        assert agents[0].to_internal_state()["category_name"] == "用例生成"

    @pytest.mark.asyncio
    async def test_category_name_defaults_to_empty(self, monkeypatch) -> None:
        """响应缺 ``category_name``（旧站点/本地员工）时为空串，不影响解析。"""
        _patch_request(monkeypatch, [_worker(name="good")])
        agents = await WebApiClient().workers.get_all_online_agents()

        assert agents[0].category_name == ""

    @pytest.mark.asyncio
    async def test_display_name_passes_into_agent_info_state(self, monkeypatch) -> None:
        """展示名透传进 ``AgentInfo`` 及其序列化态（渲染 available_agents 的输入）。

        ``display_name`` 使编排 LLM 能把用户口中的员工名称对应回 agent_id；序列化态
        是 ``_session_agents`` 的来源，故必须随 ``to_internal_state()`` 一起落进去，
        否则续跑（deep_copy 后从 session_state 重建）拿不到展示名。
        """
        _patch_request(monkeypatch, [_worker(name="good", display_name=" 用例生成专员 ")])
        agents = await WebApiClient().workers.get_all_online_agents()

        # 首尾空白在转换期归一，避免渲染出自带空白的 name 属性
        assert agents[0].display_name == "用例生成专员"
        assert agents[0].to_internal_state()["display_name"] == "用例生成专员"
        # 展示名不参与 ID 语义：agent_id 仍是 group_name-name
        assert agents[0].agent_id == "grp-good"

    @pytest.mark.asyncio
    async def test_display_name_defaults_to_empty(self, monkeypatch) -> None:
        """响应缺 ``display_name``（旧站点/本地员工）时为空串，不影响解析。"""
        _patch_request(monkeypatch, [_worker(name="good")])
        agents = await WebApiClient().workers.get_all_online_agents()

        assert agents[0].display_name == ""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("raw", [None, 123, 1.5, True, [], {"name": "x"}, b"bytes"])
    async def test_dirty_display_name_does_not_drop_worker(
        self, monkeypatch, raw
    ) -> None:
        """``display_name`` 为 null/非字符串时只归一为空串，不得让员工整条被跳过。

        展示名字段刚上线时站点可能下发 null；若让它抛 ValidationError，
        ``get_all_online_agents`` 的逐条容错会整条丢弃该员工（不进 agent_store，
        最终表现为"等待重试 3 次后仍不在线"的 DIGITAL_WORKER_UNAVAILABLE 失败）。
        展示名只是可选展示信息，必须降级而不阻塞后续流程。
        """
        _patch_request(monkeypatch, [
            _worker(name="dirty", display_name=raw),
            _worker(name="good", display_name="用例生成专员"),
        ])
        agents = await WebApiClient().workers.get_all_online_agents()

        assert [a.agent_id for a in agents] == ["grp-dirty", "grp-good"]
        assert agents[0].display_name == ""
        # 脏值员工仍可正常序列化进 _session_agents（渲染时不输出 name 属性）
        assert agents[0].to_internal_state()["display_name"] == ""
        assert agents[1].display_name == "用例生成专员"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("raw", ["", "   ", "\t\n"])
    async def test_blank_display_name_treated_as_missing(
        self, monkeypatch, raw
    ) -> None:
        """纯空白展示名视作未提供（空串），避免渲染出带空白的 ``name`` 属性。"""
        _patch_request(monkeypatch, [_worker(name="good", display_name=raw)])
        agents = await WebApiClient().workers.get_all_online_agents()

        assert agents[0].display_name == ""


class TestRawDigitalWorkerRecords:
    """原始记录接口：给清理类脚本的 fail-closed 视图（不吞任何一行）。"""

    @pytest.mark.asyncio
    async def test_raw_rows_kept_verbatim(self, monkeypatch) -> None:
        """校验通不过的行、以及已下线员工都要原样返回，交给调用方自行判定。"""
        bad = _worker(name="bad")
        del bad["auth_enabled"]
        offline = _worker(name="offline", is_online=False)
        rows = [bad, offline]
        _patch_request(monkeypatch, rows)

        assert await WebApiClient().workers.get_raw_digital_worker_records() == rows

    @pytest.mark.asyncio
    async def test_non_list_payload_raises(self, monkeypatch) -> None:
        """响应不是 list 时显式报错，而不是被当成空列表（后者会导致大规模误删）。"""
        _patch_request(monkeypatch, {"detail": "boom"})

        with pytest.raises(ValueError, match="不是 list"):
            await WebApiClient().workers.get_raw_digital_worker_records()
