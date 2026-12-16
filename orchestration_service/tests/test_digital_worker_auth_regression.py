# coding=utf-8
"""数字员工鉴权改造回归测试。

验证：
- DigitalWorkerResponse.to_AgentInfo 不再读 prj4_AGENT_AUTH_TOKEN 环境变量，
  need_auth 由平台上报的 auth_enabled 字段决定。
- AgentInfo 序列化含 need_auth，不含 auth_token（字段已移除）。
"""

from webapi.models import DigitalWorkerResponse


def _resp(group_name: str, auth_enabled: bool = False) -> DigitalWorkerResponse:
    return DigitalWorkerResponse(
        agent_url=f"http://example/agents/{group_name}-agent",
        group_name=group_name,
        name=f"{group_name}-agent",
        description="test",
        scope=[group_name],
        is_online=True,
        auth_enabled=auth_enabled,
    )


def test_need_auth_true_when_auth_enabled(monkeypatch):
    """auth_enabled=True 的数字员工 need_auth=True，不读环境变量。"""
    # 即便环境变量存在，也不应影响 need_auth（旧途径已废弃）
    monkeypatch.setenv("prj4_AGENT_AUTH_TOKEN", "should-be-ignored")
    info = _resp("prj4", auth_enabled=True).to_AgentInfo()
    assert info.need_auth is True
    assert "auth_token" not in info.model_dump()


def test_need_auth_false_when_auth_disabled(monkeypatch):
    """auth_enabled=False 的数字员工 need_auth=False。"""
    monkeypatch.setenv("prj4_AGENT_AUTH_TOKEN", "should-be-ignored")
    info = _resp("prj3", auth_enabled=False).to_AgentInfo()
    assert info.need_auth is False


def test_env_var_does_not_affect_behavior(monkeypatch):
    """环境变量设置与否，need_auth 行为相同（均由 auth_enabled 决定）。"""
    monkeypatch.delenv("prj4_AGENT_AUTH_TOKEN", raising=False)
    without = _resp("prj4", auth_enabled=True).to_AgentInfo().need_auth
    monkeypatch.setenv("prj4_AGENT_AUTH_TOKEN", "x")
    with_env = _resp("prj4", auth_enabled=True).to_AgentInfo().need_auth
    assert without == with_env is True


def test_agent_info_serialization_has_need_auth_not_auth_token():
    """AgentInfo 序列化含 need_auth，不含 auth_token。"""
    info = _resp("prj4", auth_enabled=True).to_AgentInfo()
    state = info.to_internal_state()
    assert "need_auth" in state
    assert "auth_token" not in state
