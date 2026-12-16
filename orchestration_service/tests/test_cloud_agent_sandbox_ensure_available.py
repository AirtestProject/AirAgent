# coding=utf-8
"""``CloudAgentSandbox.ensure_available`` 的 skill 残缺恢复预检测试。

需求语义：
- 沙箱健康 → 不检查 skill 权限/完整性（已挂载 skill 直接可用，残缺元数据不致命）；
- 沙箱需恢复（进程死亡）→ 恢复须重新下载 skills，残缺条目（后端拉取技能详情
  失败/无权限 → 无下载 url）时不进 provision，直接报不可用并说明原因。
"""

from __future__ import annotations

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# 沙箱配置在模块导入期校验服务地址，测试不发起真实网络请求。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_K8S_HOST", "https://k8s.test")

from sandbox.cloud_agent_sandbox import CloudAgentSandbox  # noqa: E402

# 后端技能详情拉取失败（如 403 无权限）时的残缺 skill 条目：无 url/version。
_BROKEN_SKILL = {
    "error": "获取技能详情失败: HTTP 403",
    "skill_id": "skill_0b24",
    "skill_name": "broken-skill",
    "display_name": "",
}
_HEALTHY_SKILL = {
    "skill_id": "skill_ok",
    "skill_name": "ok-skill",
    "url": "https://files.test/skills/ok.zip",
    "version": "1.0.0",
}


def _wrapper(sandbox_alive: bool) -> tuple[CloudAgentSandbox, MagicMock]:
    """构造 wrapper：注入 fake SandboxClient，7777 探活按 sandbox_alive 成败。"""
    wrapper = CloudAgentSandbox()
    sandbox = MagicMock()
    if sandbox_alive:
        sandbox.get_endpoint = AsyncMock(return_value=MagicMock(endpoint="http://sb:7777"))
    else:
        sandbox.get_endpoint = AsyncMock(side_effect=RuntimeError("port 7777 not listening"))
    wrapper._client = MagicMock()
    wrapper._client.get_sandbox = AsyncMock(return_value=sandbox)
    wrapper.provision = AsyncMock(
        return_value={"agent_url": "http://sb-new:7777/agents/claude-code-agent"}
    )
    return wrapper, sandbox


class TestEnsureAvailableBrokenSkills:
    @pytest.mark.asyncio
    async def test_healthy_sandbox_ignores_broken_skills(self) -> None:
        """沙箱健康时不检查 skill 残缺：直接可用，不进恢复。"""
        wrapper, _ = _wrapper(sandbox_alive=True)
        ok, reason, url = await wrapper.ensure_available(
            sandbox_id="sb-1",
            digital_worker_id="grp-w",
            skills=[_BROKEN_SKILL],
        )
        assert ok is True
        assert reason == ""
        assert url is None
        wrapper.provision.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_dead_sandbox_broken_skills_fails_with_reason(self) -> None:
        """需恢复且 skill 残缺 → 不进 provision，原因带 skill 名与后端 error 文案。"""
        wrapper, _ = _wrapper(sandbox_alive=False)
        ok, reason, url = await wrapper.ensure_available(
            sandbox_id="sb-1",
            digital_worker_id="grp-w",
            skills=[_BROKEN_SKILL, _HEALTHY_SKILL],
        )
        assert ok is False
        assert url is None
        assert "broken-skill" in reason
        assert "获取技能详情失败: HTTP 403" in reason
        wrapper.provision.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_dead_sandbox_intact_skills_recovers(self) -> None:
        """需恢复且 skills 完好 → 正常进 provision，透回新 agent_url。"""
        wrapper, _ = _wrapper(sandbox_alive=False)
        ok, reason, url = await wrapper.ensure_available(
            sandbox_id="sb-1",
            digital_worker_id="grp-w",
            skills=[_HEALTHY_SKILL],
        )
        assert ok is True
        assert url == "http://sb-new:7777/agents/claude-code-agent"
        wrapper.provision.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_dead_sandbox_empty_skills_recovers(self) -> None:
        """skills 为空列表不构成残缺（无缺 url 条目），恢复流程照常执行。"""
        wrapper, _ = _wrapper(sandbox_alive=False)
        ok, reason, url = await wrapper.ensure_available(
            sandbox_id="sb-1", digital_worker_id="grp-w", skills=[]
        )
        assert ok is True
        wrapper.provision.assert_awaited_once()

    def test_describe_broken_skills_unparsable_dict(self) -> None:
        """连基础字段都无法解析的 dict 按残缺报告，不抛异常。"""
        desc = CloudAgentSandbox._describe_broken_skills([{"foo": 1}])
        assert "数据非法" in desc
