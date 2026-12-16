# coding=utf-8
"""``SandboxSkills`` 惰性解析回归测试。

覆盖本次修复的核心不变量：

1. 构造期不加载、不连沙箱，但三个 skill 访问工具恒定存在——HITL 续跑等"新实例"路径
   不再丢工具；
2. skill 元数据在工具调用期按 ``run_context.session_state`` 解析；
3. 无 skill 的会话工具仍在（工具列表稳定），调用返回明确的错误且不连沙箱；
4. 无沙箱时回退本地 skill 目录；
5. 解析结果**不做缓存**：每次工具调用都重新向沙箱拉元数据，因此一次瞬时失败不会被
   固化成"整轮 run 都没有 skill"，下一次调用能自愈。
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

# 沙箱配置在模块导入期校验服务地址；测试不发起真实网络请求。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_K8S_HOST", "https://k8s.test")

from agno.run import RunContext  # noqa: E402
from agno.skills.skill import Skill  # noqa: E402

from skills.sandbox import resolver  # noqa: E402
from skills.sandbox.agent_skills import SandboxSkills  # noqa: E402
from sandbox_testkit import install_sandbox_configs


_SKILL_TOOL_NAMES = {"get_skill_instructions", "get_skill_reference", "get_skill_script"}


def _demo_skill(root: str) -> Skill:
    """构造固定的 demo skill 元数据（两个 fake loader 共用）。"""
    return Skill(
        name="demo",
        description="demo skill",
        instructions="DEMO-INSTRUCTIONS",
        source_path=f"{root}/demo",
    )


class _FakeSandboxSkillsLoader:
    """替代 ``SandboxSkillsLoader``：记录调用次数并返回固定 skill（不连沙箱）。"""

    calls = 0

    def __init__(self, sandbox_id: str, root: str = "") -> None:
        self.sandbox_id = sandbox_id
        self.root = root

    def load(self) -> list[Skill]:
        type(self).calls += 1
        return [_demo_skill(self.root)]


class _FlakySandboxSkillsLoader(_FakeSandboxSkillsLoader):
    """模拟沙箱抖动：第一次 load 降级为空列表（loader 对连接/读取失败的既有行为），
    之后恢复正常。用于验证解析结果没有被缓存下来。"""

    def load(self) -> list[Skill]:
        type(self).calls += 1
        if type(self).calls == 1:
            return []
        return [_demo_skill(self.root)]


def _run_context(session_state: dict, run_id: str = "agent-run-1") -> RunContext:
    """构造工具调用期的 RunContext。"""
    return RunContext(run_id=run_id, session_id="sess-1", session_state=session_state)


def _skill_session_state(
    sandbox_id: str | None = "sb-1",
    workflow_run_id: str = "wf-run-1",
) -> dict:
    """模拟一次使用 skill 的运行态（沙箱分支，``_task_skill_dir`` 是名字列表的字符串）。"""
    state: dict = {
        "_task_skill": ["demo"],
        "_task_skill_dir": str(["demo"]),
        "_workflow_run_id": workflow_run_id,
    }
    if sandbox_id:
        state["_session_extra_data"] = {"sandbox_id": sandbox_id}
    return state


@pytest.fixture(autouse=True)
def _reset_state(monkeypatch):
    """每个用例前后重置 loader 调用计数。"""
    _FakeSandboxSkillsLoader.calls = 0
    _FlakySandboxSkillsLoader.calls = 0
    install_sandbox_configs(monkeypatch)
    yield


def test_tools_available_without_loading(monkeypatch):
    """构造期零 I/O，但三个 skill 工具恒定下发。"""
    monkeypatch.setattr(resolver, "SandboxSkillsLoader", _FakeSandboxSkillsLoader)

    skills = SandboxSkills()

    assert {tool.name for tool in skills.get_tools()} == _SKILL_TOOL_NAMES
    # 未预热 → system prompt 不出现 skills 段落（与改造前无 skill 会话一致）
    assert skills.get_system_prompt_snippet() == ""
    assert _FakeSandboxSkillsLoader.calls == 0


def test_continue_path_resolves_skills_from_run_context(monkeypatch):
    """模拟 HITL 续跑：实例没跑过 arun，工具仍在且能按 run_context 解析到 skill。"""
    monkeypatch.setattr(resolver, "SandboxSkillsLoader", _FakeSandboxSkillsLoader)

    skills = SandboxSkills()  # 相当于 /continue 拿到的实例
    ctx = _run_context(_skill_session_state())

    payload = json.loads(skills._get_skill_instructions("demo", ctx))

    assert payload["instructions"] == "DEMO-INSTRUCTIONS"
    assert _FakeSandboxSkillsLoader.calls == 1


def test_missing_skill_reports_available_list(monkeypatch):
    """skill 名不存在时返回错误 + 本次运行可用清单。"""
    monkeypatch.setattr(resolver, "SandboxSkillsLoader", _FakeSandboxSkillsLoader)

    skills = SandboxSkills()
    payload = json.loads(
        skills._get_skill_instructions("nope", _run_context(_skill_session_state()))
    )

    assert "not found" in payload["error"]
    assert payload["available_skills"] == "demo"


def test_session_without_skills_has_tools_but_clear_error(monkeypatch):
    """无 skill 会话：工具仍在，调用给出明确错误且不连沙箱。"""
    monkeypatch.setattr(resolver, "SandboxSkillsLoader", _FakeSandboxSkillsLoader)

    skills = SandboxSkills()
    ctx = _run_context({"_session_extra_data": {"sandbox_id": "sb-1"}})

    assert {tool.name for tool in skills.get_tools()} == _SKILL_TOOL_NAMES
    payload = json.loads(skills._get_skill_instructions("demo", ctx))
    assert "not found" in payload["error"]
    assert payload["available_skills"] == ""
    assert _FakeSandboxSkillsLoader.calls == 0


def test_preheat_renders_prompt_list_on_non_shared_instance(monkeypatch):
    """fresh run（每请求副本）预热后 system prompt 能列出 Available Skills。"""
    monkeypatch.setattr(resolver, "SandboxSkillsLoader", _FakeSandboxSkillsLoader)

    skills = SandboxSkills()
    skills.preheat(_skill_session_state())

    snippet = skills.get_system_prompt_snippet()
    assert "<skills_system>" in snippet
    assert "demo" in snippet

    # 下一次运行无 skill → 预热清空，prompt 不再出现 skills 段落
    skills.preheat({"_session_extra_data": {"sandbox_id": "sb-1"}})
    assert skills.get_system_prompt_snippet() == ""


def test_local_directory_fallback(tmp_path: Path):
    """无沙箱（skills 下载到本地目录）时按 ``_task_skill_dir`` 加载本地目录。"""
    skill_dir = tmp_path / "skills"
    (skill_dir / "local-skill").mkdir(parents=True)
    (skill_dir / "local-skill" / "SKILL.md").write_text(
        "---\nname: local-skill\ndescription: local skill\n---\n\nLOCAL-BODY\n",
        encoding="utf-8",
    )

    skills = SandboxSkills()
    ctx = _run_context(
        {
            "_task_skill": ["local-skill"],
            "_task_skill_dir": str(skill_dir),
            "_workflow_run_id": "wf-run-local",
        }
    )

    payload = json.loads(skills._get_skill_instructions("local-skill", ctx))
    assert "LOCAL-BODY" in payload["instructions"]


def test_resolution_is_not_cached(monkeypatch):
    """每次工具调用都重新解析（不缓存），跨 run 亦然。"""
    monkeypatch.setattr(resolver, "SandboxSkillsLoader", _FakeSandboxSkillsLoader)

    skills = SandboxSkills()
    ctx = _run_context(_skill_session_state())

    skills._get_skill_instructions("demo", ctx)
    # 同一 run 的第二次工具调用（此处 reference 不存在，返回错误 JSON，
    # 但解析本身照样再拉一次）
    skills._get_skill_reference("demo", "x.md", ctx)
    assert _FakeSandboxSkillsLoader.calls == 2

    other_run = _run_context(_skill_session_state(workflow_run_id="wf-run-2"))
    skills._get_skill_instructions("demo", other_run)
    assert _FakeSandboxSkillsLoader.calls == 3


def test_transient_failure_does_not_stick(monkeypatch):
    """瞬时失败不会被记住：本次调用解析不到 skill，下次调用能自愈。"""
    monkeypatch.setattr(resolver, "SandboxSkillsLoader", _FlakySandboxSkillsLoader)

    skills = SandboxSkills()
    ctx = _run_context(_skill_session_state())

    first = json.loads(skills._get_skill_instructions("demo", ctx))
    assert "not found" in first["error"]

    second = json.loads(skills._get_skill_instructions("demo", ctx))
    assert second["instructions"] == "DEMO-INSTRUCTIONS"
    assert _FlakySandboxSkillsLoader.calls == 2


def test_agent_and_deep_copy_carry_skill_tools(tmp_path):
    """主 Agent 与其 ``deep_copy()`` 副本都固定带 skill 访问工具。

    HITL 续跑用的实例来自 ``deep_copy``（经子类 ``__init__`` 重建）或全局单例，都从未
    执行过 ``arun``；skills 若仍靠运行期绑定，这些实例上的 skill 工具会整体消失。
    """
    from agno.db.sqlite import SqliteDb

    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    db = SqliteDb(db_file=str(tmp_path / "skills_agent.db"))
    agent = LoopOrchestrationAgent(db=db, id="main-agent")

    for candidate in (agent, agent.deep_copy()):
        assert candidate.skills is not None
        assert {
            tool.name for tool in candidate.skills.get_tools()
        } == _SKILL_TOOL_NAMES
