# coding=utf-8
"""按运行上下文解析 skill 元数据（跨实例安全）。

## 背景

主 Agent 在 AgentOS 下**每个请求都会重建实例**：``/runs`` 走 ``Workflow.deep_copy()``
（副本经 Agent 子类 ``__init__`` 重建），``/continue``（HITL 续跑）走 ``agentos_main``
注入的模块级单例。因此"运行期把 skills 绑到实例上"的做法在续跑路径上必然失效：
续跑用的实例从未执行过 ``arun``，``agent.skills`` 为 ``None``，agno 便不再下发 skill
访问工具（``agno/agent/_tools.py`` 以 ``agent.skills is not None`` 为唯一下发条件）；
而 system prompt 里的 skills 指引仍来自暂停时落库的旧 system message（continue 不
重建 system message），于是出现"提示词里有 skills 指引、工具列表里没有 skill 工具"
的不一致。

## 做法

skill 元数据不再绑定在实例上，而是**按 ``run_context`` 解析**：来源（沙箱 id / 本地
目录）从 ``session_state`` 读取（``_task_skill`` 与 ``_session_extra_data.sandbox_id``，
与 ``SandboxSession.for_run_context`` 同源）。

这样任何入口（首跑 / HITL 续跑 / checkpoint 恢复，副本或单例）都能解析到正确的
skill 集合，正确性不再依赖"哪个入口记得绑定实例"。

## 为什么不做缓存

``SandboxSkillsLoader.load()`` 会把连接 / 读取类失败降级成空结果（返回 ``[]``），与
"沙箱里确实没有 skill"不可区分。一旦把解析结果按 run 缓存（曾用 ``lru_cache`` 实现），
一次瞬时抖动就会被固化成"整轮 run 都没有 skill"：预热的失败结果会一直命中，模型拿到
的是 ``Skill 'x' not found`` 这种指向数据/配置的错误，排障方向被带偏，且中途沙箱恢复
也不会自愈。

因此这里**每次调用都真实拉取**。代价是每个 skill 工具调用多一次"1 次 search + N 次
SKILL.md 读取"（N=1 时约 20-30ms），且只在真正使用 skill 的会话上发生（无 skill 的
会话在 ``_skill_source`` 就早退，零 I/O）；相比同一条路径上 ``commands.run`` 那种动辄
秒级的同步阻塞，这点开销可接受，换来的是每次调用都有自愈机会。
"""

from __future__ import annotations

import os
from typing import Any, Optional, Tuple

from agno.skills import LocalSkills
from agno.skills.skill import Skill
from agno.utils.log import log_warning

from skills.sandbox.loader import SandboxSkillsLoader
from sandbox.availability import get_run_sandbox_availability


# 沙箱内 skills 根目录，与 ``SandboxSkillsLoader`` 默认值保持一致。
_SKILLS_ROOT = "/workspace/.skills"


def _skill_source(session_state: Optional[dict[str, Any]]) -> Optional[Tuple[str, str]]:
    """从 session_state 解析本次运行的 skill 来源；无可用来源返回 ``None``。

    Args:
        session_state: Agent 运行时 session_state。

    Returns:
        ``(kind, value)``：kind 为 ``sandbox`` 时 value 是沙箱 id，为 ``local``
        时 value 是本地 skill 目录；无 skill 或无可用来源时返回 ``None``。
    """
    if not session_state:
        return None
    # 本会话未使用 skill（``_download_skills`` 下载成功才会写入 ``_task_skill``）。
    if not session_state.get("_task_skill"):
        return None
    sandbox_id = (session_state.get("_session_extra_data") or {}).get("sandbox_id")
    if sandbox_id and get_run_sandbox_availability(
        session_state=session_state,
    ).enabled:
        return "sandbox", str(sandbox_id)
    # 无沙箱时回退本地目录：只有 ``_download_skills`` 的本地分支才会写入真实目录
    # （沙箱分支写入的是 skill 名列表的字符串表示，不是路径），故这里显式校验目录。
    local_dir = session_state.get("_task_skill_dir")
    if isinstance(local_dir, str) and os.path.isdir(local_dir):
        return "local", local_dir
    return None


def _load_skill_metadata(kind: str, source: str) -> Tuple[Skill, ...]:
    """从沙箱或本地目录拉取 skill 元数据。

    每次调用都真实拉取、不做缓存，理由见模块 docstring。

    Args:
        kind: ``"sandbox"`` 或 ``"local"``。
        source: 沙箱 id 或本地 skill 目录。

    Returns:
        本次拉取到的 skill 元组；连接 / 读取失败时由 loader 降级为空元组。
    """
    loader = (
        SandboxSkillsLoader(sandbox_id=source, root=_SKILLS_ROOT)
        if kind == "sandbox"
        else LocalSkills(path=source)
    )
    return tuple(loader.load())


def resolve_run_skills(
    session_state: Optional[dict[str, Any]],
) -> dict[str, Skill]:
    """解析当前运行应加载的 skill 元数据。

    Args:
        session_state: Agent 运行时 session_state，来源信息从 ``_task_skill`` /
            ``_session_extra_data.sandbox_id`` / ``_task_skill_dir`` 读取。

    Returns:
        ``{skill_name: Skill}``；本次运行没有 skill 或没有可用来源时返回空字典。

    Raises:
        Exception: 理论上不抛——除 ``SkillValidationError`` 外，``SandboxSkillsLoader``
            对连接/读取类失败已做降级（返回空列表）。
    """
    source = _skill_source(session_state)
    if source is None:
        # 本会话有 skill 却解析不到来源（既无 sandbox_id 也无本地 skill 目录）：
        # 属配置/前置步骤异常，明确告警而不是静默返回空集。
        if session_state and session_state.get("_task_skill"):
            log_warning(
                "skills 来源不可用：session_state 有 _task_skill="
                f"{session_state.get('_task_skill')!r} 但既无 "
                f"_session_extra_data.sandbox_id 也无可用 _task_skill_dir "
                f"(run={session_state.get('_workflow_run_id')!r})"
            )
        return {}
    kind, value = source
    return {skill.name: skill for skill in _load_skill_metadata(kind, value)}


__all__ = ["resolve_run_skills"]
