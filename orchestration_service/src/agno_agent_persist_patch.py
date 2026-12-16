# coding=utf-8
"""把 agno agent run 的 session/run 行落库移出事件循环，并跳过中间检查点的冗余 session 行。

## 问题

``checkpoint="tool-batch"`` 打开后，agno 每处理完一个工具批次就走
``acheckpoint_run`` → ``apersist_run_in_session``，该函数依次做两件事：

1. ``_session.asave_session`` —— 整份 ``session_data``（含 ``_token_usage`` 等在
   单 run 内单调增长的暂存键，实测可达 ~1MB）序列化并写 session 行；
2. ``_session.asave_run`` —— 整份 ``RunOutput``（messages + tools + session_state，
   实测单个 run 到 2.5MB）序列化并写 run 行。

本项目的 DB 是**同步 psycopg**，而 agno 这两个"异步"入口在同步 DB 下会**在事件
循环线程里直接执行同步写库**（见 ``agno/agent/_session.py`` 的两个 sync 分支），于是
每个工具批次都要在循环线程上做两次全量 JSON 序列化 + 两次 DB 往返。同一循环还要
服务 ``/health/ready`` 探针与 SSE，批次密集时探针会被拖到超时。

## 本补丁做两件事

**A. 落库去阻塞（``AGENT_RUN_PERSIST_OFFLOAD``）**：同步 DB 下把上述两次写库改到
工作线程（``asyncio.to_thread`` 调 agno 的同步入口 ``save_session`` / ``save_run``）；
async DB 原样透传（框架自身就是异步写）。线程内执行的是 agno 自己的同步实现，
序列化与 DB 往返都不再占用事件循环。

**B. 中间检查点不写 session 行（``AGENT_CHECKPOINT_SKIP_SESSION_ROW``）**：tool-batch
检查点写 session 行的唯一价值是"崩溃后恢复 session_state"，而非 paused 的 run 崩溃
后本就不可续跑（续跑只对 paused / 终态开放），因此中间检查点只写 run 行（恢复
transcript 必需），session 行留到暂停/终态/取消时全量写。run 行的 transcript 每条
检查点都必须是最新的（checkpoint 恢复会按 ``message_index`` 校验边界），故不裁剪。

暂停态仍全量写：``acheckpoint_run`` 由本项目的 ``_patch_agno_checkpoint_capture``
包装，检测到 pending HITL 时不进入"中间检查点"上下文（见 ``agno_monkey_patch.py``）。

## 安全性

- 两个动作都只改"写在哪条线程/写不写 session 行"，不改 run 行内容与 Agno 语义；
- 线程内调用 agno 同步入口，``has_async_db`` 为真时绝不走同步入口（agno 自己会 raise）；
- ``to_thread`` 不 shield：调用方被取消时线程仍会把写入执行完（不丢数据），
  与改动前"同步写必然完成"的效果一致，只是不再阻塞循环；
- 两个开关都默认为 1，置 0 即回到改动前行为（无需发版）。
"""

from __future__ import annotations

import asyncio
from settings import get_settings
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from agno.utils.log import log_debug, log_warning

# 同步 DB 落库去阻塞开关（置 0 回滚）。
AGENT_RUN_PERSIST_OFFLOAD_ENV = "AGENT_RUN_PERSIST_OFFLOAD"
# 中间（tool-batch）检查点跳过 session 行开关（置 0 回滚）。
AGENT_CHECKPOINT_SKIP_SESSION_ROW_ENV = "AGENT_CHECKPOINT_SKIP_SESSION_ROW"

# 当前是否处于"中间检查点"落库窗口。由 ``intermediate_checkpoint_persist`` 设置，
# 只影响当前任务（ContextVar 不跨协程泄漏）。
_intermediate_checkpoint: ContextVar[bool] = ContextVar(
    "dsh_agent_intermediate_checkpoint", default=False
)


def in_intermediate_checkpoint() -> bool:
    """当前落库是否属于 tool-batch 中间检查点。"""
    return _intermediate_checkpoint.get()


@contextmanager
def intermediate_checkpoint_persist() -> Iterator[None]:
    """标记"当前落库窗口是 tool-batch 中间检查点"。

    仅在该窗口内跳过 session 行写；暂停/终态/取消走各自的终态写入口，不经过本上下文。
    """
    token = _intermediate_checkpoint.set(True)
    try:
        yield
    finally:
        _intermediate_checkpoint.reset(token)


def _has_async_db(agent: Any) -> bool:
    """复用 agno 的判定（``agent.db`` 是否为 ``AsyncBaseDb``）。"""
    from agno.agent import _init

    return _init.has_async_db(agent)


def install() -> None:
    """安装补丁（幂等；在 ``agno_monkey_patch.patch()`` 中调用一次）。"""
    from agno.agent import _session as session_module

    if getattr(session_module.asave_session, "_dsh_offloaded", False):
        return

    original_save_session = session_module.save_session
    original_save_run = session_module.save_run
    original_asave_session = session_module.asave_session
    original_asave_run = session_module.asave_run

    async def asave_session(agent: Any, session: Any) -> None:
        """session 行落库：中间检查点跳过、同步 DB 去工作线程。"""
        if get_settings().event_storage.checkpoint_skip_session_row and _intermediate_checkpoint.get():
            # 中间检查点不写 session 行：run 行已含最新 transcript，session_state
            # 由暂停/终态的全量写覆盖（详见模块 docstring）。
            log_debug("agent run persist: skipped session row for intermediate checkpoint")
            return
        if not get_settings().event_storage.agent_run_persist_offload or _has_async_db(agent):
            await original_asave_session(agent, session)
            return
        try:
            await asyncio.to_thread(original_save_session, agent, session)
        except Exception as exc:  # noqa: BLE001 - 与 agno 一致：写库失败只告警
            log_warning(f"agent session row offloaded write failed: {exc}")

    async def asave_run(
        agent: Any,
        run: Any,
        session_id: str,
        user_id: Any = None,
        run_index: Any = None,
    ) -> None:
        """run 行落库：同步 DB 去工作线程（内容与语义不变）。"""
        if not get_settings().event_storage.agent_run_persist_offload or _has_async_db(agent):
            await original_asave_run(
                agent, run=run, session_id=session_id, user_id=user_id, run_index=run_index
            )
            return
        try:
            await asyncio.to_thread(
                original_save_run,
                agent,
                run=run,
                session_id=session_id,
                user_id=user_id,
                run_index=run_index,
            )
        except Exception as exc:  # noqa: BLE001 - 与 agno 一致：写库失败只告警
            log_warning(f"agent run row offloaded write failed: {exc}")

    asave_session._dsh_offloaded = True  # type: ignore[attr-defined]
    asave_run._dsh_offloaded = True  # type: ignore[attr-defined]
    session_module.asave_session = asave_session
    session_module.asave_run = asave_run


__all__ = [
    "AGENT_CHECKPOINT_SKIP_SESSION_ROW_ENV",
    "AGENT_RUN_PERSIST_OFFLOAD_ENV",
    "in_intermediate_checkpoint",
    "install",
    "intermediate_checkpoint_persist",
]
