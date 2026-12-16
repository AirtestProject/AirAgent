"""工作流用户沙箱准备的降级门面。"""

from __future__ import annotations

import time
from hashlib import sha256
from pathlib import Path

from agno.utils.log import log_info, log_warning
from agno.workflow.types import StepInput, StepOutput

from sandbox.availability import SandboxDisabledError, get_sandbox_availability


def _reset_run_sandbox_state(session_data: dict) -> None:
    """新一轮准备前移除历史沙箱标识和降级状态，不删除远端资源。"""
    for container in (
        session_data,
        session_data.get("extra_data"),
        session_data.get("session_state"),
    ):
        if not isinstance(container, dict):
            continue
        for key in (
            "sandbox_id", "group_sandbox_id", "sandbox_user_id",
            "_sandbox_disabled_reason",
        ):
            container.pop(key, None)


def _sandbox_disabled_content(session_data: dict, reason: str) -> dict:
    """记录本轮禁用原因并返回步骤输出，阻止工具读取旧沙箱。"""
    _reset_run_sandbox_state(session_data)
    session_data["_sandbox_disabled_reason"] = reason
    return {"sandbox_disabled": True, "reason": reason}


def user_sandbox_enabled(session_data: dict) -> bool:
    """返回本轮用户沙箱是否允许被下游步骤使用。"""
    return (
        get_sandbox_availability().enabled
        and not session_data.get("_sandbox_disabled_reason")
    )


def local_skill_directory(session_id: str) -> Path:
    """返回会话隔离的本地降级目录，落在系统临时目录 /tmp/skills 下。

    不放源码目录（src/）内：技能包是运行期数据，落盘中转与解压都在 /tmp，
    避免在业务代码目录里堆积临时文件。
    """
    return (
        Path("/tmp/skills")
        / sha256(session_id.encode("utf-8")).hexdigest()
    )


async def prepare_user_sandbox(step_input: StepInput, sandbox_client) -> StepOutput:
    """准备用户和组沙箱；配置缺失或准备失败时仅禁用本轮用户沙箱。"""
    from utils.workflow_checkpoint import checkpoint_restore_runtime
    from workflow.session_data_step import resolve_run_session_extra_data

    session_data = step_input.workflow_session.session_data
    if session_data is None:
        session_data = {}
        step_input.workflow_session.session_data = session_data
    availability = get_sandbox_availability()
    if not availability.enabled:
        return StepOutput(content=_sandbox_disabled_content(
            session_data, availability.reason,
        ))
    if checkpoint_restore_runtime.get() is not None:
        extra_data = resolve_run_session_extra_data(step_input)
        return StepOutput(content={
            "sandbox_id": session_data.get("sandbox_id")
            or extra_data.get("sandbox_id", ""),
            "group_sandbox_id": session_data.get("group_sandbox_id")
            or extra_data.get("group_sandbox_id", ""),
        })
    _reset_run_sandbox_state(session_data)
    real_user_id = session_data.get("session_state", {}).get("real_user_id", "")
    if not real_user_id:
        return StepOutput(content=_sandbox_disabled_content(
            session_data, "沙箱已禁用：当前会话缺少用户标识。",
        ))
    start = time.monotonic()
    try:
        if real_user_id.startswith("_demo_"):
            username = real_user_id[6:].split("@", maxsplit=1)[0]
            groupname = "demo"
        else:
            groupname, email = real_user_id.split("_", maxsplit=1)
            username = email.split("@", maxsplit=1)[0]
        personal = await sandbox_client.create_or_connect(username, None)
        group = await sandbox_client.create_or_connect(groupname, None)
    except Exception as exc:
        log_warning(f"沙箱准备失败，降级为无沙箱运行: {type(exc).__name__}: {exc}")
        reason = (
            str(exc) if isinstance(exc, SandboxDisabledError)
            else "沙箱已禁用：本轮沙箱准备失败。"
        )
        return StepOutput(content=_sandbox_disabled_content(
            session_data, reason,
        ))
    result = {
        "sandbox_id": personal["sandbox_id"],
        "group_sandbox_id": group["sandbox_id"],
    }
    session_data["sandbox_user_id"] = username
    session_data.update(result)
    session_data.setdefault("extra_data", {}).update(result)
    log_info(f"prepare sandbox step end: {time.monotonic() - start}s")
    return StepOutput(content={**result, "mode": availability.mode})
