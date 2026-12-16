"""数字员工展示身份与远程调用身份的转换。"""

from __future__ import annotations

from typing import Any


def rewrite_run_id(
    event: Any,
    step_id: str,
    workflow_run_id: str | None = None,
) -> str | None:
    """就地添加步骤及工作流前后缀，返回远端原始运行标识。"""
    original_run_id = getattr(event, "run_id", None)
    if original_run_id:
        event.run_id = (
            f"{step_id}:{original_run_id}:{workflow_run_id}"
            if workflow_run_id
            else f"{step_id}:{original_run_id}"
        )
    return original_run_id


def extract_real_run_id(
    prefixed_run_id: str | None,
    step_id: str,
    workflow_run_id: str | None = None,
) -> str:
    """剥离展示标识的业务前后缀，兼容旧双段格式及含冒号的步骤标识。"""
    raw = prefixed_run_id or ""
    prefix = f"{step_id}:"
    if raw.startswith(prefix):
        real_run_id = raw[len(prefix):]
        if workflow_run_id:
            suffix = f":{workflow_run_id}"
            if real_run_id.endswith(suffix):
                return real_run_id[: -len(suffix)]
        if ":" in real_run_id:
            return real_run_id.rsplit(":", 1)[0]
        return real_run_id
    return raw


def extract_parent_session_id(session_id: str | None) -> str | None:
    """从子会话标识提取父会话标识；空标识返回空。"""
    if not session_id:
        return None
    return session_id.split(":")[0]
