# coding=utf-8
"""任务结果正文选择：无完成快照时复用运行时已交付的累计正文。"""

from typing import Any

from digital_worker.types import DigitalWorkerTerminalState


_COMPLETED_EVENT = "RunCompleted"


def reported_task_failure(
    terminal: DigitalWorkerTerminalState,
) -> tuple[str, bool] | None:
    """读取完成正文或错误元数据中明确声明的任务失败，不解释自然语言。

    ``retry_after_instruction_fix=true`` 表示员工保证修正输入后可以安全重放，
    例如输入校验在产生副作用前失败。
    """
    event = terminal.last_event
    if terminal.status == "completed":
        metadata = getattr(event, "content", None)
    elif terminal.status == "error":
        metadata = getattr(event, "additional_data", None)
    else:
        return None
    if not isinstance(metadata, dict):
        return None
    outcome = metadata.get("orchestration_task_outcome")
    if not isinstance(outcome, dict) or outcome.get("status") != "failed":
        return None
    reason = outcome.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        return None
    return reason.strip(), outcome.get("retry_after_instruction_fix") is True


def select_terminal_payload(
    terminal: DigitalWorkerTerminalState,
    payload: dict[str, Any],
    *,
    result_status: str,
) -> dict[str, Any]:
    """选择成功终态的 payload；非成功或有实际快照时保留原转换结果。

    Args:
        terminal: 运行时终态，累计正文已完成当前通道的保护和释放。
        payload: 完成事件经既有规则转换后的结果。
        result_status: 既有转换得到的 NodeResult 状态。

    Returns:
        无完成正文且已有累计正文时返回正文 payload，否则返回原 payload。
    """
    # 不能用快照真假值选择：空串、空结构、零和 False 都是实际完成结果。
    # 不改写完成事件，避免结果读取反过来改变 SSE、trace 或原始身份。
    # 团队／工作流累计文本可能来自成员，不作为其最终结果的替代来源。
    if (
        terminal.status == "completed"
        and result_status == "SUCCESS"
        and terminal.last_event_name == _COMPLETED_EVENT
        and getattr(terminal.last_event, "content", None) is None
        and terminal.accumulated_content
    ):
        return {"content": terminal.accumulated_content}
    return payload
