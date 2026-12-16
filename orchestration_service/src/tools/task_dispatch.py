"""编排派发的失败预算与候选排除规则。"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from digital_worker.followup import followup_step_id
from digital_worker.recovery import ErrorKind
from schema.result import NodeResult


_SAFE_RETRY_ERRORS = frozenset({
    ErrorKind.CONNECT_ERROR, ErrorKind.CONNECT_TIMEOUT, ErrorKind.HTTP_429,
})
_PRE_DISPATCH_ERRORS = _SAFE_RETRY_ERRORS | {
    ErrorKind.HTTP_4XX, ErrorKind.CONFIG_ERROR, ErrorKind.UNAVAILABLE,
}
_UNKNOWN_ERRORS = {
    ErrorKind.HTTP_5XX, ErrorKind.READ_TIMEOUT, ErrorKind.STREAM_INTERRUPT,
    ErrorKind.EMPTY_STREAM, ErrorKind.OTHER,
}


def _dependency_ids(step_id: str, plan: dict[str, dict[str, Any]]) -> set[str]:
    """返回步骤本身及其传递依赖。"""
    pending, visited = [step_id], set()
    while pending:
        current_id = pending.pop()
        if current_id not in visited:
            visited.add(current_id)
            pending.extend(plan.get(current_id, {}).get("depends_on", []))
    return visited


class TaskDispatchPolicy:
    """按顶层运行保存调度状态，计划更新和人工续跑不重置预算。"""

    def __init__(self, session_state: dict[str, Any], run_id: str) -> None:
        """读取本轮预算；新的顶层运行获得独立预算与员工排除名单。"""
        state = session_state.get("_task_dispatch_state")
        new_run = not isinstance(state, dict) or state.get("run_id") != run_id
        if new_run:
            state = {
                "run_id": run_id,
                "failures": 0,
                "steps": {},
                "excluded_agents": [],
                "history": [],
            }
            session_state["_task_dispatch_state"] = state
        self._state = state
        self._toolkit_state = session_state.setdefault("task_toolkit_state", {})

    def _plan(self) -> dict[str, dict[str, Any]]:
        """读取当前计划的步骤索引。"""
        return {step["step_id"]: step for step in self._toolkit_state.get("plan_steps", [])}

    def in_flight(self, step_id: str) -> bool:
        """判断当前步骤是否仍持有派发预留。"""
        return bool(self._state["steps"].get(step_id, {}).get("in_flight"))

    def plan_edit_error(self) -> str:
        """不并发覆盖在途计划。"""
        if any(step.get("in_flight") for step in self._state["steps"].values()):
            return "仍有步骤在执行，请等待结果后再更新计划。"
        return ""

    def check(self, step_id: str) -> str:
        """返回拒绝派发的原因，空字符串表示预算允许执行。"""
        steps = self._state["steps"]
        dependencies = _dependency_ids(step_id, self._plan())
        for current_id in dependencies:
            reason = steps.get(current_id, {}).get("stop_reason")
            if reason:
                return f"步骤 '{current_id}'：{reason}"
        step = steps.get(step_id, {})
        if self.in_flight(step_id) or self.in_flight(followup_step_id(step_id)):
            return "该步骤正在执行，不允许并发重复派发。"
        if step.get("attempts", 0) >= 3:
            return "该步骤已达到 3 次派发上限，请停止重派并汇总已有结果。"
        in_flight = sum(bool(item.get("in_flight")) for item in steps.values())
        if self._state["failures"] + in_flight >= 3:
            return (
                "本轮失败与在途派发已达到 3 次预算；"
                "请先等待在途结果，预算耗尽后停止重派并汇总已有结果。"
            )
        return ""

    def excluded_agents(
        self, step_id: str, *, allow_safe_retry: bool = False,
        instruction_fingerprint: str | None = None,
    ) -> set[str]:
        """排除失败员工，并按调用方允许的重试类型保留原员工。"""
        step = self._state["steps"].get(step_id, {})
        excluded = set(step.get("failed_agents", [])) | set(
            self._state["excluded_agents"]
        )
        if (
            (allow_safe_retry and step.get("last_error_kind") in _SAFE_RETRY_ERRORS)
            or self._can_correct(step, instruction_fingerprint)
        ):
            excluded.discard(step.get("last_agent_id", step.get("agent_id")))
        return excluded

    def _can_correct(self, step: dict[str, Any], fingerprint: str | None) -> bool:
        """仅凭员工明确声明与不同输入放行一次修正重试。"""
        return bool(
            fingerprint
            and step.get("last_instruction")
            and fingerprint != step["last_instruction"]
            and step.get("last_error_kind") == ErrorKind.WORKER_ERROR
            and step.get("retry_after_instruction_fix")
            and not step.get("correction_used")
            and step.get("last_agent_id") not in self._state["excluded_agents"]
        )

    def reserve(
        self, step_id: str, agent_id: str, *, allow_safe_retry: bool = False,
        instruction_fingerprint: str | None = None,
    ) -> str:
        """无等待地复核并占用预算，避免并行工具调用突破上限。"""
        reason = self.check(step_id)
        if reason:
            return reason
        if agent_id in self.excluded_agents(
            step_id, allow_safe_retry=allow_safe_retry,
            instruction_fingerprint=instruction_fingerprint,
        ):
            return "该员工已失败，请重新选择未失败的候选员工。"
        step = self._state["steps"].setdefault(
            step_id, {"attempts": 0, "failed_agents": []}
        )
        step["attempts"] += 1
        step["in_flight"] = True
        step["started"] = False
        step["agent_id"] = agent_id
        step["remote_run_id"] = None
        step["correcting"] = (
            agent_id == step.get("last_agent_id")
            and self._can_correct(step, instruction_fingerprint)
        )
        return ""

    def start(self, step_id: str, instruction_fingerprint: str) -> None:
        """标记已进入执行流；此前只有本地计划事件，不应记为远端失败。"""
        step = self._state["steps"][step_id]
        step["started"] = True
        step["last_instruction"] = instruction_fingerprint
        if step.pop("correcting", False):
            step["correction_used"] = True

    def note_remote_run(self, step_id: str, remote_run_id: str) -> None:
        """记住已启动的远端运行，生成器关闭时仍可追溯。"""
        self._state["steps"][step_id]["remote_run_id"] = remote_run_id

    @asynccontextmanager
    async def track(self, step_id: str) -> AsyncIterator[None]:
        """执行前关闭释放预留；执行中异常退出保护当前步骤免于重复启动。"""
        try:
            yield
        finally:
            step = self._state["steps"][step_id]
            if step["in_flight"]:
                if not step["started"]:
                    step["in_flight"] = False
                    step["attempts"] -= 1
                else:
                    self.complete(
                        step_id,
                        NodeResult(
                            node_id=step_id,
                            agent_id=step["agent_id"],
                            status="FAILED",
                            error_kind=ErrorKind.STREAM_INTERRUPT,
                        ),
                    )

    def complete(self, step_id: str, result: NodeResult) -> str:
        """记录实际派发结果，并返回供主智能体决策的预算与停止原因。"""
        step = self._state["steps"][step_id]
        step["in_flight"] = False
        result.attempt = step["attempts"]
        result.remote_run_id = result.remote_run_id or step.get("remote_run_id")
        if result.remote_run_id and result.error_kind in _PRE_DISPATCH_ERRORS:
            result.error_kind = ErrorKind.STREAM_INTERRUPT
        kind = result.error_kind
        step["last_error_kind"] = kind
        step["last_agent_id"] = result.agent_id
        step["retry_after_instruction_fix"] = result.retry_after_instruction_fix
        uncertain_note = ""
        if result.status in {"FAILED", "TIMEOUT"}:
            self._state["failures"] += 1
            if result.agent_id not in step["failed_agents"]:
                step["failed_agents"].append(result.agent_id)
            uncertain = not kind or kind in _UNKNOWN_ERRORS
            # 连接/配置类失败与远端状态不确定（已过自动重试/续接仍未恢复）都说明该员工
            # 本轮不可靠：本轮所有步骤都不再派给它，新一轮重置后恢复可用。状态不确定时
            # 不锁步骤，允许改派其他候选；原运行由调用方通知取消（不保证送达），可能的
            # 重复副作用交由主 Agent 向用户说明。
            if uncertain or kind in {
                ErrorKind.CONNECT_ERROR, ErrorKind.CONNECT_TIMEOUT,
                ErrorKind.CONFIG_ERROR, ErrorKind.UNAVAILABLE,
            }:
                if result.agent_id not in self._state["excluded_agents"]:
                    self._state["excluded_agents"].append(result.agent_id)
            if uncertain:
                uncertain_note = (
                    f"远端执行状态不确定（error_kind={kind or 'none'}），原员工可能已执行部分操作，"
                    "本轮不再派发给该员工；有其他合适候选时可改派，并在最终回复中说明原员工"
                    "中途中断及改派情况，涉及发送、提交等操作时提醒用户留意是否重复。"
                    # 连接中断不等于有异步结果待返回，等待必须有可核对的回传依据：平台的
                    # 注册通知，或数字员工在返回内容里的明确声明（协议约定的结构化受理
                    # 事件尚未落地），不能凭"远端可能还在跑"的猜测。
                    "仅凭远端执行状态不确定不能等待；"
                    "只有已收到对应任务的平台异步任务注册通知，"
                    "或数字员工在返回内容中明确写明结果会另行投递到本会话收件箱时，才可等待；"
                    "否则不要调用 `wait` 等它。"
                )
        self._state["history"].append(
            {
                "step_id": step_id,
                "agent_id": result.agent_id,
                "attempt": result.attempt,
                "status": result.status,
                "error_kind": kind,
                "remote_run_id": result.remote_run_id,
            }
        )
        reason = self.check(step_id)
        return (
            f"调度记录：step_dispatches={step['attempts']}/3，"
            f"run_failures={self._state['failures']}/3，"
            f"error_kind={kind or 'none'}。"
            + uncertain_note
            + (reason or "优先选择未失败的候选。")
        )


def should_cancel_remote_run(result: NodeResult) -> bool:
    """远端已启动但结果未知时需通知原员工取消，避免改派后新旧两次执行并存。

    须在 ``TaskDispatchPolicy.complete`` 之后调用：它补齐 ``remote_run_id``，并把
    已启动运行上的建连类错误归为流中断。
    """
    return (
        bool(result.remote_run_id)
        and result.status in {"FAILED", "TIMEOUT"}
        and (not result.error_kind or result.error_kind in _UNKNOWN_ERRORS)
    )
