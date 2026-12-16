"""Workflow 的计费步骤适配：把框架上下文/输出映射到 ``billing.service`` 的用例。

本模块只做三件事：读上下文、取得本 run 的 ``RunUsage``、把结果包成 ``StepOutput``；
预取、算费、落库、汇总与状态释放都在 ``billing`` 包内实现。

  - ``summarize_token_cost_step``：``calculate_token_cost`` 步骤 executor；
  - ``try_summarize_token_cost``：取消/异常分支的兜底结算；仅在拿不到 session_state 时
    才走 DB 汇总，空字典或无本轮记录**不**改为查库；
  - ``TokenCostDetail`` / ``TokenCostSummary`` 从 ``billing.models`` 转出，供步骤输出
    的 ``asdict`` 序列化保持原字段结构。
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Any

from agno.utils.log import log_info, log_warning
from agno.workflow.types import StepInput, StepOutput

from billing.models import (
    SettlementResult,
    TokenCostDetail,
    TokenCostSummary,
)
from billing.service import begin_run, query_workflow_cost_summary
from workflow.workflow_helper import current_workflow_run_id

__all__ = [
    "TokenCostDetail",
    "TokenCostSummary",
    "summarize_token_cost_step",
    "try_summarize_token_cost",
]


def _log_settlement(run_id: str, result: SettlementResult) -> None:
    """记录一次结算的汇总与落库情况（未全部落库时升级为告警）。"""
    if result.summary is None:
        return
    summary = result.summary
    message = (
        f"token_cost_summary run_id={run_id} "
        f"total_cost={summary.total.cost:.6f} "
        f"model_count={len(summary.details)} "
        f"persisted={result.persisted_rows}/{result.requested_rows}"
    )
    if result.requested_rows and not result.fully_persisted:
        log_warning(f"{message}（明细未全部落库，DB 汇总会少于本步骤返回值）")
        return
    log_info(message)


async def summarize_token_cost_step(step_input: StepInput) -> StepOutput:
    """集中算费落库并汇总本次 workflow 的 token 费用（``calculate_token_cost`` 步骤）。

    从本 run 的账本（由 ``begin_run`` 从 session_state 恢复/取得）读取 per-request
    数据，集中算费（per-request，阶梯不跨档），一次异步批量写入明细表（每请求一行），
    汇总 ``TokenCostSummary`` 返回前端，并释放本轮状态。

    设计要点：
      - 算费与落库集中在结算用例内完成（不在事件流里算费/落库）；
      - 标题 Agent 的 token 由 ``session_summary.py`` 独立落库，不进入本流程；
      - 落库失败不影响工作流结果（on_error="skip"），但仍释放本轮状态。

    Args:
        step_input: agno 框架传入的步骤输入。

    Returns:
        StepOutput：包含 ``TokenCostSummary`` 字典的步骤输出，无记录时内容为空。
    """
    workflow_session = step_input.workflow_session
    workflow_run_id = current_workflow_run_id(workflow_session)
    if not workflow_run_id:
        log_warning("summarize_token_cost_step: 无法获取 workflow_run_id，跳过")
        return StepOutput(content=None)

    session_state = (
        getattr(workflow_session, "session_data", None) or {}
    ).get("session_state")
    if not isinstance(session_state, dict):
        # 与旧行为一致：拿不到活会话态时不在步骤里查库。
        return StepOutput(content=None)

    usage = begin_run(
        session_state,
        run_id=workflow_run_id,
        session_id=getattr(workflow_session, "session_id", None),
        real_user_id=session_state.get("real_user_id"),
    )
    result = await usage.finalize()
    _log_settlement(workflow_run_id, result)
    if result.summary is None:
        return StepOutput(content=None)

    return StepOutput(content=asdict(result.summary))


async def try_summarize_token_cost(
    run_id: str,
    session_state: dict[str, Any] | None = None,
    *,
    session_id: str | None = None,
    real_user_id: str | None = None,
) -> None:
    """fire-and-forget：取消/异常后结算已有 per-request 数据。

    在 ``_aexecute_stream`` 的取消/异常分支中调用：有 ``session_state`` 时走正常结算；
    为 None 时退化为只读查询已落库行并记录汇总日志（旧行为）。失败静默忽略——
    记账失败不影响业务。

    取消路径同样传入 ``session_id`` / ``real_user_id``，避免兜底结算的明细丢失会话
    维度（此前这里只传 run_id 与 session_state）。

    Args:
        run_id: 顶层 workflow run_id。
        session_state: workflow run 的 session_state；为 None 时只查库汇总。
        session_id: workflow session_id。
        real_user_id: 会话发起人 ``{project}_{email}``。
    """
    try:
        if session_state is not None:
            usage = begin_run(
                session_state,
                run_id=run_id,
                session_id=session_id,
                real_user_id=real_user_id,
            )
            result = await usage.finalize()
            _log_settlement(run_id, result)
            return
        summary = await query_workflow_cost_summary(run_id)
        if summary is not None:
            # 必须用 f-string 预格式化：agno 的 log_info 签名是
            # (msg, center=False, symbol="*", *args)，前两个位置参数会被 center/symbol
            # 吞掉，%-占位符取不到参数会抛 TypeError，且整行日志不落盘。
            log_info(
                f"token_cost_summary run_id={run_id} "
                f"total_cost={summary.total.cost:.6f} "
                f"model_count={len(summary.details)}"
            )
    except Exception:
        pass
