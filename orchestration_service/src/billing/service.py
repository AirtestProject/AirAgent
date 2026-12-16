# coding=utf-8
"""计费业务门面：在线调用方接入计费的唯一入口。

设计约束：

  - 一次 workflow run 的用量用 ``begin_run`` 取得的 ``RunUsage`` 承载：采集、远程终态
    收尾、结算都挂在这个对象上，调用方不再逐次拼装
    ``session_state`` / ``run_id`` / ``session_id`` / ``real_user_id``，也不需要自己判断
    "新 run 还是续跑"（``begin_run`` 内部完成恢复与清理）；
  - ``run_id`` 必填：缺失直接抛 ``ValueError``，不再把"空 run 标记"隐式当成本轮；
  - 只导出**用例**：``begin_run`` / ``clear_usage`` / 直接运行记账 / 结算查询及
    ``RemoteMetricsAccumulator``；不导出表、写入器、价格策略、暂存键或身份工具；
  - 同步 / 异步边界是契约的一部分：采集与远程收尾是**无 I/O 的同步**动作；
    直接记账、结算与结算查询是**必须 await** 的异步入口，同步数据库往返在线程中完成；
  - 门面只做委托与显式导出，不承接结算、框架转换或存储实现。

数据类型（``TokenUsageMetrics`` / ``TokenCostSummary`` / ``SettlementResult`` 等）从
``billing.models`` 导入，不在此重复导出。
"""

from __future__ import annotations

import asyncio
from typing import Any

from billing.models import RecordOutcome, TokenCostSummary, TokenUsageScope
from billing.reporting.summary import summarize_workflow_cost
from billing.usage.direct import record_run_usage as _record_run_usage
from billing.usage.remote import RemoteMetricsAccumulator
from billing.usage.staging import RunUsage, begin_run, clear_usage


async def record_run_usage(
    run_output: Any,
    *,
    scope: TokenUsageScope,
    agent_id: str,
    session_id: str | None,
    workflow_run_id: str | None,
    real_user_id: str | None = None,
    project: str | None = None,
    email: str | None = None,
) -> RecordOutcome:
    """记录一次直接运行（标题 / 决策 Agent 等非 workflow 采集路径）的用量。

    必须 await：内部先预热定价（网络），再在线程中完成同步数据库往返与身份兜底。

    Args:
        run_output: agno ``RunOutput``，需含 ``run_id`` 与 ``metrics``。
        scope: 计费范围（``billing.models`` 的 scope 常量）。
        agent_id: 业务侧 Agent 标识。
        session_id: 父会话 ID；缺失时跳过记账。
        workflow_run_id: 关联的 workflow run ID。
        real_user_id: 会话发起人 ``{project}_{email}``；提供时优先据此拆分维度。
        project: 未提供 ``real_user_id`` 时的项目名。
        email: 未提供 ``real_user_id`` 时的邮箱。

    Returns:
        RecordOutcome: ``RECORDED`` 已入库；``SKIPPED`` 无 run_id/会话 ID 或用量全零；
            ``FAILED`` 存储未装配或写入异常。记账失败不抛错，不影响业务主流程。
    """
    return await _record_run_usage(
        run_output,
        scope=scope,
        agent_id=agent_id,
        session_id=session_id,
        workflow_run_id=workflow_run_id,
        real_user_id=real_user_id,
        project=project,
        email=email,
    )


async def query_workflow_cost_summary(workflow_run_id: str) -> TokenCostSummary | None:
    """无 session_state 时的 DB 汇总兜底（必须 await，同步查询在线程中完成）。

    与 ``RunUsage.finalize`` 的区别：这里读**已落库**的明细（原始金额口径），
    ``finalize`` 返回本轮**已计算**的汇总。两者在写入失败时会不一致。

    Args:
        workflow_run_id: 顶层 workflow run id。

    Returns:
        TokenCostSummary: 汇总结果；无记录时 None。
    """
    return await asyncio.to_thread(summarize_workflow_cost, workflow_run_id)


__all__ = [
    "begin_run",
    "RunUsage",
    "clear_usage",
    "record_run_usage",
    "query_workflow_cost_summary",
    "RemoteMetricsAccumulator",
]
