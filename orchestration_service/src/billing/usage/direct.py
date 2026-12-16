# coding=utf-8
"""直接运行记账用例：标题 Agent / 决策 Agent 的 run 级用量落库。

流程（与迁移前逐条对应）：提取 metrics → 选代表模型 → 预热定价 → 单行写入。
服务层负责算费与业务判定，存储只接收已计算金额。框架字段选择在
``billing.usage.agno_adapter``，本模块只编排。

记账失败不阻断业务：任何提取或写入异常都只记日志并返回 ``FAILED``；
无数据 / 无归属 ID 时返回 ``SKIPPED``，调用方据此区分"没记"与"记失败"。
"""

from __future__ import annotations

import asyncio
from typing import Any

from agno.utils.log import log_exception

from billing.db.writer import record_usage
from billing.identity import split_user_id
from billing.models import RecordOutcome, TokenUsageMetrics, TokenUsageScope
from billing.pricing.strategy import calculate_run_cost, get_pricing_strategy
from billing.usage import agno_adapter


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
    """把一次直接运行（非 workflow per-request 采集路径）的用量记一行明细。

    Args:
        run_output: agno ``RunOutput``，需含 ``run_id`` 与 ``metrics``。
        scope: 计费范围（``billing.models`` 的 scope 常量）。
        agent_id: 业务侧 Agent 标识，写入 ``token_usage_log.agent_id``。
        session_id: 父会话 ID；缺失时跳过（无法归属会话）。
        workflow_run_id: 关联的 workflow run ID。
        real_user_id: 会话发起人 ``{project}_{email}``；提供时优先据此拆分维度。
        project: 未提供 ``real_user_id`` 时使用的项目名。
        email: 未提供 ``real_user_id`` 时使用的邮箱；为空时由存储层按原规则兜底。

    Returns:
        RecordOutcome: 入库结果；无 run_id/会话 ID、metrics 全零时为 ``SKIPPED``，
            写入失败或异常时为 ``FAILED``。
    """
    try:
        if run_output is None:
            return RecordOutcome.SKIPPED
        run_id = getattr(run_output, "run_id", None)
        if not run_id or not session_id:
            return RecordOutcome.SKIPPED

        metrics: TokenUsageMetrics = agno_adapter.metrics_of(run_output)
        if metrics.is_empty():
            # 空 metrics（如纯本地短路）不落库，避免 0 行污染明细表。
            return RecordOutcome.SKIPPED

        model_id = agno_adapter.primary_model_id(run_output)

        # 预热定价缓存：本路径不经 calculate_token_cost 步骤，须在此补一次 preload，
        # 使随后同步算费命中缓存、避免 default 兜底 cost=0 与未命中告警。
        # 预取失败不阻塞落库（未命中仍走兜底，cost=0，不影响 token 写入）。
        if model_id:
            try:
                await get_pricing_strategy().preload([model_id])
            except Exception:  # noqa: BLE001
                pass

        request_time = agno_adapter.run_output_request_time(run_output)
        cost = calculate_run_cost(
            model_id=model_id,
            input_tokens=metrics.input_tokens,
            output_tokens=metrics.output_tokens,
            total_tokens=metrics.total_tokens,
            cache_read_tokens=metrics.cache_read_tokens,
            cache_write_tokens=metrics.cache_write_tokens,
            reasoning_tokens=metrics.reasoning_tokens,
            request_time=request_time,
        )

        if real_user_id is not None:
            project, email = split_user_id(real_user_id)

        # 同步数据库往返（含身份兜底查询）整体放到线程里，不阻塞事件循环。
        written = await asyncio.to_thread(
            record_usage,
            scope=scope,
            agent_id=agent_id,
            session_id=session_id,
            run_id=str(run_id),
            workflow_run_id=workflow_run_id,
            metrics=metrics,
            model_id=model_id,
            project=project,
            email=email,
            cost=cost,
            request_time=request_time,
        )
        return RecordOutcome.RECORDED if written else RecordOutcome.FAILED
    except Exception:  # noqa: BLE001 - 记账失败不影响业务主流程
        log_exception(
            "直接运行 token 记账失败 scope=%s agent_id=%s session_id=%s",
            scope,
            agent_id,
            session_id,
        )
        return RecordOutcome.FAILED


__all__ = ["record_run_usage"]
