# coding=utf-8
"""workflow 维度的费用汇总（无 session_state 时的数据库兜底口径）。

从明细表按 ``workflow_run_id`` 查询并汇总为 ``TokenCostSummary``：只做读取与汇总，
不含算费。排除 ``title_agent`` 的既有规则保持不变；``cost=0`` 的模型行仍纳入
token 总量与明细，不被静默丢弃。
"""

from __future__ import annotations

from billing.db.repository import get_workflow_cost_summary
from billing.models import TokenCostDetail, TokenCostSummary


def summarize_workflow_cost(workflow_run_id: str) -> TokenCostSummary | None:
    """从明细表查询指定 workflow 的费用并汇总。

    Args:
        workflow_run_id: 顶层 OrchestrationWorkflow 的 run_id。

    Returns:
        TokenCostSummary: 汇总结果；无有效记录时返回 None。
    """
    rows = get_workflow_cost_summary(workflow_run_id)
    if not rows:
        return None

    groups: dict[str, TokenCostDetail] = {}
    for row in rows:
        mid = row.get("model_id") or "(unknown)"
        if mid not in groups:
            groups[mid] = TokenCostDetail(model_id=mid)
        detail = groups[mid]
        detail.input_tokens += int(row.get("input_tokens", 0) or 0)
        detail.output_tokens += int(row.get("output_tokens", 0) or 0)
        detail.cache_read_tokens += int(row.get("cache_read_tokens", 0) or 0)
        detail.cache_write_tokens += int(row.get("cache_write_tokens", 0) or 0)
        detail.reasoning_tokens += int(row.get("reasoning_tokens", 0) or 0)
        detail.total_tokens += int(row.get("total_tokens", 0) or 0)
        detail.cost += float(row.get("cost", 0) or 0)

    total = TokenCostDetail(model_id="total")
    details: list[TokenCostDetail] = []
    for detail in groups.values():
        total.input_tokens += detail.input_tokens
        total.output_tokens += detail.output_tokens
        total.cache_read_tokens += detail.cache_read_tokens
        total.cache_write_tokens += detail.cache_write_tokens
        total.reasoning_tokens += detail.reasoning_tokens
        total.total_tokens += detail.total_tokens
        total.cost += detail.cost
        details.append(detail)

    return TokenCostSummary(total=total, details=details)


__all__ = ["summarize_workflow_cost"]
