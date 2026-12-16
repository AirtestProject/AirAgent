from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class NodeResult(BaseModel):
    node_id: str
    agent_id: str
    status: Literal["SUCCESS", "FAILED", "TIMEOUT", "CANCELLED"]
    payload: dict[str, Any] = Field(default_factory=dict)
    error_code: str | None = None
    error_message: str | None = None
    error_kind: str | None = None
    remote_run_id: str | None = None
    retry_after_instruction_fix: bool = False
    latency_ms: int | None = None
    confidence: float | None = None
    attempt: int = 0
    # token 开销快照（远程数字员工运行结束时回传的 RunMetrics 序列化结果）。
    # 字段对齐 billing.models.TokenUsageMetrics + 可选 provider/model_id。
    metrics: dict[str, Any] | None = None
    # 续跑路径标记：终态内容可能未经 RunContent 增量流式捕获（见
    # DigitalWorkerTerminalState.content_may_exceed_streamed），success 分支
    # 据此决定是否把 result_summary 附加给主 Agent，避免结果缺失。
    content_may_exceed_streamed: bool = False


class AggregationResult(BaseModel):
    trace_id: str
    status: Literal["SUCCESS", "PARTIAL_SUCCESS", "FAILED", "CANCELLED"]
    final_payload: dict[str, Any] = Field(default_factory=dict)
    warnings: list[str] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)
