# coding=utf-8
"""计费数据契约：用量容器、计费范围与费用汇总模型。

本模块只放纯数据契约（dataclass / 类型别名），不含表定义、SQL、定价规则或业务判定，
可被上层自由导入而不引入数据库或 Agno 依赖。``TokenUsageMetrics`` 保持 duck-typed 的
字段映射，不 import Agno 类型：它同时承担数字员工终态 metrics 载荷的序列化职责。
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import StrEnum
from math import isfinite
from typing import Any, Literal, TypedDict

# 计费范围枚举：
#   - loop_agent / title_agent / webhook_agent：内部分析口径，默认对前端隐藏
#   - remote_worker：远程数字员工单次 run 开销（前端可见）
TokenUsageScope = Literal["loop_agent", "title_agent", "remote_worker", "webhook_agent"]

# 来源标识取值（采集入口的 ``scope``）：本地主 Agent / 子 Agent 的模型请求，与远程数字
# 员工的模型请求。各调用点只允许使用这四个常量，不再写字面量——门面签名按
# ``TokenUsageScope`` 收窄，拼错在类型检查阶段就能发现。
LOOP_AGENT_SCOPE: TokenUsageScope = "loop_agent"
REMOTE_WORKER_SCOPE: TokenUsageScope = "remote_worker"
TITLE_AGENT_SCOPE: TokenUsageScope = "title_agent"
WEBHOOK_AGENT_SCOPE: TokenUsageScope = "webhook_agent"


class RecordOutcome(StrEnum):
    """直接记账的结果。

    用三值替代布尔：调用方需要区分"没有可记的数据"（正常跳过）与"记账失败"
    （存储未装配或写入异常），布尔值无法表达这个差别。
    """

    RECORDED = "recorded"
    SKIPPED = "skipped"
    FAILED = "failed"


def coerce_token_count(value: Any) -> int:
    """把上游 token 字段转成可累计的 ``int``，异常形状统一收敛为 0。

    上游（远程数字员工 / LLM 网关）可能把 token 字段写成脱敏标记（线上观测到
    ``'[redacted]'``）、浮点字符串或空值。计费与观测**不得因字段形状异常抛错**：
    这类异常会从事件流迭代处一路冒泡，把整轮数字员工调用判成失败。故非数值一律
    按 0 记账；真实用量缺失由结算侧的零用量审计行体现，不需要在此重复告警。

    Args:
        value: 上游下发的原始 token 字段值，类型不保证。

    Returns:
        int: 可安全累计的整数；``None`` / 空串 / 非数值 / 非有限浮点均返回 0。
    """
    if value is None:
        return 0
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if isfinite(value) else 0
    try:
        text = str(value).strip()
        if not text:
            return 0
        try:
            return int(text)
        except ValueError:
            # 兼容 "12.0" 这类浮点字符串；仍失败说明是非数值（如脱敏标记）。
            number = float(text)
            return int(number) if isfinite(number) else 0
    except (TypeError, ValueError):
        return 0


@dataclass
class TokenUsageMetrics:
    """六个 token 字段的轻量容器，与 agno BaseMetrics 字段对齐。"""

    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    reasoning_tokens: int = 0

    @classmethod
    def from_agno_metrics(cls, metrics: Any) -> "TokenUsageMetrics":
        """从 agno ``RunMetrics``/``BaseMetrics`` 对象提取 token 字段。

        Args:
            metrics: agno 的 metrics 对象，可能为 None。

        Returns:
            TokenUsageMetrics：所有缺失字段填 0。
        """
        if metrics is None:
            return cls()
        return cls(
            input_tokens=coerce_token_count(getattr(metrics, "input_tokens", 0)),
            output_tokens=coerce_token_count(getattr(metrics, "output_tokens", 0)),
            total_tokens=coerce_token_count(getattr(metrics, "total_tokens", 0)),
            cache_read_tokens=coerce_token_count(getattr(metrics, "cache_read_tokens", 0)),
            cache_write_tokens=coerce_token_count(getattr(metrics, "cache_write_tokens", 0)),
            reasoning_tokens=coerce_token_count(getattr(metrics, "reasoning_tokens", 0)),
        )

    @classmethod
    def from_dict(cls, data: dict | None) -> "TokenUsageMetrics":
        """从 dict 反序列化（远程数字员工 terminal state.metrics 用 dict 存储）。"""
        if not data:
            return cls()
        return cls(
            input_tokens=coerce_token_count(data.get("input_tokens", 0)),
            output_tokens=coerce_token_count(data.get("output_tokens", 0)),
            total_tokens=coerce_token_count(data.get("total_tokens", 0)),
            cache_read_tokens=coerce_token_count(data.get("cache_read_tokens", 0)),
            cache_write_tokens=coerce_token_count(data.get("cache_write_tokens", 0)),
            reasoning_tokens=coerce_token_count(data.get("reasoning_tokens", 0)),
        )

    def to_dict(self) -> dict:
        return asdict(self)

    def is_empty(self) -> bool:
        """是否六个 token 字段全为 0。"""
        return (
            self.input_tokens == 0
            and self.output_tokens == 0
            and self.total_tokens == 0
            and self.cache_read_tokens == 0
            and self.cache_write_tokens == 0
            and self.reasoning_tokens == 0
        )

    def add(self, other: "TokenUsageMetrics") -> "TokenUsageMetrics":
        """累加另一个 metrics（用于按 (provider, model_id) 聚合多次事件）。"""
        return TokenUsageMetrics(
            input_tokens=self.input_tokens + other.input_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            total_tokens=self.total_tokens + other.total_tokens,
            cache_read_tokens=self.cache_read_tokens + other.cache_read_tokens,
            cache_write_tokens=self.cache_write_tokens + other.cache_write_tokens,
            reasoning_tokens=self.reasoning_tokens + other.reasoning_tokens,
        )


class TokenUsageRecord(TypedDict, total=False):
    """一条 per-request 暂存记录（采集写入、结算读取的同一契约）。

    会话态里的持久化表示就是这份 dict（JSON 可序列化，不保存模型实例）。``total=False``
    表示字段可缺失——旧暂停数据里的同名旧字段可能不全，缺失处理统一由
    :func:`normalize_token_usage_record` 给出，调用点不得各自猜默认值。

    记录不再携带"所属 workflow run"字段：run 归属由 ``billing.usage.staging`` 的账本
    按 run 分组承担（旧数据的 ``workflow_run_id`` 字段只在迁移时读取并丢弃）。

    Attributes:
        request_id: 采集时生成的稳定标识，跨会话态快照合并时用于精确去重。
        scope: 计费范围。
        agent_id: 来源 Agent / 数字员工标识。
        run_id: 模型请求所属的事件 run id（幂等键的来源）。
        request_time: 请求发生时间（Unix 秒）；缺失表示无法判定（**不补当前时间**）。
        provider: 模型提供方。
        model_id: 模型标识。
        input_tokens / output_tokens / total_tokens / cache_read_tokens
            / cache_write_tokens / reasoning_tokens: 六维用量。
        cost: 结算阶段就地写回的已计算金额（采集阶段不存在该键）。
    """

    request_id: str
    scope: str
    agent_id: str
    run_id: str
    request_time: int | float | None
    provider: str
    model_id: str | None
    input_tokens: int
    output_tokens: int
    total_tokens: int
    cache_read_tokens: int
    cache_write_tokens: int
    reasoning_tokens: int
    cost: float


def normalize_token_usage_record(record: dict) -> TokenUsageRecord:
    """把暂存里的原始 dict 归一化为 ``TokenUsageRecord``（宽容读取，不改原字典）。

    只做**缺失字段的默认值集中化**：token 维度缺省 0、字符串维度缺省空串、
    ``request_time`` 缺省保留 None（不做时间回填）、``run_id`` 缺省空串。
    不排序、不补时间、不丢弃任何原字段，因此旧暂停数据与 JSON 往返后的记录形状保持不变。

    Args:
        record: 会话态里的原始 per-request 记录。

    Returns:
        TokenUsageRecord: 归一化后的记录（新 dict，不修改入参）。
    """
    return TokenUsageRecord(
        scope=str(record.get("scope") or ""),
        agent_id=str(record.get("agent_id") or ""),
        run_id=str(record.get("run_id") or ""),
        workflow_run_id=str(record.get("workflow_run_id") or ""),
        request_time=record.get("request_time"),
        provider=str(record.get("provider") or ""),
        model_id=record.get("model_id"),
        input_tokens=coerce_token_count(record.get("input_tokens", 0)),
        output_tokens=coerce_token_count(record.get("output_tokens", 0)),
        total_tokens=coerce_token_count(record.get("total_tokens", 0)),
        cache_read_tokens=coerce_token_count(record.get("cache_read_tokens", 0)),
        cache_write_tokens=coerce_token_count(record.get("cache_write_tokens", 0)),
        reasoning_tokens=coerce_token_count(record.get("reasoning_tokens", 0)),
        cost=float(record.get("cost", 0.0) or 0.0),
    )


@dataclass
class TokenCostDetail:
    """单个模型的 token 费用明细。"""

    model_id: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    reasoning_tokens: int = 0
    total_tokens: int = 0
    cost: float = 0.0


@dataclass
class TokenCostSummary:
    """本次 workflow 的 token 费用汇总。

    Attributes:
        total: 所有模型汇总的 token 总量和总费用。
        details: 按 model_id 分组的明细列表。
    """

    total: TokenCostDetail = field(default_factory=TokenCostDetail)
    details: list[TokenCostDetail] = field(default_factory=list)


@dataclass
class SettlementResult:
    """一次 run 结算的结果：本轮计算汇总 + 实际入库行数。

    ``summary`` 始终按"已计算"口径返回（记账失败也算出了金额），``persisted_rows``
    用来区分"算出来但没落库"（存储未装配 / 写入失败）与"正常写入"。调用方因此不必
    用 ``None`` 或布尔值去猜"没数据"还是"写失败"。

    Attributes:
        summary: 本轮按模型汇总的费用；本轮没有记录时为 None。
        requested_rows: 本轮应写入的明细行数。
        persisted_rows: 实际写入成功的行数（冲突覆盖也计数）。
    """

    summary: TokenCostSummary | None = None
    requested_rows: int = 0
    persisted_rows: int = 0

    @property
    def has_usage(self) -> bool:
        """本轮是否有可结算的用量（与是否落库无关）。"""
        return self.summary is not None

    @property
    def fully_persisted(self) -> bool:
        """本轮明细是否全部落库；无明细时返回 False（没有可确认的写入）。"""
        return self.requested_rows > 0 and self.persisted_rows >= self.requested_rows


__all__ = [
    "TokenUsageScope",
    "LOOP_AGENT_SCOPE",
    "REMOTE_WORKER_SCOPE",
    "TITLE_AGENT_SCOPE",
    "WEBHOOK_AGENT_SCOPE",
    "RecordOutcome",
    "coerce_token_count",
    "TokenUsageMetrics",
    "TokenUsageRecord",
    "normalize_token_usage_record",
    "TokenCostDetail",
    "TokenCostSummary",
    "SettlementResult",
]
