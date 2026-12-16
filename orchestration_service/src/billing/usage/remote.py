# coding=utf-8
"""远程数字员工终态用例：错误标记、用量来源选择、零用量审计补齐与终态 metrics 聚合。

三个职责分开：

  - ``complete_remote_usage``：终态时按 agent 写入错误标记，并决定本次远程 run 的用量
    来源——上游**没有下发任何模型请求事件**时，用终态完成事件（``RunCompleted``）携带的
    汇总 ``metrics`` 补记 per-model 记录；其余情况沿用 per-request 采集结果，一条都没
    采到则补一条全零审计记录，使 ``finalize`` 仍能落一行可巡检的明细。它只往本 run 的
    账本里写**记录/标记**，不直接落库，也不构造第二套记账来源。
  - ``RemoteMetricsAccumulator``：把远程完成事件的 metrics 累加为
    ``DigitalWorkerTerminalState.metrics`` 载荷（仅供展示/审计），每次远程流独享一个
    实例，不挂共享服务、不持久化。
  - 用量来源互斥：终态 metrics 兜底与 per-request 采集**永不叠加**——前者只在本次远程流
    一个 ``ModelRequestStarted`` / ``ModelRequestCompleted`` 都没出现过时生效（判据由调用方
    ``digital_worker.runtime`` 以 ``model_events_seen`` 传入）。同一批 token 被两条来源
    各记一次会直接翻倍计费。
"""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from agno.utils.log import log_info, log_warning

from billing.models import REMOTE_WORKER_SCOPE, TokenUsageMetrics
from billing.usage import agno_adapter

# 远程审计记录用的占位模型：无真实模型事件可归属，价格恒为 0。
_FALLBACK_MODEL_ID = "unknown"


def complete_remote_usage(
    records: list[dict[str, Any]],
    errors: dict[str, bool],
    *,
    agent_id: str,
    remote_run_id: str | None,
    is_error: bool,
    terminal_event: Any = None,
    model_events_seen: bool = False,
) -> None:
    """远程数字员工终态收尾：先写错误标记，再按用量来源补记或补审计记录。

    顺序保持原实现（先标记、后补记）：标记只影响本 run 的 ``is_error``，补记只增加记录，
    两者互不依赖。

    用量来源二选一（**互斥**，见下），由 ``model_events_seen`` 与 ``terminal_event`` 决定：

      1. ``terminal_event`` 是终态完成事件且本次远程流**没出现过**模型请求事件 ⇒ 以它携带
         的汇总 ``metrics`` 补记 per-model 记录（``RunCompleted`` 兜底口径）；
      2. 其余情况 ⇒ 保持 per-request 采集结果；一条都没采到时补一条全零审计记录。

    ``remote_run_id`` 允许为空：错误标记仍按 agent 写入，但**不补零用量审计行**（无远程
    run 标识时无法构造幂等键，补了反而会污染该 agent 的下一轮记录）。终态 metrics 兜底
    不受它影响——补记记录的幂等键取自**终态事件自带的 run_id**，只有该字段也缺失时才
    放弃兜底并降级为审计行。

    Args:
        records: 本 run 的 per-request 记录列表（就地追加记录）。
        errors: 本 run 的错误标记映射（就地写入）。
        agent_id: 数字员工业务 ID，与采集入口写入的 agent_id 对齐。
        remote_run_id: 远程一次 run 的真实 run_id；为空时只写错误标记。
        is_error: 本次终态是否为运行错误（error/timeout 为 True；completed/cancelled
            为 False，取消属主动行为，不算运行错误）。
        terminal_event: 终态完成事件（``RunCompleted`` / ``TeamRunCompleted`` /
            ``WorkflowCompleted``）；非完成终态（error/cancel/timeout）传 None。
        model_events_seen: 本次远程流是否出现过 ``ModelRequestStarted`` /
            ``ModelRequestCompleted``（任一即可）。为 True 时**绝不**使用终态 metrics，
            避免同一批 token 被两种来源各记一次。
    """
    _mark_remote_run_error(errors, agent_id=agent_id, is_error=is_error)
    if terminal_event is not None and not model_events_seen:
        # 兜底补记属于"记账附加动作"：解析/求和异常只降级为审计行，绝不能让异常
        # 从终态收尾抛出——那会打断远程事件流，把已成功的 run 变成失败。
        try:
            appended = _append_terminal_metrics_records(
                records, terminal_event, agent_id=agent_id
            )
        except Exception:  # noqa: BLE001
            log_warning(
                f"remote_worker 终态 metrics 兜底补记失败，降级为零用量审计: agent_id={agent_id}",
                exc_info=True,
            )
            appended = 0
        if appended:
            return
    if not remote_run_id:
        return
    _ensure_remote_worker_audit_record(records, agent_id=agent_id, remote_run_id=remote_run_id)


def _append_terminal_metrics_records(
    records: list[dict[str, Any]],
    event: Any,
    *,
    agent_id: str,
) -> int:
    """用终态完成事件的汇总 metrics 补记 per-model 用量记录，返回追加条数。

    适用场景：上游（如 claude-agent 这类 CLI/SDK 外部适配器）把一次 run 的用量只放在
    终态 ``RunCompleted.metrics`` 里，全程不下发 ``ModelRequestCompleted``。此时
    per-request 采集一条都收不到，若不兜底，本 run 在明细表里只有一条全零审计行。

    记录口径（与 per-request 采集保持一致，结算侧无需区分来源）：
      - ``scope`` 固定 ``remote_worker``；``agent_id`` 用调用方传入的业务 ID；
      - ``run_id`` 取**事件自带的 run_id**（已由 runtime 改写成
        ``{step_id}:{remote_run_id}:{workflow_run_id}``），与真实 per-request 记录的
        run_id 同形，既能让 ``run_id#seq`` 幂等键唯一，也让两者可被同一条查询归组；
      - 一条记录对应终态 metrics 的一个 ``(provider, model_id)`` 分项；无分项时用顶层
        汇总（模型留空，结算落 None）；
      - ``request_time`` 取事件 ``created_at``（缺失兜底收集时刻），供按请求时刻选档。

    幂等：同一 ``(agent_id, run_id)`` 已有 remote_worker 记录时直接跳过——既覆盖"同一
    远程 run 的多个终态"（如续跑重入），也覆盖"先有真实 per-request 记录、后到终态"的
    情形（此时不应再用汇总值覆盖/叠加）。

    Args:
        records: 本 run 的记录列表（就地追加）。
        event: 终态完成事件。
        agent_id: 数字员工业务 ID。

    Returns:
        int: 实际追加的记录条数；0 表示不该/无法兜底（调用方应继续走审计兜底）。
    """
    if not isinstance(records, list):
        return 0
    run_id = str(getattr(event, "run_id", "") or "")
    if not run_id:
        # 无 run_id 无法构造幂等键（结算侧同样拒写），交给零用量审计兜底。
        return 0
    if _has_remote_worker_record(records, agent_id=agent_id, run_id=run_id):
        return 0
    rows = agno_adapter.extract_run_metrics_tokens(event)
    if not rows:
        return 0

    request_time = agno_adapter.event_request_time(event)
    for row in rows:
        records.append(
            {
                "request_id": uuid4().hex,
                "scope": REMOTE_WORKER_SCOPE,
                "agent_id": agent_id,
                "run_id": run_id,
                "request_time": request_time,
                **row,
            }
        )
    # 兜底命中要留痕：正常数字员工不会走这条路径，出现即说明上游缺 per-request 事件。
    log_info(
        f"remote_worker 无模型请求事件，改用终态 metrics 补记: agent_id={agent_id} "
        f"run_id={run_id} rows={len(rows)} total_tokens={sum(int(r.get('total_tokens') or 0) for r in rows)}"
    )
    return len(rows)


def _has_remote_worker_record(
    records: list[dict[str, Any]],
    *,
    agent_id: str,
    run_id: str,
) -> bool:
    """本 run 是否已有该 agent 在指定事件 run_id 上的 remote_worker 记录。"""
    for record in records:
        if record.get("scope") != REMOTE_WORKER_SCOPE:
            continue
        if record.get("agent_id") != agent_id:
            continue
        if record.get("run_id") != run_id:
            continue
        return True
    return False


def _mark_remote_run_error(
    errors: dict[str, bool],
    *,
    agent_id: str,
    is_error: bool,
) -> None:
    """按 agent 记录本次远程 run 的终态是否为错误。

    一轮远程流消费对应一个 agent 一次 run，该 agent 在本 run 内收集的
    所有 per-request 记录共享同一终态；账本已按 run 分组，标记不再需要 run 维度。
    """
    if not agent_id or not isinstance(errors, dict):
        return
    errors[agent_id] = is_error


def _ensure_remote_worker_audit_record(
    records: list[dict[str, Any]],
    *,
    agent_id: str,
    remote_run_id: str,
) -> None:
    """上游 token 统计缺失时，补一条全零 remote_worker 审计记录。

    场景（最后一级兜底）：本 run 既没有采集到任何 remote_worker 记录，又拿不到可用的
    终态 metrics——终态是 error/cancel/timeout，或 metrics 缺失/全零/形状异常使得
    per-model 兜底没有生效。此时采集入口一条记录都没有，结算步骤就读不到数据、不落任何
    remote_worker 行；这里补一条全零记录，使结算能以 ``allow_zero`` 语义写一条 token=0
    的审计行，便于巡检"上游没给用量"这件事实。

    追加策略：
      - 仅当本 run 中**没有**该 agent 的 remote_worker 记录时追加（真实记录已存在则不
        追加；续跑多次终态也只追加一次）；
      - 只看本 run 的记录——账本按 run 分组，别的 run 的同类记录不会顶掉本轮审计行；
      - 兜底记录 ``model_id`` 固定 ``"unknown"``（无对应真实模型可归属），``run_id`` 用
        ``remote_run_id`` 作为幂等键，与真实事件的 run_id 不同以免合并污染。
    """
    if not isinstance(records, list):
        return
    for record in records:
        if record.get("scope") != REMOTE_WORKER_SCOPE or record.get("agent_id") != agent_id:
            continue
        return
    records.append(
        {
            "request_id": uuid4().hex,
            "scope": REMOTE_WORKER_SCOPE,
            "agent_id": agent_id,
            "run_id": remote_run_id,
            "provider": "",
            "model_id": _FALLBACK_MODEL_ID,
            "request_time": None,
            "input_tokens": 0,
            "output_tokens": 0,
            "total_tokens": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "reasoning_tokens": 0,
        }
    )


class RemoteMetricsAccumulator:
    """一次远程流独享的终态 metrics 累加器。

    累加规则（保持原 ``_accumulate_remote_metrics`` + ``_build_metrics_payload``）：

      - 以 ``(event.run_id, provider, model_id)`` 去重，避免同一事件被重复计入；
      - 事件带 ``metrics.details`` 时按 ``(provider, id)`` 拆分累加，否则整体作为
        provider/model 均为空串的聚合项；
      - 无 ``run_id`` 时以对象身份兜底（同一事件对象只计一次）；
      - ``to_payload`` 顶层为各模型求和，``details`` 保留按模型明细，主模型取 token 数
        最大者（并列取后者）；无任何指标时返回全零载荷，便于上层写审计行。

    它只服务 ``DigitalWorkerTerminalState.metrics`` 展示/审计，**不得**转换为第二套
    落库记录；per-request 采集与它语义不同，不能混用。
    """

    def __init__(self) -> None:
        self._metrics_by_model: dict[tuple[str, str], TokenUsageMetrics] = {}
        self._seen: set[tuple[str, str, str]] = set()

    def observe_completed(self, event: Any) -> None:
        """从远程 *Completed 事件累加 token 开销（无 metrics 的事件直接忽略）。

        Args:
            event: 完成类事件，预期带 ``metrics`` 属性（agno ``RunMetrics``）。
        """
        raw_metrics = getattr(event, "metrics", None)
        if raw_metrics is None:
            return

        details = getattr(raw_metrics, "details", None) or {}
        event_run_id = str(getattr(event, "run_id", "") or id(event))

        if details:
            for _model_type, items in details.items():
                for item in items or []:
                    provider = str(getattr(item, "provider", "") or "")
                    model_id = str(getattr(item, "id", "") or "")
                    key = (event_run_id, provider, model_id)
                    if key in self._seen:
                        continue
                    self._seen.add(key)
                    bucket = self._metrics_by_model.get((provider, model_id))
                    add = TokenUsageMetrics.from_agno_metrics(item)
                    self._metrics_by_model[(provider, model_id)] = (
                        bucket or TokenUsageMetrics()
                    ).add(add)
            return

        key = (event_run_id, "", "")
        if key in self._seen:
            return
        self._seen.add(key)
        bucket = self._metrics_by_model.get(("", ""))
        add = TokenUsageMetrics.from_agno_metrics(raw_metrics)
        self._metrics_by_model[("", "")] = (bucket or TokenUsageMetrics()).add(add)

    def to_payload(self) -> dict[str, Any] | None:
        """序列化为 ``DigitalWorkerTerminalState.metrics`` 载荷（结构保持不变）。"""
        if not self._metrics_by_model:
            # 即使没有采集到任何指标也返回全零载荷：上层据此写一条审计记录。
            empty = TokenUsageMetrics()
            payload: dict[str, Any] = empty.to_dict()
            payload["provider"] = None
            payload["model_id"] = None
            payload["details"] = []
            return payload

        total = TokenUsageMetrics()
        details: list[dict[str, Any]] = []
        primary_provider = ""
        primary_model_id = ""
        primary_total = 0
        for (provider, model_id), metrics in self._metrics_by_model.items():
            total = total.add(metrics)
            details.append(
                {
                    "provider": provider,
                    "model_id": model_id,
                    **metrics.to_dict(),
                }
            )
            # 主模型（用于展示/审计的代表模型）取 token 数最大者，并列取后者。
            if metrics.total_tokens >= primary_total:
                primary_total = metrics.total_tokens
                primary_provider = provider
                primary_model_id = model_id

        payload = total.to_dict()
        payload["provider"] = primary_provider or None
        payload["model_id"] = primary_model_id or None
        payload["details"] = details
        return payload


__all__ = ["complete_remote_usage", "RemoteMetricsAccumulator"]
