# coding=utf-8
"""run 维度的用量账本：进程内权威状态 + 会话态快照。

设计约束：

  - 每条记录按所属 workflow run 分组存放在账本里，结算只读取**本 run** 的记录。
    上一轮已结算的记录即使随 agno 会话行合并回活字典，也只会落在一个不同的 run 分组下，
    结构上不可能进入本轮结算——不再依赖"每条记录盖 run 戳 + 已结算标记 + 按戳过滤"
    这套补偿逻辑；
  - 活采集器持有进程内账本，注册表通过弱引用保证同 run 复用且不滞留无主条目；
    无活句柄或换进程时，``begin_run`` 按 run 从会话态快照恢复账本；
  - ``begin_run`` 是创建/恢复 run 上下文的唯一入口：``run_id`` 必填，缺失直接抛错。
    外部调用方不再需要自己判断"新 run 还是续跑"、也不需要拼装
    ``session_state`` / ``run_id`` / ``session_id`` / ``real_user_id`` 四件套。

键结构（``session_state[USAGE_SESSION_KEY]``）::

    {
      "<run_id>": {
        "records": [{request_id, scope, agent_id, run_id, ...六维 token...}],
        "errors": {"<agent_id>": true},
      },
      ...
    }

旧版三个扁平键（``_token_requests`` / ``_token_request_errors`` /
``_token_settled_runs``）只保留**读取迁移**：升级前暂停、升级后续跑的会话在
``begin_run`` 时被并进账本，迁移完成后可整体删除。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any
from weakref import WeakValueDictionary

from agno.utils.log import log_exception, log_info

from billing.models import SettlementResult, TokenUsageScope
from billing.settlement import finalize_run_usage
from billing.usage.collector import collect_request_tokens
from billing.usage.remote import complete_remote_usage

# run 维度快照键：{run_id: {"records": [...], "errors": {...}}}
USAGE_SESSION_KEY = "_token_usage"

# 旧版扁平暂存键（仅迁移读取）。
LEGACY_REQUESTS_KEY = "_token_requests"
LEGACY_ERRORS_KEY = "_token_request_errors"
LEGACY_SETTLED_KEY = "_token_settled_runs"

# 仅限制已结算标记的数量；不能按容量淘汰活账本或未结算快照。
_SETTLED_KEEP = 64


def _new_snapshot() -> dict[str, Any]:
    """新建一份可 JSON 序列化的 run 快照容器。"""
    return {"records": [], "errors": {}}


@dataclass
class _RunEntry:
    """一次 workflow run 的计费上下文（账本条目）。"""

    run_id: str
    session_state: dict[str, Any] | None = None
    snapshot: dict[str, Any] = field(default_factory=_new_snapshot)
    session_id: str | None = None
    real_user_id: str | None = None

    @property
    def records(self) -> list[dict[str, Any]]:
        """本 run 的 per-request 记录（与快照里的列表是同一个对象）。"""
        return self.snapshot["records"]

    @property
    def errors(self) -> dict[str, bool]:
        """本 run 的 remote_worker 终态错误标记（按 agent_id）。"""
        return self.snapshot["errors"]


# 活句柄持有账本；无句柄时由快照负责恢复，不让注册表长期占用暂停会话。
_registry: WeakValueDictionary[str, _RunEntry] = WeakValueDictionary()
# 本进程已结算的 run：重复进入同一个 run 时不恢复旧快照，避免重复计费。
_settled_runs: dict[str, None] = {}


def _adopt_records(entry: _RunEntry, source: list[dict[str, Any]]) -> int:
    """把快照里尚不存在的记录并进账本，返回新增条数。

    旧记录按内容摘要及同内容出现序号生成稳定标识：多份快照可以去重，同轮内
    用量相同的多次请求也不会被合并。共享列表直接跳过，防止遍历时向自身追加。
    """
    if source is entry.records:
        return 0
    seen = {
        record.get("request_id")
        for record in entry.records
        if record.get("request_id")
    }
    occurrences: dict[str, int] = {}
    added = 0
    for record in source:
        if not isinstance(record, dict):
            continue
        request_id = record.get("request_id")
        if not request_id or str(request_id).startswith("legacy:"):
            identity = json.dumps(
                {
                    key: value
                    for key, value in record.items()
                    if key not in {"request_id", "workflow_run_id", "cost"}
                },
                sort_keys=True,
                ensure_ascii=False,
                default=str,
            )
            digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()
            sequence = occurrences.get(digest, 0)
            occurrences[digest] = sequence + 1
            request_id = request_id or f"legacy:{entry.run_id}:{digest}:{sequence}"
        if request_id in seen:
            continue
        seen.add(request_id)
        adopted = dict(record)
        adopted.pop("workflow_run_id", None)
        adopted["request_id"] = request_id
        entry.records.append(adopted)
        added += 1
    return added


def _adopt_snapshot(entry: _RunEntry, session_state: dict[str, Any]) -> None:
    """从会话态快照恢复/补齐本 run 的账本。

    每次 ``begin_run`` 都会调用：同一 run 的会话态可能以不同副本出现（workflow 活字典 /
    子 Agent 会话行 / 暂停回读），后到的副本里若有更早未见过的记录，这里按 ``request_id``
    补进账本；重复记录不会重复计。
    """
    container = session_state.get(USAGE_SESSION_KEY)
    if not isinstance(container, dict):
        return
    stored = container.get(entry.run_id)
    if not isinstance(stored, dict) or stored is entry.snapshot:
        # 已经是本条目挂出去的同一份快照：无需（也不能）自我合并。
        return
    records = stored.get("records")
    if isinstance(records, list):
        _adopt_records(entry, records)
    errors = stored.get("errors")
    if isinstance(errors, dict):
        for agent_id, flag in errors.items():
            entry.errors[str(agent_id)] = bool(flag)


def _adopt_legacy(entry: _RunEntry, session_state: dict[str, Any]) -> None:
    """按原 run 归属迁移旧暂存，保留其它暂停 run 并跳过明确已结算的记录。"""
    requests = session_state.pop(LEGACY_REQUESTS_KEY, None)
    errors = session_state.pop(LEGACY_ERRORS_KEY, None)
    settled = set(_settled_runs)
    legacy_settled = session_state.pop(LEGACY_SETTLED_KEY, None)
    if isinstance(legacy_settled, (list, tuple, set)):
        settled.update(str(run_id) for run_id in legacy_settled if run_id)
    grouped: dict[str, list[dict[str, Any]]] = {}
    if isinstance(requests, list):
        for record in requests:
            if not isinstance(record, dict):
                continue
            run_id = str(record.get("workflow_run_id") or entry.run_id)
            if run_id in settled:
                continue
            grouped.setdefault(run_id, []).append(record)
    for run_id, records in grouped.items():
        target = entry if run_id == entry.run_id else _registry.get(run_id)
        if target is None:
            target = _RunEntry(run_id=run_id)
            _registry[run_id] = target
        _adopt_snapshot(target, session_state)
        added = _adopt_records(target, records)
        if isinstance(errors, dict):
            agent_ids = {record.get("agent_id") for record in records}
            for agent_id, flag in errors.items():
                if agent_id in agent_ids:
                    target.errors.setdefault(str(agent_id), bool(flag))
        target.session_state = session_state
        _attach_snapshot(target)
        log_info(
            f"迁移旧版 token 暂存到 run 维度账本: run_id={run_id} adopted={added}"
        )
    if isinstance(errors, dict) and entry.run_id not in settled:
        for agent_id, flag in errors.items():
            entry.errors.setdefault(str(agent_id), bool(flag))


def _attach_snapshot(entry: _RunEntry) -> None:
    """把账本条目挂进会话态快照（同一对象，采集写入即持久化可见）。"""
    state = entry.session_state
    if not isinstance(state, dict):
        return
    container = state.get(USAGE_SESSION_KEY)
    if not isinstance(container, dict):
        container = {}
        state[USAGE_SESSION_KEY] = container
    container[entry.run_id] = entry.snapshot


def _prune_snapshot(session_state: dict[str, Any], *, keep_run_id: str) -> None:
    """仅删除明确已结算的残留快照，未知状态的暂停 run 不按容量淘汰。"""
    container = session_state.get(USAGE_SESSION_KEY)
    if not isinstance(container, dict):
        return
    for run_id in list(container):
        if run_id != keep_run_id and run_id in _settled_runs:
            container.pop(run_id, None)


def _release(entry: _RunEntry) -> None:
    """结算完成/清理后释放账本与快照，并登记"已结算 run"。"""
    _registry.pop(entry.run_id, None)
    state = entry.session_state
    if isinstance(state, dict):
        container = state.get(USAGE_SESSION_KEY)
        if isinstance(container, dict) and container.get(entry.run_id) is entry.snapshot:
            container.pop(entry.run_id, None)
            if not container:
                state.pop(USAGE_SESSION_KEY, None)
    _settled_runs[entry.run_id] = None
    while len(_settled_runs) > _SETTLED_KEEP:
        _settled_runs.pop(next(iter(_settled_runs)))


class RunUsage:
    """一次 workflow run 的计费上下文。

    只由 :func:`billing.service.begin_run` 创建。采集、远程终态收尾与结算都挂在
    这个对象上，调用方不再逐次拼装 run 维度的四个参数。
    """

    def __init__(self, entry: _RunEntry) -> None:
        self._entry = entry

    @property
    def run_id(self) -> str:
        """本上下文的 workflow run id。"""
        return self._entry.run_id

    def collect(
        self,
        event: Any,
        *,
        scope: TokenUsageScope,
        agent_id: str | None = None,
    ) -> None:
        """采集一次模型请求的用量到本 run（不算费、无 I/O）。

        采集发生在事件流迭代的热路径上：任何异常都必须就地吞掉，否则会从
        ``iter_runnable_events`` 一路冒泡，把一次正常的数字员工调用判成失败
        （线上曾因上游下发 ``'[redacted]'`` 的 token 字段导致整轮 run 失败）。
        记账失败只影响本条用量记录，由 ``finalize``/零用量审计行兜底。

        Args:
            event: 事件流中的事件对象；非模型请求完成事件时静默跳过。
            scope: 来源标识，取 ``billing.models`` 的四个 scope 常量。
            agent_id: 来源 Agent / 数字员工业务 ID。
        """
        try:
            collect_request_tokens(
                event,
                self._entry.records,
                scope=scope,
                agent_id=agent_id,
            )
        except Exception:  # noqa: BLE001 - 记账失败不影响业务事件流
            log_exception(
                "token 用量采集失败 run_id=%s scope=%s agent_id=%s",
                self._entry.run_id,
                scope,
                agent_id,
            )

    def complete_remote(
        self,
        *,
        agent_id: str,
        remote_run_id: str | None,
        is_error: bool,
        terminal_event: Any = None,
        model_events_seen: bool = False,
    ) -> None:
        """远程数字员工终态收尾：错误标记 + 用量补记（无 I/O）。

        与 :meth:`collect` 同理，收尾失败不得改写业务流程的终态判定。

        Args:
            agent_id: 数字员工业务 ID。
            remote_run_id: 远程 run 的真实 id；为空时只写错误标记、不补记录。
            is_error: 终态是否为运行错误（error/timeout 为 True；completed/cancelled 为 False）。
            terminal_event: 终态完成事件；本次远程流没出现过模型请求事件时，用它携带的
                汇总 ``metrics`` 作为本次会话的用量来源（error/cancel/timeout 传 None）。
            model_events_seen: 本次远程流是否出现过 ``ModelRequestStarted`` /
                ``ModelRequestCompleted``。为 True 时禁止用终态 metrics 兜底，避免同一批
                token 被 per-request 采集与汇总两条来源重复记账。
        """
        try:
            complete_remote_usage(
                self._entry.records,
                self._entry.errors,
                agent_id=agent_id,
                remote_run_id=remote_run_id,
                is_error=is_error,
                terminal_event=terminal_event,
                model_events_seen=model_events_seen,
            )
        except Exception:  # noqa: BLE001 - 记账失败不影响业务事件流
            log_exception(
                "token 远程用量收尾失败 run_id=%s agent_id=%s",
                self._entry.run_id,
                agent_id,
            )

    async def finalize(self) -> SettlementResult:
        """结算本 run：算费、一次批量落库、汇总，并释放账本与快照。

        必须 await。返回 ``SettlementResult``：``summary`` 是按已计算口径的汇总，
        ``persisted_rows`` 表明实际入库行数。无论成功失败都会释放本轮状态（记账失败
        不影响业务主流程）。

        Returns:
            SettlementResult: 本轮汇总与写入结果；本轮无记录时 ``summary`` 为 None。
        """
        entry = self._entry
        try:
            return await finalize_run_usage(
                run_id=entry.run_id,
                session_id=entry.session_id,
                real_user_id=entry.real_user_id,
                records=entry.records,
                errors=entry.errors,
            )
        except Exception:  # noqa: BLE001 - 记账失败不影响业务
            log_exception("token 用量结算失败 run_id=%s", entry.run_id)
            return SettlementResult()
        finally:
            _release(entry)


def begin_run(
    session_state: dict[str, Any],
    *,
    run_id: str,
    session_id: str | None = None,
    real_user_id: str | None = None,
) -> RunUsage:
    """取得一次 workflow run 的计费上下文（不存在则创建，存在则复用/恢复）。

    同一 run 的重复调用（编排步骤、事件泵、结算步骤）返回同一个账本条目，
    并补齐本次传入的会话/发起人信息；同一 run 的续跑（网关重启后从快照恢复）
    会把暂停前未结算的记录并回来。

    Args:
        session_state: 该 run 的 workflow session_state（必须为 dict）。
        run_id: 顶层 workflow run id，**必填**；为空直接抛 ``ValueError``，不再允许
            "空 run 标记按本轮处理"的隐式归属。
        session_id: workflow 会话 ID；已知时传入，取消/异常兜底路径也能保住归属维度。
        real_user_id: 会话发起人 ``{project}_{email}``；已知时传入，用于拆分计费维度。

    Returns:
        RunUsage: 该 run 的计费上下文。

    Raises:
        ValueError: ``session_state`` 不是 dict 或 ``run_id`` 为空。
    """
    if not isinstance(session_state, dict):
        raise ValueError("begin_run 需要 workflow run 的 session_state dict")
    normalized = str(run_id or "").strip()
    if not normalized:
        raise ValueError("begin_run 需要非空的 workflow run id")

    settled = normalized in _settled_runs
    entry = None if settled else _registry.get(normalized)
    if entry is None:
        entry = _RunEntry(run_id=normalized)
        _registry[normalized] = entry
    if not settled:
        # 每次调用 ``begin_run`` 都按 ``request_id`` 合并快照：同一 run 的会话态可能以不同副本出现
        # （workflow 活字典 / 子 Agent 会话行），后到的副本里若有更早未见过的记录，
        # 这里能补进账本；重复记录不会重复计。
        _adopt_snapshot(entry, session_state)
    _adopt_legacy(entry, session_state)

    if session_id:
        entry.session_id = str(session_id)
    if real_user_id:
        entry.real_user_id = str(real_user_id)
    entry.session_state = session_state
    _attach_snapshot(entry)
    _prune_snapshot(session_state, keep_run_id=normalized)
    return RunUsage(entry)


def clear_usage(session_state: dict[str, Any] | None) -> None:
    """副本级清理：丢掉本次会话态里的计费暂存（fork / checkpoint overlay / post-run）。

    只清 billing 自己的键，不碰 ``_workflow_run_id`` 等跨模块共享键。用于"这份会话态
    是副本、不能把用量带进新会话/新 run"的限定场景；正常结束的 run 由 ``finalize``
    自行释放。

    注意：对**同一个活字典**调用会连同该 run 的账本一起丢弃（登记进进程内登记表的
    条目会被摘除）。现有调用点传入的都是副本（fork 出的会话态、checkpoint overlay、
    DB 回读的 post-run 副本），不要用它代替 ``finalize``。

    Args:
        session_state: 待清理的 session_state；为 None 或非 dict 时无操作。
    """
    if not isinstance(session_state, dict):
        return
    container = session_state.pop(USAGE_SESSION_KEY, None)
    if isinstance(container, dict):
        for run_id, snapshot in container.items():
            entry = _registry.get(run_id)
            if entry is not None and entry.snapshot is snapshot:
                _registry.pop(run_id, None)
    for legacy_key in (LEGACY_REQUESTS_KEY, LEGACY_ERRORS_KEY, LEGACY_SETTLED_KEY):
        session_state.pop(legacy_key, None)


def reset_usage_registry() -> None:
    """清空进程内账本与已结算标记（仅供测试隔离使用）。"""
    _registry.clear()
    _settled_runs.clear()


__all__ = [
    "RunUsage",
    "USAGE_SESSION_KEY",
    "begin_run",
    "clear_usage",
    "reset_usage_registry",
]
