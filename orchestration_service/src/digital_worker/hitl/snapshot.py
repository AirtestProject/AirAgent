# coding=utf-8
"""数字员工 HITL pending 快照的数据结构与序列化工具。

快照供跨进程协作使用：HITL 等待期间由持有执行协程的 pod 写入 Redis，任意 pod 收到
``/api/hitl/resume`` 后据 pending 中的 ``signal_state`` 投递 signal；跨 pod 取消清理
也依赖快照里的 endpoint / kind / remote_id 定位远端运行体。

设计要点：
- **鉴权按需现取**：snapshot 只保留 ``agent_id``，需要时通过本 pod 的
  ``InMemoryAgentStore`` 拿到 ``AgentInfo``（含 ``need_auth``），据此签发 JWT。
  前提是 ``AgentSyncScheduler`` 已在每个 pod 同步过同一份注册表。
- **只存控制事实**：字段集合覆盖 signal 快路径、取消通知与 reaper 超时判定实际
  读取的数据，不保存暂停事件、累计内容或会话状态；跨进程续跑已删除，残留轮次
  统一由 reaper 收尾。
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from time import time
from typing import Literal

from digital_worker.hitl.signal_protocol import SIGNAL_STATE_WAITING


@dataclass
class HitlSnapshot:
    """HITL 暂停态的可持久化快照。

    字段分组：
    - 标识与归属：``hitl_id`` / ``workflow_run_id`` / ``session_id`` / ``user_id``
    - 远程定位：``agent_id`` / ``kind`` / ``endpoint`` / ``remote_id`` / ``remote_run_id``
    - 步骤与续跑参数：``step_id`` / ``continue_session_id``
    - 元数据：``created_at`` / ``max_wait_seconds``
    - signal 快路径：``signal_state`` / ``signal_id`` / ``deadline_at`` /
      ``claim_lease_until`` / ``claim_settled`` / ``signal_end_reason``
    """

    hitl_id: str
    workflow_run_id: str
    session_id: str
    user_id: str | None
    # ---- 远程定位（不存 token，靠 agent_id 在本 pod agent_store 拿） ----
    agent_id: str
    kind: Literal["agent", "team", "workflow"]
    endpoint: str
    remote_id: str
    remote_run_id: str
    # ---- 步骤与续跑参数 ----
    step_id: str
    # ``remote_run_id`` 是远端 Workflow run_id，用于 /continue 和 /cancel；
    # ``continue_session_id`` 用于取消时透传会话归属。普通 Agent/Team HITL 为空。
    continue_session_id: str | None = None
    # ---- 元数据 ----
    created_at: float = field(default_factory=time)
    max_wait_seconds: int | None = None
    # ---- Redis signal 快路径协议字段（digital-worker-hitl-fast-path） ----
    # signal_state：waiting / resume_queued / cancel_queued / timeout_queued / consumed。
    # 持久化时由消费者协程在写入 pending 时置为 ``waiting``；resume/cancel/timeout
    # 通过 Lua 原子转换；claim 成功后置为 ``consumed``。
    signal_state: str = SIGNAL_STATE_WAITING
    # signal_id：当前有效 signal 的 UUID，用于识别被 cancel/reaper 覆盖的陈旧
    # signal。pending 创建时为空串；每次 enqueue 生成新 UUID 并写回 pending。
    signal_id: str = ""
    # deadline_at：HITL 绝对超时时间戳（秒，单调或墙钟由调用方决定）。owner 轮询
    # 循环用它刷新 pending TTL 与 heartbeat；reaper 据此判定是否投递 timeout
    # signal。``0``/缺失表示未设置（退化为 max_wait_seconds 语义）。
    deadline_at: float = 0.0
    claim_lease_until: float = 0.0
    claim_settled: bool = False
    signal_end_reason: str | None = None

    def to_redis_mapping(self) -> dict[str, str]:
        """把 snapshot 序列化为可 HSET 的 ``dict[str, str]``。

        快照只含标量字段；None 转为空字符串占位，反序列化时再按字段类型还原。
        """
        return {
            key: "" if value is None else str(value)
            for key, value in asdict(self).items()
        }

    @classmethod
    def from_redis_mapping(cls, mapping: dict[bytes | str, bytes | str]) -> "HitlSnapshot":
        """从 Redis HGETALL 结果还原 snapshot。

        旧版本快照可能带有已经不再使用的字段，读取时直接忽略，保证滚动升级期间
        新旧 pod 可共读同一份 pending。

        Args:
            mapping: HGETALL 返回的 ``dict``，key/value 可能是 ``bytes`` 或 ``str``，
                取决于 redis-py 客户端 ``decode_responses`` 设置。

        Returns:
            HitlSnapshot 实例。

        Raises:
            KeyError: 关键字段缺失时抛出。
        """
        normalized: dict[str, str] = {}
        for k, v in mapping.items():
            key = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
            value = v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)
            normalized[key] = value

        if not normalized:
            raise ValueError("hitl snapshot 反序列化失败：Redis hash 为空")

        def _opt(field_name: str) -> str | None:
            raw = normalized.get(field_name, "")
            return raw if raw else None

        try:
            created_at = float(normalized.get("created_at") or "0")
        except ValueError:
            created_at = 0.0

        try:
            max_wait_seconds = int(normalized["max_wait_seconds"])
        except (KeyError, TypeError, ValueError):
            max_wait_seconds = None

        try:
            deadline_at = float(normalized.get("deadline_at") or "0")
        except (TypeError, ValueError):
            deadline_at = 0.0

        # signal_state 缺失时回退为 waiting，兼容旧 snapshot 与非快路径场景
        signal_state = normalized.get("signal_state") or SIGNAL_STATE_WAITING
        signal_id = normalized.get("signal_id") or ""
        try:
            claim_lease_until = float(normalized.get("claim_lease_until") or "0")
        except (TypeError, ValueError):
            claim_lease_until = 0.0

        return cls(
            hitl_id=normalized["hitl_id"],
            workflow_run_id=normalized["workflow_run_id"],
            session_id=normalized.get("session_id", "") or "",
            user_id=_opt("user_id"),
            agent_id=normalized.get("agent_id", ""),
            kind=normalized.get("kind") or "agent",  # type: ignore[arg-type]
            endpoint=normalized.get("endpoint", ""),
            remote_id=normalized.get("remote_id", ""),
            remote_run_id=normalized.get("remote_run_id", ""),
            step_id=normalized.get("step_id", ""),
            continue_session_id=_opt("continue_session_id"),
            created_at=created_at,
            max_wait_seconds=max_wait_seconds,
            signal_state=signal_state,
            signal_id=signal_id,
            deadline_at=deadline_at,
            claim_lease_until=claim_lease_until,
            claim_settled=normalized.get("claim_settled") in {"1", "True", "true"},
            signal_end_reason=_opt("signal_end_reason"),
        )
