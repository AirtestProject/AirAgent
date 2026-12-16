# coding=utf-8
"""数字员工"可执行性"的统一判定。

数字员工的执行链路（远程调用 / 沙箱预检 / JWT 鉴权）只支持注册中心里
``proto=AGNO`` 且状态为 ``ENABLED``、并对当前用户可见的员工。凡是"按 id 指定一个
数字员工去执行"的场景（follow-up 后置串跑、会话 post-run）都要做同一组判定，
差异只应在于**面向用户的文案**。故判定与原因码在本模块收敛为一份实现：

- ``NOT_FOUND``：注册中心 / 会话白名单里解析不到该员工（不存在、已下线，或条目
  是解析不出的脏数据）；
- ``NOT_ENABLED``：状态非 ``ENABLED``（``DISABLED`` / ``DEPRECATED``）；
- ``NOT_DIGITAL_WORKER``：``proto`` 非数字员工（LOCAL / A2A 等）；
- ``NOT_VISIBLE``：越出当前用户的 ``visible_scope``。

判定顺序即上表顺序（首个命中即返回），调用方据此产出提示文案。
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from registry.visibility import match_agent_visibility
from schema.agent_info import AgentInfo, AgentProto

# 数字员工可执行所需的注册表状态（AgentInfo.status 的枚举值之一）
_ENABLED_STATUS = "ENABLED"


class WorkerUnavailableReason(StrEnum):
    """数字员工不可执行的原因码。"""

    NOT_FOUND = "not_found"
    NOT_ENABLED = "not_enabled"
    NOT_DIGITAL_WORKER = "not_digital_worker"
    NOT_VISIBLE = "not_visible"


@dataclass(frozen=True)
class WorkerAvailability:
    """一次可执行性判定的结果。

    Attributes:
        reason: 不可执行的原因码；可执行时为 ``None``。
        detail: 面向用户的原因描述（不含"[提示]"前缀与员工标识），可执行的场景下为空串。
    """

    reason: WorkerUnavailableReason | None = None
    detail: str = ""

    @property
    def available(self) -> bool:
        """是否可执行（原因码为空即视为可执行）。"""
        return self.reason is None


def normalize_worker_agent(raw: Any) -> AgentInfo | None:
    """把注册表 / 会话态中的条目归一化为 ``AgentInfo``。

    会话态里存的是 ``AgentInfo.to_internal_state()`` 的字典形态，注册表回源则可能
    直接给 ``AgentInfo``。任何解析不出的取值一律返回 ``None``（按"解析不到该员工"
    处理，不抛穿到调用方）。

    Args:
        raw: 注册表 / 会话态条目，可为 ``AgentInfo``、dict 或 None。

    Returns:
        AgentInfo | None: 归一化结果；不可解析时返回 None。
    """
    if raw is None:
        return None
    if isinstance(raw, AgentInfo):
        return raw
    if isinstance(raw, dict):
        try:
            return AgentInfo.model_validate(raw)
        except Exception:  # noqa: BLE001 - 脏数据按不可解析处理，不抛穿
            return None
    return None


def check_worker_availability(
    worker: Any,
    *,
    project: str | None = None,
    user_identifier: str | None = None,
) -> WorkerAvailability:
    """判定数字员工对当前用户是否可执行（判定顺序见模块 docstring）。

    可见性与编排候选过滤复用 ``registry.visibility`` 的匹配规则；
    两个执行场景都不豁免可见性约束。

    Args:
        worker: 注册表 / 会话态条目（``AgentInfo`` 或 dict），``None`` 表示解析不到。
        project: 当前用户项目名（可见性判定用；None 时不做项目匹配）。
        user_identifier: 当前用户邮箱标识（可见性判定用）。

    Returns:
        WorkerAvailability: 判定结果（可执行或不可执行 + 原因码与原因描述）。
    """
    agent = normalize_worker_agent(worker)
    if agent is None:
        return WorkerAvailability(
            reason=WorkerUnavailableReason.NOT_FOUND,
            detail="未在注册中心找到该数字员工（不存在或已下线）",
        )
    if agent.status != _ENABLED_STATUS:
        return WorkerAvailability(
            reason=WorkerUnavailableReason.NOT_ENABLED,
            detail=f"当前状态为 {agent.status}，未上线",
        )
    # 数字员工执行链路仅支持 proto=AGNO 的远程员工。
    if agent.proto != AgentProto.AGNO:
        return WorkerAvailability(
            reason=WorkerUnavailableReason.NOT_DIGITAL_WORKER,
            detail="不是数字员工类型",
        )
    if match_agent_visibility(agent, project, user_identifier) is None:
        return WorkerAvailability(
            reason=WorkerUnavailableReason.NOT_VISIBLE,
            detail="不在当前用户的可见范围内",
        )
    return WorkerAvailability()
