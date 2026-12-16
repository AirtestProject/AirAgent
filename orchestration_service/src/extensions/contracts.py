"""扩展共享的执行身份和结果事实；扩展与宿主同进程，契约对象只做浅层只读。"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Literal


@dataclass(frozen=True, slots=True)
class RunIdentity:
    """宿主确认的归属；未知字段保持 None，扩展不得从历史状态补猜可信身份。

    scope 区分 workflow、model、worker；entry 区分 direct、orchestration。
    所有标识均由宿主提供，不承载鉴权凭据。
    """

    workflow_run_id: str | None = None
    session_id: str | None = None
    user_id: str | None = None
    agent_id: str | None = None
    step_id: str | None = None
    parent_run_id: str | None = None
    remote_run_id: str | None = None
    scope: Literal["workflow", "model", "worker"] = "workflow"
    entry: Literal["direct", "orchestration"] | None = None


@dataclass(frozen=True, slots=True)
class CallIdentity:
    """单次真实发送身份；逻辑调用标识跨重试不变，attempt_id 每次真实重发更换。"""

    run: RunIdentity
    logical_call_id: str
    attempt_id: str
    continuation: bool = False
    reason: str = "initial"


@dataclass(frozen=True, slots=True)
class OriginalOutputIdentity:
    """宿主改写前的远端身份，未知字段不从本地状态补猜。"""

    run_id: str | None = None
    agent_id: str | None = None

    @classmethod
    def from_event(cls, event):
        """只接受远端明确提供的非空字符串。"""
        values = [getattr(event, name, None) for name in ("run_id", "agent_id")]
        return cls(*(value if isinstance(value, str) and value else None for value in values))


@dataclass(frozen=True, slots=True)
class Failure:
    """宿主归一后的错误事实；不传异常对象、堆栈或隐式活动状态。"""

    kind: str
    message: str | None = None
    retryable: bool = False
    details: Mapping[str, Any] = field(
        default_factory=dict
    )


class TerminalStatus(StrEnum):
    """真实运行终态；暂停、流结束和本地连接取消均不属于该闭集。"""

    COMPLETED = "completed"
    ERROR = "error"
    CANCELLED = "cancelled"


@dataclass(frozen=True, slots=True)
class RunResult:
    """权威运行结果；has_output 区分缺失输出、显式 None 与空字符串。"""

    identity: RunIdentity
    status: TerminalStatus
    output: Any = field(default=None)
    has_output: bool = False
    error: Failure | None = None
    metrics: Mapping[str, Any] = field(
        default_factory=dict
    )
    metadata: Mapping[str, Any] = field(
        default_factory=dict
    )


@dataclass(frozen=True, slots=True)
class RequestOutcome:
    """一次发送准备或请求的结论；send_started 区分发送前中止，缓存不携带调用身份。"""

    call: CallIdentity | None = None
    source: str = "remote"
    send_started: bool = False
    response_seen: bool = False
    output: Any = field(default=None)
    has_output: bool = False
    error: Failure | None = None
    metrics: Mapping[str, Any] = field(
        default_factory=dict
    )
