from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, TypeAlias, Union

from agno.run.base import BaseRunOutputEvent

from schema.task_events import (
    RemoteAgentHITLHeartbeatEvent,
    RemoteAgentHITLRequestEvent,
    RemoteAgentHITLResumedEvent,
)


class RemoteAuthTokenError(ValueError):
    """本地无法为数字员工签发请求所需的令牌，请求尚未发送。"""


# ``DigitalWorker.arun`` 产出的事件：框架 run 事件与 HITL 请求、心跳、恢复事件。
# HITL 事件派生自 agno ``CustomEvent``（最终也是 ``BaseRunOutputEvent``），这里显式列出
# 是为了表达该契约的业务含义；不新增包装事件，也不引入第二套事件模型。
DigitalWorkerEvent: TypeAlias = Union[
    BaseRunOutputEvent,
    RemoteAgentHITLRequestEvent,
    RemoteAgentHITLResumedEvent,
    RemoteAgentHITLHeartbeatEvent,
]


@dataclass
class DigitalWorkerPauseSignal:
    """远程数字员工触发 RunPaused 后的内部信号。

    ``remote_run_id`` 表示当前远程 runnable 自身的 run_id，用于
    ``RemoteAgent`` / ``RemoteTeam`` / ``RemoteWorkflow`` 的 continue 和 cancel
    接口。对于 ``RemoteWorkflow``，它始终应是 workflow run_id，而不是内部
    executor 的 run_id。

    ``executor_run_id`` 仅用于 ``RemoteWorkflow`` 的 executor 级 HITL：远程
    workflow 续跑时接口仍使用 ``remote_run_id``，但 ``StepRequirement`` 需要
    用 ``executor_run_id`` 定位真正暂停的内部 Agent/Team run。

    新增字段（HITL 跨进程恢复方案使用，可选）：
    - ``endpoint`` / ``kind`` / ``remote_id``：从 ``runnable`` 中提取的远程定位信息，
      在持久化 ``HitlSnapshot`` 时复用，避免续跑方再次解析 endpoint。
    这些字段在原有调用方眼里完全可选；为 None 时旧路径不受任何影响。
    """

    remote_run_id: str
    pause_event: Any
    accumulated_content: str
    runnable: Any
    executor_run_id: str | None = None
    # ---- HITL 跨进程恢复用 ----
    endpoint: str | None = None
    kind: Literal["agent", "team", "workflow"] | None = None
    remote_id: str | None = None
    resume_state: dict[str, Any] | None = None


@dataclass
class DigitalWorkerTerminalState:
    """远程数字员工一次运行链路的终态。"""

    status: Literal["completed", "error", "cancelled", "timeout"]
    last_event: Any | None = None
    last_event_name: str = ""
    accumulated_content: str = ""
    remote_run_id: str = ""
    latency_ms: int | None = None
    error_message: str | None = None
    # 续跑路径标记：远端可能不经 RunContent 增量、直接把最终内容放在完成事件里
    # （``overwrite_accumulated_on_complete`` 场景）。该内容不会被 agno 捕获进
    # tool result，需由调用方决定是否把终态 result_summary 附加给主 Agent。
    content_may_exceed_streamed: bool = False
    # token 开销聚合（按 (provider, model_id) 在 runtime 层累加得到）。
    # 用 dict 而非 RunMetrics 对象，避免与 agno 内部对象耦合，便于跨进程序列化。
    # 结构：{"input_tokens": int, "output_tokens": int, ..., "provider": str|None,
    #        "model_id": str|None, "details": [{"provider": ..., "model_id": ...,
    #        "input_tokens": ..., ...}, ...]}
    metrics: dict[str, Any] | None = None
    # 本次链路错误的归属类型（``recovery.ErrorKind`` 的值，如 "worker_error" /
    # "connect_error"），供直连与编排路径统一检索人类可读文案（describe_error）。
    # 正常 completed 终态为 None；error / cancelled / timeout 由 iter_streaming_events
    # 经 classify_terminal_state / classify_exception 写入。纯新增可选字段，默认 None，
    # 跨进程序列化与既有快照（HitlSnapshot 等）不依赖、不受影响。
    error_kind: str | None = None

