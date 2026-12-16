# coding=utf-8
"""任务活动状态上报端点资源。"""

from __future__ import annotations

from typing import Literal

from webapi.transport import WebPlatformTransport
from schema.task import TaskStatusDetail


class ActivityResource:
    """任务活动端点（``/agent/chat-session/activity``）。"""

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def save_task_activity(
        self,
        session_id: str,
        status: Literal["running", "review", "completed", "cancelled", "error"],
        task_activity: TaskStatusDetail,
        reason: str = "",
        *,
        timestamp: int | None = None,
    ) -> None:
        """保存任务的运行状态信息。

        Args:
            session_id: 工作流级别的 session 标识符。
            status: 任务整体状态。
            task_activity: 任务活动快照。
            reason: 上报状态的原因
            timestamp: 进程内严格递增的纳秒时间戳，由调用方在事件发生瞬间生成。
                后端按 (session_id, timestamp) 去重，丢弃 timestamp 小于已有
                值的请求，从而抵消 fire-and-forget 模式下 HTTP 到达顺序与事件
                发生顺序不一致带来的状态覆盖问题。为兼容尚未升级的调用方，
                参数可选；为空时不携带该字段，后端按旧逻辑处理。
        """
        save_activity_url = "/agent/chat-session/activity"
        # 后端接口使用failed字符串标记失败状态，需要将error修改为failed
        if status == "error":
            status = "failed"
        data: dict = {
            "session_id": session_id,
            "status": status,
            "last_activity": task_activity.model_dump(),
        }
        if reason:
            data["reason"] = reason
        if timestamp is not None:
            data["timestamp"] = timestamp

        # retry=False：该端点的调用方（``workflow.task_activity.sync_task_activity``）自带
        # 3 次 / 10s 的重试循环，传输层再重试会叠加成最多 4×4=16 次请求、最坏数分钟；
        # 后端按 (session_id, timestamp) 去重保序，重试交给外层一层即可。
        async with self._transport.request(
            save_activity_url, "POST", jsondata=data, retry=False
        ) as response:
            response.raise_for_status()
