# coding=utf-8
"""自动化定时任务端点资源。"""

from __future__ import annotations

from webapi.models.automated_tasks import (
    AutomatedTaskCreateRequest,
    AutomatedTaskCreateResponse,
)
from webapi.response_parsing import parse_response_model
from webapi.transport import WebPlatformTransport


class AutomatedTasksResource:
    """自动化定时任务端点（``/agent/automated-tasks-api``）。"""

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def create_automated_task(
        self, task: AutomatedTaskCreateRequest
    ) -> AutomatedTaskCreateResponse:
        """创建自动化定时任务（source 自动标记为 agent）。

        请求体传 dict（``model_dump(mode="json", exclude_none=True)``）而非
        ``model_dump_json()``：后者返回 JSON 字符串，httpx 的 ``json=`` 会再次
        序列化，后端收到的是字符串字面量而非对象（与 ``upload_l3_report`` 同源
        的经验）。``exclude_none=True`` 省略未设置的可选字段（如 interval_*、
        start_date 等），避免向后端提交空值覆盖默认语义。

        Args:
            task: 定时任务创建请求体。

        Returns:
            AutomatedTaskCreateResponse: 后端返回的已创建任务信息（含 id、
                frequency_display 等）。
        """
        create_task_url = "/agent/automated-tasks-api"
        # retry=False：非幂等端点——读超时后重放会重复创建定时任务
        async with self._transport.request(
            create_task_url,
            "POST",
            jsondata=task.model_dump(mode="json", exclude_none=True),
            retry=False,
        ) as response:
            response.raise_for_status()
            return parse_response_model(
                response, AutomatedTaskCreateResponse, endpoint=create_task_url
            )
