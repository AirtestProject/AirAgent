# coding=utf-8
"""异步任务端点资源（``/agent/async-jobs/*``）。"""

from __future__ import annotations

from webapi.models.async_jobs import AsyncJobResultResponse
from webapi.response_parsing import parse_response_model
from webapi.transport import WebPlatformTransport


class AsyncJobsResource:
    """异步任务端点（``/agent/async-jobs/*``）。

    本资源提供两类能力：**只读查询**（按 ``job_id`` 读状态与结果）与**处理回报**
    （把"该任务的通知邮件已被处理"告知平台）。任务的注册、取消、继续由数字员工侧经
    QA 平台完成，不在本仓的调用范围内。
    """

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def get_async_job_result(
        self, job_id: str, group_name: str
    ) -> AsyncJobResultResponse:
        """查询指定异步任务的状态与执行结果。

        ``group_name`` 是平台的必填查询参数（任务所属项目组），由调用方负责提供：
        本方法 MUST 不推断、不用默认值兜底——缺失时上游应在前置校验阶段拦截，
        而不是在这里静默省略参数发请求（那只会得到一个语义不明的 4xx）。

        走默认重试策略（``retry=None``）：GET 是幂等只读查询，超时重放无副作用。

        Args:
            job_id: 任务标识。
            group_name: 任务所属项目组名称（调用方从会话状态解析后传入）。

        Returns:
            AsyncJobResultResponse: 任务的当前状态与执行结果。

        Raises:
            httpx.HTTPStatusError: 平台返回非 2xx（由 ``raise_for_status`` 抛出，
                交由调用方按端点语义处理）。
        """
        url = f"/agent/async-jobs/{job_id}/result"
        async with self._transport.request(
            url, "GET", params={"group_name": group_name}, expected_statuses={404}
        ) as response:
            response.raise_for_status()
            return parse_response_model(response, AsyncJobResultResponse, endpoint=url)

    async def confirm_async_job(self, job_id: str, group_name: str) -> None:
        """回报"该异步任务的通知已被处理"。

        ``group_name`` 与查询端点同一口径（任务所属项目组），由调用方从会话状态解析后
        传入：本方法 MUST 不推断、不用默认值兜底。是 ``POST`` 请求体字段，不走查询参数。

        ``retry`` 取默认（``None`` → POST 不重试）：平台未承诺该端点幂等，而调用方本就是
        fire-and-forget 的 best-effort 回报（见 ``agent_mailbox.async_job_confirm``），
        宁可少发一次，也不静默重放可能带副作用的写请求。

        Args:
            job_id: 任务标识。
            group_name: 任务所属项目组名称（调用方从会话状态解析后传入）。

        Raises:
            httpx.HTTPStatusError: 平台返回非 2xx（由 ``raise_for_status`` 抛出，
                交由调用方按端点语义处理）。
        """
        url = f"/agent/async-jobs/{job_id}/confirm"
        async with self._transport.request(
            url, "POST", jsondata={"group_name": group_name}
        ) as response:
            response.raise_for_status()
