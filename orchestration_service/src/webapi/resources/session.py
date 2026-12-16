# coding=utf-8
"""会话端点资源。"""

from __future__ import annotations

import json

from webapi.models.session import SesssionExtraDataResponse
from webapi.response_parsing import parse_response_model
from webapi.transport import WebPlatformTransport

# 标题已被第三方指定时平台的拒绝状态码。第三方（平台侧或其他调用方）可能已经定过标题，
# 此后本服务再写标题会被平台以 403 拒绝——这是预期结果而非失败，故不重试也不记失败日志。
_TITLE_ALREADY_SET_STATUS = 403


class SessionResource:
    """会话端点（会话额外数据 / 标题 / 触发创建）。"""

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def get_session_extra_data(self, session_id: str) -> SesssionExtraDataResponse:
        """获取本次任务的所有额外数据。

        校验失败的定位信息（字段路径 + 顶层键名）由 ``parse_response_model`` 记日志，
        调用方（工作流首步）据此区分"接口失败"与"响应形状变化"。
        """
        query_url = f"/agent/session/data?session_id={session_id}"
        async with self._transport.request(query_url) as response:
            response.raise_for_status()
            return parse_response_model(
                response, SesssionExtraDataResponse, endpoint=query_url
            )

    async def save_session_title(self, session_id: str, title: str) -> bool:
        """异步保存会话标题到后端。

        平台允许第三方先指定标题：此时它对本次写入返回 403，语义是"标题已存在，无需
        再创建"。这是**预期结果**而非失败，故不记失败日志，也不该让调用方按异常降级。

        Args:
            session_id: 会话 ID。
            title: 生成的会话标题。

        Returns:
            bool: True 表示标题已写入；False 表示标题已被第三方指定、本次写入被拒绝
                （调用方无需再创建，也不应记为失败）。
        """
        save_title_url = "/agent/chat-session/title"
        data = {
            "session_id": session_id,
            "title": title,
        }
        # retry=True：显式声明幂等——同一会话反复写同一个标题，重放不产生额外副作用
        async with self._transport.request(
            save_title_url,
            "POST",
            jsondata=data,
            retry=True,
            # 403 是预期结果：传输层不为它记失败日志（见 WebPlatformTransport.request）
            expected_statuses={_TITLE_ALREADY_SET_STATUS},
        ) as response:
            if response.status_code == _TITLE_ALREADY_SET_STATUS:
                return False
            response.raise_for_status()
            return True

    async def notify_new_run(self, session_id: str, run_id: str) -> None:
        """通知平台"该会话已开始新一轮 run"。

        请求方（平台后端）只在**它自己发起 run** 时才知道会话有新的一轮在跑（它持有那次
        ``/runs`` 的 SSE 连接）。非请求方发起的新一轮 run（典型是空闲会话唤醒）因此必须由
        服务端主动通知；平台据此按 ``run_id`` 重连该 run 的事件流或轮询该 run。

        Args:
            session_id: 会话标识。
            run_id: 新一轮 run 的标识。
        """
        notify_url = "/agent/session/new-run"
        data = {
            "session_id": session_id,
            "run_id": run_id,
        }
        # retry=True：显式声明幂等——同一 (session_id, run_id) 的重复通知表达同一事实
        # （该 run 已存在），重放不产生新的业务含义。该端点是一次通知：丢一次请求，平台就
        # 不知道这一轮在跑，故必须吃传输层的瞬时失败重试。
        async with self._transport.request(
            notify_url, "POST", jsondata=data, retry=True
        ) as response:
            response.raise_for_status()

    async def create_session(
        self,
        group_name: str,
        message: str,
        digital_workers: list[str] | None = None,
        request_token: str | None = None,
        trigger: str | None = None,
    ):
        """创建QA Agent会话。

        Args:
            group_name: 会话所属的组名。
            message: 输入AI的消息内容。
            digital_workers: 执行该次任务的数字员工列表
            request_token: 调用方显式传入的鉴权 token（如 webhook 端点的 request_token）。
                传入时以其作为请求头 Authorization 的 token，覆盖环境变量；为 None 时回退环境变量。
            trigger: 触发来源标识（如 ``"webhook"`` 表示由 webhook 派单触发）。
                传入时添加到请求参数中，供下游区分会话触发来源；为 None 时不传该字段。
        """
        api = "/agent/trigger"
        data = {
            "group_name": group_name,
            "message": message,
        }
        if digital_workers:
            data["digital_workers"] = json.dumps(digital_workers)
        if trigger:
            data["trigger"] = trigger

        # retry=False：非幂等端点——读超时后重放会重复创建会话并重复起 run
        async with self._transport.request(
            api, "POST", formdata=data, auth_token=request_token, retry=False
        ) as response:
            response.raise_for_status()
            return response.json()
