# coding=utf-8

from agno.agent import RemoteAgent as AgnoRemoteAgent
from agno.run.base import RunContext
from pydantic import BaseModel


class InputSchema(BaseModel):
    message: str
    session_id: str
    run_id: str


class RemoteAgent(AgnoRemoteAgent):
    """远程Agent，用于Team中实现远程Agent的接入和编排。

    agno 2.x 曾把 ``role`` 误声明为普通方法而非属性，本项目为此加了 ``role`` 属性
    覆写。agno 3.x 已在上游修正（``agno.agent.remote.RemoteAgent.role`` 现在是
    ``@property``），继续保留覆写会让 ``super().role()`` 对返回值再调用一次而抛
    ``TypeError: 'str' object is not callable``，故删除该覆写。
    """

    def arun(
        self,
        input,
        *,
        session_id: str | None = None,
        run_context: RunContext | None = None,
        session_state: dict | None = None,
        stream: bool = True,
        **kwargs,
    ):
        """调用远程 Agent。

        对父类 ``arun`` 的封装，负责将入参组装为 ``InputSchema`` 后委托父类执行。
        父类 ``arun`` 是普通 ``def``（非 ``async def``），根据 ``stream`` 参数
        返回不同类型：
        - stream=False：返回 coroutine，调用方需 ``await`` 获取完整结果。
        - stream=True（默认）：返回 ``AsyncIterator``，调用方需 ``async for`` 消费。

        本方法同样保持为普通 ``def``，与父类返回语义一致。

        设计考量：
        - 可选方案：声明为 ``async def`` 并在 stream=True 时内部包装。
          缺点是 ``async def`` 返回 coroutine，调用方需要先 ``await`` 得到
          iterator 再 ``async for``，与 agno 原生行为不一致。
        - 当前方案：保持普通 ``def``，直接透传父类返回值。

        Args:
            input: 输入消息。
            session_id: 会话 ID。
            run_context: agno 运行上下文。
            session_state: 会话状态。
            stream: 是否以流式模式运行，默认 True。
            **kwargs: 透传给父类 arun 的其他参数。

        Returns:
            stream=False 时返回 coroutine（需 await），
            stream=True 时返回 AsyncIterator（需 async for）。
        """
        schema_input = InputSchema(
            message=input,
            session_id=session_id or "",
            run_id=run_context.run_id if run_context else "",
        )

        # 必须将 stream 显式传递给父类 arun，否则父类收到 stream=None（默认值）
        # 会走 stream=False 路径，返回 coroutine 而非 AsyncIterator，
        # 导致调用方 async for 时出现 "coroutine was never awaited" 错误。
        #
        # 注意：stream 是本方法签名中的具名参数，不会出现在 **kwargs 中，
        # 所以不能依赖 kwargs 透传，需要手动传入。
        return super().arun(schema_input, stream=stream, **kwargs)


def build_opencode_remote_agent(base_url, agent_id):
    """ 构建OpenCode Remote Agent """
    agent = RemoteAgent(
        base_url=base_url,
        agent_id=agent_id,
    )

    return agent
