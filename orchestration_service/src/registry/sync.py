# coding=utf-8
"""定时同步在线 Agent 到 agent_store 的调度服务。

从 MultiAgent 站点 API 获取所有在线 Agent，全量替换 agent_store
中的远程 Agent（proto=AGNO），保留本地 Agent（proto=LOCAL）不受影响。
"""

from __future__ import annotations

import asyncio
from settings import get_settings

from agno.utils.log import log_exception, log_info, log_warning

from registry.store import InMemoryAgentStore
from schema.agent_info import AgentProto
from webapi import WebApiClient, get_webapi_client


def get_sync_interval_seconds() -> float:
    """读取在线 Agent 同步间隔配置（秒）。

    从环境变量 ``AGENT_SYNC_INTERVAL_SECONDS`` 读取，未设置则为 60 秒。
    抽为模块级函数供其他等待"数字员工重新上线"的场景复用（如编排计划期
    数字员工不在线的重试等待），保证等待时长与同步周期来自同一配置源。
    """
    return get_settings().registry.sync_interval_seconds


class AgentSyncScheduler:
    """定时从 MultiAgent 站点同步在线 Agent 到 agent_store 的调度器。

    在应用启动时立即同步一次，之后按固定间隔周期同步。
    同步采用全量替换策略：清除所有 proto=AGNO 的远程 Agent，
    再插入 API 返回的最新列表。本地 Agent（proto=LOCAL）不受影响。

    同步流程无需加锁，允许短暂的数据不一致。
    同步失败时仅记录日志，不中断调度循环。

    Attributes:
        _agent_store: 智能体注册表。
        _client: MultiAgent 站点 API 客户端。
        _interval: 同步间隔（秒）。
        _task: 后台调度任务句柄。
    """

    def __init__(
        self,
        agent_store: InMemoryAgentStore,
        client: WebApiClient | None = None,
        interval: float | None = None,
    ) -> None:
        """初始化同步调度器。

        Args:
            agent_store: 智能体注册表实例。
            client: MultiAgent 站点 API 客户端，默认通过 ``get_webapi_client()`` 获取。
            interval: 同步间隔（秒），默认从环境变量
                ``AGENT_SYNC_INTERVAL_SECONDS`` 读取，未设置则为 60 秒。
        """
        self._agent_store = agent_store
        self._client = client or get_webapi_client()
        self._interval = interval or get_sync_interval_seconds()
        self._task: asyncio.Task[None] | None = None
        # 首次同步的后台任务强引用，避免 asyncio.create_task 创建的 task 被
        # CPython 弱引用 GC 回收（create_task 的已知坑：未保留强引用的 task
        # 可能在完成前被回收）。
        self._initial_sync_task: asyncio.Task[None] | None = None

    async def _sync_once(self) -> None:
        """执行一次同步：从 API 获取在线 Agent 并全量替换 agent_store 中的远程 Agent。

        同步策略：
        1. 调用 ``get_all_online_agents`` 获取最新在线 Agent 列表
        2. 遍历 agent_store，删除所有 proto=AGNO 的远程 Agent
        3. 将 API 返回的 Agent 插入 agent_store

        异常处理：API 请求失败时记录日志并保留现有数据不变。
        """
        try:
            online_agents = await self._client.workers.get_all_online_agents()
        except Exception:
            log_exception("同步在线 Agent 失败，保留现有数据")
            return

        # 统计当前 store 中的远程 Agent
        remote_agent_ids = [
            agent_id
            for agent_id, agent in self._agent_store._agents.items()
            if agent.proto == AgentProto.AGNO
        ]

        # 防护：API 返回空列表但 store 中已有远程 Agent 时，
        # 可能是后端异常导致数据丢失，跳过本次同步并告警。
        if not online_agents and remote_agent_ids:
            log_warning(
                "API 返回空 Agent 列表，但 store 中有 %d 个远程 Agent，"
                "疑似后端异常，跳过本次同步",
                len(remote_agent_ids),
            )
            return

        # 全量替换：删除所有 proto=AGNO 的远程 Agent，插入 API 返回的新列表。
        # 备选方案：逐条 diff 更新（计算增删改），但全量替换更简单，
        # 且用户明确表示允许短暂数据不一致。
        for agent_id in remote_agent_ids:
            self._agent_store._agents.pop(agent_id, None)

        for agent in online_agents:
            self._agent_store._agents[agent.agent_id] = agent

        log_info(
            f"同步在线 Agent 完成：共计 {len(online_agents)} 个在线Agent"
        )

    async def _run_loop(self) -> None:
        """调度循环：启动时立即触发一次同步，之后按间隔周期同步。

        首次同步采用 fire-and-forget（``create_task`` 不 ``await``），
        不让启动流程/事件循环依赖 MultiAgent 的可达性：若 MultiAgent 在
        启动期不可达，``await self._sync_once()`` 会把 lifespan 卡满
        connect 超时（即便 connect 已收紧到 3s，也不应让启动与探针就绪
        依赖外部端点）。同步结果异步落入 agent_store；readiness 探针走
        ``shutdown_manager.is_ready()``，不依赖 agent_store 是否已填充，
        故不 ``await`` 不影响探针语义。

        循环在 ``asyncio.CancelledError`` 时正常退出，
        其他异常仅记录日志，不中断循环。
        """
        # 启动时立即触发一次同步，但不 await：避免外部端点不可达时卡住
        # lifespan。保留强引用到 self._initial_sync_task 防 task 被 GC。
        self._initial_sync_task = asyncio.create_task(self._sync_once())

        while True:
            await asyncio.sleep(self._interval)
            await self._sync_once()

    def start(self) -> None:
        """启动后台同步调度任务。

        通过 ``asyncio.create_task`` 创建后台任务，
        要求调用时事件循环已在运行（如在 FastAPI startup 事件中调用）。

        若调度器已在运行，则忽略重复调用。
        """
        if self._task is not None and not self._task.done():
            log_warning("AgentSyncScheduler 已在运行，忽略重复启动")
            return

        self._task = asyncio.create_task(self._run_loop())
        log_info(
            f"AgentSyncScheduler 已启动，同步间隔 {self._interval:.0f} 秒"
        )

    async def stop(self) -> None:
        """停止后台同步调度任务。

        取消 asyncio 任务并等待其完成。若调度器未在运行，则忽略。
        """
        if self._task is None or self._task.done():
            return

        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass
        self._task = None
        log_info("AgentSyncScheduler 已停止")
