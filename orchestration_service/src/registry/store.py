from __future__ import annotations

import asyncio
from typing import Callable, ClassVar, Union
from uuid import uuid4

from agno.agent import Agent as AgnoAgent
from agno.team import Team as AgnoTeam
from agno.workflow import Workflow as AgnoWorkflow
from schema.agent_info import AgentInfo

# 本地 agno 运行体的联合类型
LocalRunnable = Union[AgnoAgent, AgnoTeam, AgnoWorkflow]
LocalRunnableFactory = Callable[[], LocalRunnable]


class AgentStoreError(Exception):
    """智能体注册表通用异常。"""

    pass


class AgentNotFoundError(AgentStoreError):
    """指定智能体不存在时抛出的异常。"""

    pass


class DuplicateAgentError(AgentStoreError):
    """智能体唯一约束冲突时抛出的异常。"""

    pass


class InMemoryAgentStore:
    """智能体注册表的纯内存实现。

    同时管理智能体元数据（AgentInfo）和本地 agno 运行体实例。
    对于 proto=LOCAL 的智能体，注册时可同时关联一个本地 agno 运行体，
    在执行阶段通过 resolve_local_runnable 方法获取对应的运行体实例。
    """

    _instance: ClassVar[InMemoryAgentStore | None] = None
    _instance_lock: ClassVar[asyncio.Lock | None] = None

    def __new__(cls) -> InMemoryAgentStore:
        """返回全局唯一的注册表实例。

        Returns:
            InMemoryAgentStore: 全局共享的注册表实例。
        """
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self) -> None:
        """初始化内存注册表。

        Returns:
            None
        """
        if getattr(self, "_initialized", False):
            return
        self._agents: dict[str, AgentInfo] = {}
        # 本地 agno 运行体映射，键为 agent_id
        self._local_runnables: dict[str, LocalRunnable] = {}
        # 本地 agno 运行体工厂映射，键为 agent_id。
        # 若存在工厂，则执行阶段优先通过工厂创建本轮独立实例，
        # 避免共享运行体在多次请求之间残留可变状态。
        self._local_runnable_factories: dict[str, LocalRunnableFactory] = {}
        # 当前注册表使用 asyncio 原语保护并发访问。
        # 可选方案是 threading.Lock，但该项目主体为异步调用链路，
        # 因此保留 asyncio.Lock 可避免在协程上下文中引入额外线程同步语义。
        self._lock = asyncio.Lock()
        self._initialized = True

    @classmethod
    def get_instance(cls) -> InMemoryAgentStore:
        """获取全局唯一的智能体注册表实例。

        Returns:
            InMemoryAgentStore: 全局共享的注册表实例。
        """
        return cls()

    async def register(
        self,
        agent: AgentInfo,
        *,
        local_runnable: LocalRunnable | None = None,
    ) -> AgentInfo:
        """注册新的智能体，可同时关联本地 agno 运行体。

        当 agent.proto == LOCAL 时，建议同时传入 local_runnable，
        以便执行阶段通过 resolve_local_runnable 获取对应的运行体实例。

        Args:
            agent: 待注册的智能体信息。
            local_runnable: 本地 agno 运行体实例（Agent / Team / Workflow），
                仅在 proto=LOCAL 时有意义。

        Returns:
            AgentInfo: 注册后的智能体信息。

        Raises:
            DuplicateAgentError: `agent_id` 或 name/version 冲突时抛出。
        """
        async with self._lock:
            self._ensure_unique_name_version(agent.name, agent.version)
            agent_id = agent.agent_id or f"agt_{uuid4().hex[:8]}"
            if agent_id in self._agents:
                raise DuplicateAgentError(f"agent_id already exists: {agent_id}")
            stored = agent.model_copy(update={"agent_id": agent_id})
            self._agents[agent_id] = stored
            if local_runnable is not None:
                self._local_runnables[agent_id] = local_runnable
                self._local_runnable_factories.pop(agent_id, None)

            return stored

    async def update(self, agent_id: str, updates: dict) -> AgentInfo:
        """更新已注册智能体的信息。

        Args:
            agent_id: 智能体 ID。
            updates: 待更新字段。

        Returns:
            AgentInfo: 更新后的智能体信息。

        Raises:
            AgentNotFoundError: 目标智能体不存在时抛出。
            DuplicateAgentError: 更新后产生唯一约束冲突时抛出。
        """
        async with self._lock:
            current = self._agents.get(agent_id)
            if current is None:
                raise AgentNotFoundError(agent_id)
            next_name = updates.get("name", current.name)
            next_version = updates.get("version", current.version)
            self._ensure_unique_name_version(next_name, next_version, ignore_agent_id=agent_id)
            updated = current.model_copy(update=updates)
            self._agents[agent_id] = updated

            return updated

    async def get(self, agent_id: str) -> AgentInfo | None:
        """根据 ID 获取智能体信息。"""
        async with self._lock:
            return self._agents.get(agent_id)

    async def list_all(self) -> list[AgentInfo]:
        """返回所有已注册智能体（异步版本）。"""
        async with self._lock:
            return list(self._agents.values())

    def list_all_sync(self) -> list[AgentInfo]:
        """返回所有已注册智能体（同步版本）。

        仅适用于无法使用 await 的同步上下文（如 __init__ 方法）。
        由于 asyncio.Lock 不能在同步上下文中获取，此方法直接读取内存字典，
        不加锁——在初始化阶段或单线程场景下安全，并发写入场景请使用异步版本。
        """
        return list(self._agents.values())

    async def enable(self, agent_id: str) -> AgentInfo:
        """启用指定智能体。"""
        return await self.update(agent_id, {"status": "ENABLED"})

    async def disable(self, agent_id: str) -> AgentInfo:
        """禁用指定智能体。"""
        return await self.update(agent_id, {"status": "DISABLED"})

    async def delete(self, agent_id: str) -> bool:
        """删除指定智能体及其关联的本地运行体。

        Args:
            agent_id: 智能体 ID。

        Returns:
            bool: 删除成功返回 `True`，否则返回 `False`。
        """
        async with self._lock:
            removed_agent = self._agents.pop(agent_id, None)
            self._local_runnables.pop(agent_id, None)
            self._local_runnable_factories.pop(agent_id, None)
            if removed_agent is None:
                return False

            return True

    def register_local_runnable(
        self,
        agent_id: str,
        runnable: LocalRunnable,
    ) -> None:
        """为已注册的智能体关联本地 agno 运行体。

        该方法是同步的，无需 await，适用于启动阶段的批量注册场景。
        对于尚未在 _agents 中注册的 agent_id 也允许预注册运行体，
        以兼容 bootstrap 阶段先注册运行体再注册元数据的场景。

        Args:
            agent_id: 智能体 ID。
            runnable: 本地 Agent、Team 或 Workflow 实例。

        Returns:
            None
        """
        self._local_runnables[agent_id] = runnable
        self._local_runnable_factories.pop(agent_id, None)

    def register_local_runnable_factory(
        self,
        agent_id: str,
        factory: LocalRunnableFactory,
    ) -> None:
        """为已注册智能体关联本地运行体工厂。

        当执行阶段命中 proto=LOCAL 的智能体时，若注册了工厂，
        则优先通过工厂创建一份新的 agno 运行体实例，保证每次执行
        都使用独立的运行时对象，避免共享实例上的模型、hooks、
        session_state 等可变状态跨请求残留。

        Args:
            agent_id: 智能体 ID。
            factory: 返回本地 Agent、Team 或 Workflow 实例的无参工厂。

        Returns:
            None
        """
        self._local_runnable_factories[agent_id] = factory
        self._local_runnables.pop(agent_id, None)

    def resolve_local_runnable(self, agent: AgentInfo) -> LocalRunnable | None:
        """根据 AgentInfo 解析对应的本地运行体实例。

        Args:
            agent: 智能体描述信息。

        Returns:
            LocalRunnable | None: 找到时返回运行体实例，否则返回 None。
        """
        if factory := self._local_runnable_factories.get(agent.agent_id):
            return factory()
        return self._local_runnables.get(agent.agent_id)

    def _ensure_unique_name_version(
        self,
        name: str,
        version: str,
        ignore_agent_id: str | None = None,
    ) -> None:
        """校验 name/version 组合在注册表中保持唯一。

        Args:
            name: 智能体名称。
            version: 智能体版本。
            ignore_agent_id: 更新场景下需要忽略的当前智能体 ID。

        Raises:
            DuplicateAgentError: 存在同名同版本智能体时抛出。
        """
        for agent_id, agent in self._agents.items():
            if ignore_agent_id and agent_id == ignore_agent_id:
                continue
            if agent.name == name and agent.version == version:
                raise DuplicateAgentError(f"duplicate agent name/version: {name}/{version}")
