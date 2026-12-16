"""项目动态子运行及跨协程取消元数据，不保存另一份取消状态。

框架已负责原生 executor/member 级联；这里仅登记工具、检查点续跑、远程员工等
未自动纳入原生成员表的动态关系。保留本地映射而不全部写入框架成员表，是因为
Agno 3.1.2 的公开接口只能清空整组成员，不能逐个解除关系；远程流在 finally
解除自己的登记时，不能误删仍在运行的原生成员，也不应取消已解除的旧子运行。

递归时读取原生成员表，是为了发现挂在原生成员下面的项目动态子运行，并在
原生级联部分失败时继续尽力传播；不重新实现取消标记或安全点。所有状态查询
和取消写入仍委托框架管理器。跨 pod 共享事实由 workflow_cancellation 同步到
持有本地动态关系的执行体，取消原因则留到业务上报消费者读取后清理。
"""

from __future__ import annotations

import asyncio
from agno.run.cancel import acancel_run, aget_member_run_ids, ais_cancelled
from agno.utils.log import log_debug, log_info, log_warning


class ParentChildRunRegistry:
    """记录父 run 与其派生子 run 的级联关系。

    Attributes:
        _children: ``parent_run_id → set[child_run_id]`` 的关系映射；当父 run
            被取消或终结时统一清理。
        _cancel_reason_by_run: ``run_id → reason`` 的取消原因映射。由
            ``acancel_run`` 在取消时写入（取自 reaper 绑定的 ContextVar
            ``get_cancel_reason()``），供跨协程的消费者（如
            ``DigitalWorkerProxyAgent._adapt_plan_events`` 流末兜底）读取。
            ContextVar 不跨独立 asyncio task 传播，故需此显式跨协程通道。
            生命周期独立于 ``_children``：``drop_parent`` 不清 reason，由
            消费者读后调用 ``drop_cancel_reason`` 清理。
        _lock: 异步锁，所有读写操作都在锁内完成，避免并发登记/反注册引发的
            一致性问题。
    """

    def __init__(self) -> None:
        self._children: dict[str, set[str]] = {}
        self._cancel_reason_by_run: dict[str, str] = {}
        self._cancel_source_by_run: dict[str, str] = {}
        self._lock = asyncio.Lock()

    async def register_child(
        self,
        parent_run_id: str | None,
        child_run_id: str | None,
    ) -> None:
        """登记一个子 run。

        登记后立即检查父 run 是否已被 agno cancellation manager 标记为取消，
        若是则同步对该子 run 触发取消（cancel-before-start 场景）。
        无论父级是否已取消都会保留映射关系，使父 run 进入终态时能够统一清理。

        参数:
            parent_run_id: 父 run_id；为空则不登记直接返回。
            child_run_id: 子 run_id；为空则不登记直接返回。
        """
        if not parent_run_id or not child_run_id:
            return

        async with self._lock:
            self._children.setdefault(parent_run_id, set()).add(child_run_id)
            log_debug(f"cancel_registry.register parent={parent_run_id} child={child_run_id}")

        # 在锁外做 ais_cancelled / acancel_run 调用，避免锁嵌套；此时 child 已
        # 在表中，即使中间状态被读取也是合法快照。
        if await ais_cancelled(parent_run_id):
            log_info(f"cancel_registry.cancel_before_start parent={parent_run_id} child={child_run_id}")
            await acancel_run(child_run_id)

    async def unregister_child(
        self,
        parent_run_id: str | None,
        child_run_id: str | None,
    ) -> None:
        """子 run 进入终态后立即从父表中移除。

        参数为空或不存在时静默返回，不抛异常，使调用方可在 ``finally`` 中
        无条件调用。
        """
        if not parent_run_id or not child_run_id:
            return

        async with self._lock:
            children = self._children.get(parent_run_id)
            if not children:
                return
            children.discard(child_run_id)
            if not children:
                # 主动清空空集合，避免父 run 已结束但表中残留空 set。
                self._children.pop(parent_run_id, None)
            log_debug(f"cancel_registry.unregister parent={parent_run_id} child={child_run_id}")

    async def get_children(self, parent_run_id: str | None) -> set[str]:
        """返回当前登记的子 run_id 快照。"""
        if not parent_run_id:
            return set()
        async with self._lock:
            return set(self._children.get(parent_run_id, set()))

    async def drop_parent(self, parent_run_id: str | None) -> set[str]:
        """父 run 终结时移除自身在注册表中的所有条目。

        返回被移除的子 run_id 集合（已是快照），便于调用方在外做后续处理
        （如统一打印日志）。

        注意：本方法**只清理 ``_children`` 映射，不清理 ``_cancel_reason_by_run``**。
        reason 的生命周期长于父子映射——``acancel_run`` 在 ``drop_parent`` 之后
        才调用 ``_handle_run_cancelled``（第一次 sync），而跨协程的
        ``_adapt_plan_events`` 流末兜底（第二次 sync）在 ``acancel_run`` 返回后
        才执行，此时仍需读取 reason。reason 由消费者读后调用
        ``drop_cancel_reason`` 清理。
        """
        if not parent_run_id:
            return set()
        async with self._lock:
            children = self._children.pop(parent_run_id, set())
            if children:
                log_debug(f"cancel_registry.drop_parent parent={parent_run_id} children={children}")
            return children

    async def is_parent_cancelled(self, parent_run_id: str | None) -> bool:
        """转发查询 agno cancellation manager 的取消状态。

        提供这个方法是为了让调用方不必直接 import agno.run.cancel，
        集中通过本注册表访问取消状态。
        """
        if not parent_run_id:
            return False
        return await ais_cancelled(parent_run_id)

    async def cascade_cancel(self, parent_run_id: str | None) -> set[str]:
        """对该父 run 已登记的所有子 run 触发取消，返回受影响的 run_id 集合。

        说明：本方法**不**调用 ``acancel_run(parent_run_id)`` 自身——父级取消
        通常已经由 agno 框架（``Workflow.acancel_run`` 父类）或路由层完成。
        项目关系可能与原生成员关系交错，故统一遍历并用 visited 防环；只遍历
        项目关系会漏掉“原生成员 → 项目子运行”，不能直接删除原生成员查询。
        """
        if not parent_run_id:
            return set()
        pending = {parent_run_id}
        visited: set[str] = set()
        affected: set[str] = set()
        while current := pending - visited:
            visited.update(current)
            descendants = await asyncio.gather(
                *(self.get_children(child) for child in current),
                *(aget_member_run_ids(child) for child in current),
                return_exceptions=True,
            )
            pending = set()
            for result in descendants:
                if isinstance(result, BaseException):
                    log_warning(f"读取取消子运行失败 parent={parent_run_id}: {result}")
                else:
                    pending.update(result)
            pending -= visited
            affected.update(pending)
            cancellations = await asyncio.gather(
                *(acancel_run(child) for child in pending), return_exceptions=True,
            )
            for result in cancellations:
                if isinstance(result, BaseException):
                    log_warning(f"级联取消子运行失败 parent={parent_run_id}: {result}")
        if affected:
            log_info(f"cancel_registry.cascade_cancel parent={parent_run_id} children={affected}")
        return affected

    async def mark_cancelled(self, run_id: str | None, reason: str) -> None:
        """记录一次取消的原因，供跨协程消费者读取。

        ``acancel_run`` 在 reaper 协程内执行时调用本方法，把 reaper 绑定的
        ``get_cancel_reason()``（ContextVar，仅 reaper 协程可见）写入注册表，
        使另一个 asyncio task（workflow run 协程的 ``_adapt_plan_events``）也能
        读到同一 reason。ContextVar 不跨独立 task 传播，故需此显式通道。

        幂等覆盖：多次取消同一 run 以最后一次 reason 为准。

        Args:
            run_id: 被取消的 run_id；为空则忽略。
            reason: 取消原因（如 ``"hitl timeout"``）。``None`` 或空串归一为
                空字符串——用户主动 ``/cancel`` 路径未绑定 reason，存空串与
                第一次 ``_handle_run_cancelled`` 的 ``get_cancel_reason() or ""``
                行为一致。
        """
        if not run_id:
            return
        from utils.cancel_user_context import get_cancel_source

        async with self._lock:
            self._cancel_reason_by_run[run_id] = reason or ""
            source = get_cancel_source()
            if source:
                self._cancel_source_by_run.setdefault(run_id, source)

    async def get_cancel_source(self, run_id: str | None) -> str | None:
        """读取跨协程的结构化取消来源，不解析展示文案。"""
        async with self._lock:
            return self._cancel_source_by_run.get(run_id)

    async def get_cancel_reason(self, run_id: str | None) -> str:
        """读取某 run 的取消原因（若已记录）。

        Args:
            run_id: 工作流 run_id；为空或未记录返回空字符串。
        """
        if not run_id:
            return ""
        async with self._lock:
            return self._cancel_reason_by_run.get(run_id, "")

    async def drop_cancel_reason(self, run_id: str | None) -> None:
        """消费者读完 reason 后清理，避免注册表残留。

        由 ``_adapt_plan_events`` 流末兜底在 sync 之后调用。生产环境 run_id
        唯一，即便未清理也无副作用；测试间靠
        ``reset_cancel_registry_for_testing`` 隔离。
        """
        if not run_id:
            return
        async with self._lock:
            self._cancel_reason_by_run.pop(run_id, None)
            self._cancel_source_by_run.pop(run_id, None)


_registry: ParentChildRunRegistry | None = None


def get_cancel_registry() -> ParentChildRunRegistry:
    """返回模块级单例，便于多模块共享同一份父子映射。"""
    global _registry
    if _registry is None:
        _registry = ParentChildRunRegistry()
    return _registry


def reset_cancel_registry_for_testing() -> None:
    """仅供单元测试使用：清空单例，避免用例间状态泄漏。"""
    global _registry
    _registry = None


__all__ = [
    "ParentChildRunRegistry",
    "get_cancel_registry",
    "reset_cancel_registry_for_testing",
]
