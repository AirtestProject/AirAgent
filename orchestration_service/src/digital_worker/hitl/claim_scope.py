"""已领取 HITL 响应的执行作用域与确定性结算。"""

from contextlib import AsyncExitStack, asynccontextmanager
from typing import AsyncIterator

from agno.exceptions import RunCancelledException
from agno.utils.log import log_warning

from digital_worker.hitl.registry import HitlRegistry, HitlStoreUnavailable
from digital_worker.hitl.waiter import maintain_claim_lease


class HitlClaimScope:
    """持有当前领取凭据，先结算控制状态，再尽力删除临时数据。"""

    def __init__(self, registry: HitlRegistry, workflow_run_id: str) -> None:
        """绑定注册表和工作流，初始没有领取凭据或后台租约。"""
        self.registry = registry
        self.workflow_run_id = workflow_run_id
        self.hitl_id: str | None = None
        self.signal_id: str | None = None
        self.leases = AsyncExitStack()

    async def start(self, hitl_id: str, signal_id: str | None) -> None:
        """登记成功领取的凭据，并在处理用户载荷之前启动租约。"""
        if not signal_id:
            return
        self.hitl_id, self.signal_id = hitl_id, signal_id
        await self.leases.enter_async_context(maintain_claim_lease(
            self.registry, hitl_id, signal_id, self.workflow_run_id,
        ))

    async def finish(self) -> None:
        """原子结算本调用，围栏已生效时传播取消，不删除他人的控制事实。"""
        if self.hitl_id is None or self.signal_id is None:
            return
        result = await self.registry.settle_claim(
            self.hitl_id, self.signal_id, self.workflow_run_id,
        )
        if result in {"owner_lost", "cancelled"}:
            raise RunCancelledException(f"HITL claim ended: {result}")
        if result not in {"ok", "missing"}:
            raise HitlStoreUnavailable(f"HITL claim 结算未确认: {result}")
        hitl_id = self.hitl_id
        self.hitl_id = self.signal_id = None
        try:
            await self.registry.cleanup_hitl(hitl_id)
        except Exception as error:
            log_warning(f"HITL 已结算，临时数据清理失败 hitl_id={hitl_id}: {error}")

    async def handed_off(self) -> None:
        """原子交接成功后放弃旧凭据，再停止旧租约。"""
        self.hitl_id = self.signal_id = None
        await self.leases.aclose()

    async def close(self) -> None:
        """同步停止租约任务；未知中断保留原控制记录供失联兜底。"""
        await self.leases.aclose()


@asynccontextmanager
async def manage_hitl_claim(
    registry: HitlRegistry, workflow_run_id: str,
) -> AsyncIterator[HitlClaimScope]:
    """普通执行异常先结算再上抛；取消、关闭和进程中断不冒充业务完成。"""
    scope = HitlClaimScope(registry, workflow_run_id)
    try:
        yield scope
    except RunCancelledException:
        raise
    except Exception:
        await scope.finish()
        raise
    else:
        await scope.finish()
    finally:
        await scope.close()
