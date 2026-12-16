# coding=utf-8
"""运行生命周期扩展点：在编排流程的固定时刻回调已注册的订阅者。

本模块只维护注册表与派发，不关心订阅者是谁、属于哪个能力，也不 import 任何业务
模块。订阅者由装配层（组合根）决定是否注册：没有注册者时，每个 `notify_*` 都是一次
空循环，业务行为与"该能力不存在"完全一致。

设计取舍：

- **运行期通知是异步的**，订阅者可以等待业务操作；装配期的 ``configure`` 保持同步。
- **请求私有字段由宿主隔离**：订阅者用 ``request_state_keys`` 声明只属于本次请求的
  状态键，宿主在交给框架前移出、合并库态后清掉旧残留，只在首跑开始通知里交出只读视图。
  框架会把请求状态与库态原地合并，并在开始通知前预保存，订阅者无法自行安全处理。
- **基类全 no-op + ``getattr`` 派发**，而不是要求实现全部方法的 Protocol。
  订阅者可以只关心部分时刻，强制实现其余方法只会产生空壳函数；派发侧把"缺少
  该方法"与"方法为空"视为同一语义。
- **派发吞异常**：这些回调都是增强能力，失败只告警、不打断业务流程。
  ``asyncio.CancelledError`` 继承 ``BaseException``，不会被吞掉，取消语义保持原样。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, Mapping

from agno.utils.log import log_warning

from extensions.contracts import RunIdentity, RunResult, TerminalStatus
from extensions.registry import Registry

if TYPE_CHECKING:
    from agno.agent import Agent


@dataclass(frozen=True, slots=True)
class RunStartedEvent:
    """首跑已登记并拿到真实运行标识，尚未执行任何步骤。

    Attributes:
        identity: 宿主确认的运行、会话与用户归属。
        session_state: 框架后续保存的活状态，订阅者可就地修改。
        request_state: 本次请求自带、订阅者声明为请求私有的字段，只读，不在活状态里。
    """

    identity: RunIdentity
    session_state: dict
    request_state: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))


@dataclass(frozen=True, slots=True)
class RouteTarget:
    """本轮路由点名且宿主已解析的员工；平台标识未知时为 None。"""

    agent_id: str
    platform_agent_key: str | None


@dataclass(frozen=True, slots=True)
class RouteResolvedEvent:
    """宿主已确定本轮路由，主 Agent 尚未执行。

    Attributes:
        session_state: 本轮主 Agent 的活状态，随会话保存，订阅者可就地写入自己的私有键。
        targets: 路由点名的员工；开放编排为空，订阅者不得用会话可见的全部员工补齐。
        direct: 本轮是否直连数字员工。
    """

    session_state: dict
    targets: tuple[RouteTarget, ...]
    direct: bool


@dataclass(frozen=True, slots=True)
class RunTerminalEvent:
    """一轮 run 进入终态的事实。

    Attributes:
        result: 包含执行归属、权威输出、标准化终态和错误的不可变结果。
    """

    result: RunResult


@dataclass(frozen=True, slots=True)
class SessionCleanupEvent:
    """主 Agent 会话资源清理请求；取消请求不代表已确认运行终态。"""

    agent: Agent | None
    session_id: str | None
    run_id: str | None
    reason: Literal["completed", "cancelled"]


@dataclass(frozen=True, slots=True)
class WorkerSucceededEvent:
    """宿主已判定一次员工执行成功；session_state 为本轮活状态，订阅者可就地记录。"""

    session_state: dict | None
    agent_id: str | None


@dataclass(frozen=True, slots=True)
class ContextHandoffEvent:
    """宿主已把上游员工终稿实际交付给下游员工；只通知事实，不参与正文构造。"""

    session_state: dict | None
    producer_agent: str | None
    consumer_agent: str | None
    run_id: str | None


class LifecycleSubscriber:
    """生命周期订阅者：所有回调默认空实现，订阅者按需覆盖。

    派发侧用 ``getattr`` 取钩子，因此订阅者不必继承本类——只实现关心的那个方法即可。
    继承本类的作用是省掉"无关方法写成空函数"的样板。

    所有回调的异常都会被派发侧吞掉并告警；需要观察失败的能力应自行记录，不能依赖
    异常向上抛。

    Attributes:
        request_state_keys: 只属于本次请求的会话状态键；不与库态合并、不落库，
            只出现在 ``RunStartedEvent.request_state`` 中。
    """

    request_state_keys: tuple[str, ...] = ()

    async def on_startup(self) -> None:
        """应用启动完成、开始接收请求之前（可拉起常驻后台任务）。"""

    def configure(self, config) -> None:
        """应用构建时配置依赖；异步请求路径不得调用同步数据库初始化。"""

    async def on_shutdown(self) -> None:
        """进程退出前（应取消 ``on_startup`` 拉起的一切，且自身不得抛异常阻塞退出）。"""

    async def on_run_started(self, event: RunStartedEvent) -> None:
        """首跑已加载会话且尚未执行步骤，可就地修改事件中的活状态。"""

    async def on_route_resolved(self, event: RouteResolvedEvent) -> None:
        """本轮路由已确定、主 Agent 执行前，可就地写入事件中的活状态。"""

    async def on_run_terminal(self, event: RunTerminalEvent) -> None:
        """一轮 run 进入终态（含正常完成、失败、取消）。"""

    async def on_session_cleanup(self, event: SessionCleanupEvent) -> None:
        """完成或取消时幂等释放扩展持有的会话资源。"""

    async def on_worker_succeeded(self, event: WorkerSucceededEvent) -> None:
        """直连或编排路径上的员工执行被宿主判定成功。"""

    async def on_context_handoff(self, event: ContextHandoffEvent) -> None:
        """上游员工终稿作为历史上下文交付给下游员工。"""

# 注册表按注册顺序保存：多个订阅者之间存在顺序依赖时，由装配层的注册顺序表达，
# 本模块不额外引入优先级字段（顺序需求目前只来自装配，不来自能力本身）。
_subscribers: Registry[LifecycleSubscriber] = Registry(
    {
        "configure": False,
        "on_startup": True,
        "on_shutdown": True,
        "on_run_started": True,
        "on_route_resolved": True,
        "on_run_terminal": True,
        "on_session_cleanup": True,
        "on_worker_succeeded": True,
        "on_context_handoff": True,
    },
    partial=True,
)
register = _subscribers.register
unregister = _subscribers.unregister
registered = _subscribers.registered
keys = _subscribers.keys
freeze = _subscribers.freeze
reset = _subscribers.reset


def configure_extensions(config):
    """显式配置已安装能力，不认识具体存储或资源类型。"""
    for subscriber in registered():
        callback = getattr(subscriber, "configure", None)
        if callback is not None:
            callback(config)


def pop_request_state(session_state: dict) -> Mapping[str, Any]:
    """移出订阅者声明的请求私有键，返回只读视图。

    交给框架前调用，取出本次请求的值；框架合并库态后再调用一次，丢弃库里的旧残留。
    """
    keys = {
        key for subscriber in registered()
        for key in getattr(subscriber, "request_state_keys", ())
    }
    return MappingProxyType({
        key: session_state.pop(key) for key in keys if key in session_state
    })


async def notify_root_terminal(run_id, status):
    """将已确认的 root 终态转换为通用结果通知。"""
    await notify_run_terminal(RunTerminalEvent(RunResult(
        identity=RunIdentity(workflow_run_id=run_id),
        status=TerminalStatus(str(status).lower()),
    )))


async def _dispatch(hook_name: str, *args: Any) -> None:
    """按注册顺序派发一个钩子，逐个隔离异常。

    先对注册表取快照：订阅者在回调里注册/注销其它订阅者不会影响本次派发的遍历，
    也不会产生"边遍历边修改"的未定义行为。

    Args:
        hook_name: 钩子方法名。
        *args: 透传给钩子的参数（无参钩子不传）。
    """
    subscribers = registered()
    if hook_name == "on_shutdown":
        subscribers = tuple(reversed(subscribers))
    for subscriber in subscribers:
        try:
            handler = getattr(subscriber, hook_name, None)
            if handler is None:
                continue
            await handler(*args)
        except Exception as exc:  # noqa: BLE001 - 增强能力失败不得打断业务流程
            _warn_hook_failure(hook_name, subscriber, exc)


def _warn_hook_failure(hook_name: str, subscriber: object, error: Exception) -> None:
    """只记录钩子、订阅者和异常类型，不记录异常正文或回溯。"""
    log_warning(
        "生命周期钩子执行失败（已跳过）hook=%s subscriber=%s error=%s",
        hook_name,
        type(subscriber).__name__,
        type(error).__name__,
        exc_info=False,
    )


async def notify_startup() -> None:
    """通知所有订阅者"应用启动完成"。"""
    await _dispatch("on_startup")


async def notify_shutdown() -> None:
    """通知所有订阅者"进程即将退出"。"""
    await _dispatch("on_shutdown")


async def notify_run_started(
    identity: RunIdentity, session_state: dict,
    request_state: Mapping[str, Any] = MappingProxyType({}),
) -> None:
    """通知订阅者首跑已经登记，传入后续保存所用的活状态和请求私有字段的只读视图。"""
    await _dispatch("on_run_started", RunStartedEvent(identity, session_state, request_state))


async def notify_route_resolved(
    session_state: dict, *, targets: tuple[RouteTarget, ...], direct: bool,
) -> None:
    """通知订阅者本轮路由已确定，并传入主 Agent 的活状态。"""
    await _dispatch("on_route_resolved", RouteResolvedEvent(session_state, targets, direct))


async def notify_run_terminal(event: RunTerminalEvent) -> None:
    """通知所有订阅者"一轮 run 进入终态"。

    Args:
        event: 终态事实。
    """
    await _dispatch("on_run_terminal", event)


async def notify_session_cleanup(event: SessionCleanupEvent) -> None:
    """通知订阅者清理会话资源，单个订阅者失败不影响其他清理。"""
    await _dispatch("on_session_cleanup", event)


async def notify_worker_succeeded(session_state: dict | None, agent_id: str | None) -> None:
    """通知订阅者员工执行成功，不改变宿主的成功判据。"""
    await _dispatch("on_worker_succeeded", WorkerSucceededEvent(session_state, agent_id))


async def notify_context_handoff(
    session_state: dict | None, *, producer_agent: str | None,
    consumer_agent: str | None, run_id: str | None,
) -> None:
    """通知订阅者上下文已实际交付。"""
    await _dispatch("on_context_handoff", ContextHandoffEvent(
        session_state, producer_agent, consumer_agent, run_id,
    ))
