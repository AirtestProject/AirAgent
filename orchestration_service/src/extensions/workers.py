"""远程员工扩展契约；共享直连、编排入口，原始事件先定归属，再加工，最后交付。"""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Any, AsyncIterator, Literal, Mapping, Protocol, Sequence

from agno.utils.log import log_warning

from extensions.contracts import (
    CallIdentity, Failure, RequestOutcome, RunIdentity, RunResult,
)
from extensions.registry import Registry
from extensions.scopes import processor_scope


CONTROL_EVENTS = frozenset(
    prefix + suffix
    for prefix in ("Run", "TeamRun", "Workflow")
    for suffix in ("Started", "Completed", "Error", "Paused", "Cancelled")
)


@dataclass(frozen=True, slots=True)
class WorkerContext:
    """一次逻辑员工调用；上下文不包含 auth_token，也不允许扩展覆盖连接或鉴权。

    followup_step 表示本次是系统合成的追加步骤；target 携带员工配置的追加员工标识。
    """

    identity: RunIdentity
    logical_call_id: str
    instruction: str
    target_kind: str
    session_state: Mapping[str, Any] = field(default_factory=dict)
    continuation: bool = False
    followup_step: bool = False
    target: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ReplyStart:
    """尝试开始；续跑带回已交付正文和本插件的私有数据。"""

    delivered_text: str = ""
    resume_data: Any = None


@dataclass(frozen=True, slots=True)
class ReplyText:
    """可整理的远端文字，归属取自展示改写前的事件。"""

    kind: Literal["content", "team_content", "intermediate", "completed"]
    event: str
    text: str
    identity: RunIdentity


@dataclass(frozen=True, slots=True)
class ReplyNotice:
    """不含可整理文字的远端事实。"""

    kind: Literal["started", "error", "non_text"]
    event: str
    identity: RunIdentity


@dataclass(frozen=True, slots=True)
class ReplyPause:
    """本次尝试因远端暂停而结束。"""


@dataclass(frozen=True, slots=True)
class ReplyEnd:
    """本次尝试退出；只有真实终态携带结果。"""

    kind: Literal["terminal", "exception", "cancelled", "closed"]
    result: RunResult | None = None
    error: Failure | None = None


ReplyItem = ReplyStart | ReplyText | ReplyNotice | ReplyPause | ReplyEnd


@dataclass(frozen=True, slots=True)
class ReplyResult:
    """先补放已扣的正文，再交付当前文字；仅暂停时可交接私有数据。"""

    released: str = ""
    text: str | None = None
    resume_data: Any = None


@dataclass(frozen=True, slots=True)
class WorkerObservation:
    """交付前的只读观察事实；remote_session_state 已从事件上摘除，仅在此交给观察者。

    tool_call 是宿主解析出的已落定工具调用事实（未落定或非工具事件为 None）；
    暂停事件只携带远端状态，不携带工具事实。
    """

    event: Any
    event_name: str
    remote_run_id: str
    remote_session_state: Any = None
    tool_call: Any = None
    paused: bool = False


class WorkerAttempt:
    """一次真实发送或续跑尝试独占；失败的加工不得透传未加工原文。"""

    async def before_send(self, instruction: str) -> str:
        """由内向外加工输入；外层协议处理器最后封装，失败阻止发送。"""
        return instruction

    async def on_send(self, instruction: str) -> None:
        """所有加工结束后检查最终发送文本；只读，失败禁止发送不一致的请求。"""

    async def on_remote_run_id(self, remote_run_id: str) -> None:
        """宿主从原始远端事件确认真实运行标识后通知，早于交付和身份改写。"""

    async def trace_input(self, instruction: str) -> str:
        """实际指令确定后、日志记录前生成观测文本；不得改变真正发送的文本。"""
        return instruction

    async def on_request_end(self, outcome: RequestOutcome) -> None:
        """每次发送准备退出后记录事实，包含未发送失败；不代替回复收尾。"""

    async def filter_reply(self, item: ReplyItem) -> ReplyResult:
        """逐项整理远端回复；默认原样放行。"""
        if isinstance(item, ReplyText):
            return ReplyResult(text=item.text)
        if isinstance(item, ReplyStart):
            return ReplyResult(text=item.delivered_text)
        return ReplyResult()

    async def close(self, error: BaseException | None = None) -> None:
        """清理本次尝试；不返回事件，GeneratorExit 期间也允许调用。"""

    def take_notifications(self) -> Sequence[Any]:
        """取出已产生的本地通知事件，不可返回宿主生命周期事件。"""
        return ()

    def observe(self, observation: WorkerObservation) -> None:
        """只读观察加工后的事件；同步执行且不做 I/O，异常只告警，不影响交付。"""


class WorkerProcessor:
    """逻辑调用级处理器；跨重试保留协商事实，每次尝试重新创建流解析状态。"""

    async def open_attempt(self, call: CallIdentity) -> WorkerAttempt | None:
        """首跑、重发及 HITL 续跑均创建新尝试，call 标识本次实际发送。"""
        return None

    async def close(self, error: BaseException | None = None) -> None:
        """整个逻辑调用退出后清理，不能在一次暂停时提前释放续跑需要的事实。"""


class WorkerProcessorFactory(Protocol):
    """每个逻辑调用轻量创建一次处理器；构造失败阻止本次执行。"""

    def open(self, ctx: WorkerContext) -> WorkerProcessor | None:
        """创建逻辑调用级处理器，不把实例保存在注册声明中跨调用复用。"""
        ...


_factories: Registry[WorkerProcessorFactory] = Registry({"open": False})
register = _factories.register
unregister = _factories.unregister
registered = _factories.registered
keys = _factories.keys
freeze = _factories.freeze
reset = _factories.reset


@asynccontextmanager
async def open_worker(ctx: WorkerContext) -> AsyncIterator[dict[str, WorkerProcessor]]:
    """逻辑调用作用域；跨重发保留对象，暂停退出前适配器须持久化恢复所需事实。"""
    opened_keys = []

    def open_registered(key, factory):
        """只为实际参与的处理器记录注册键。"""
        processor = factory.open(ctx)
        if processor is not None:
            opened_keys.append(key)
        return processor

    async with processor_scope(
        partial(open_registered, key, factory)
        for key, factory in zip(keys(), registered(), strict=True)
    ) as processors:
        yield dict(zip(opened_keys, processors, strict=True))


@asynccontextmanager
async def open_attempts(
    processors: Mapping[str, WorkerProcessor], call: CallIdentity,
) -> AsyncIterator[dict[str, WorkerAttempt]]:
    """实际发送或续跑的嵌套作用域；重连原流沿用原尝试，真实重发才重新打开。"""
    opened_keys = []

    async def open_registered(key, processor):
        """跳过本次发送不参与的尝试，保留其余尝试的注册键。"""
        attempt = await processor.open_attempt(call)
        if attempt is not None:
            opened_keys.append(key)
        return attempt

    async with processor_scope(
        partial(open_registered, key, processor) for key, processor in processors.items()
    ) as attempts:
        yield dict(zip(opened_keys, attempts, strict=True))


async def project_trace_input(attempts: Sequence[WorkerAttempt], instruction: str) -> str:
    """串行生成日志专用文本；失败禁止记录原文，调用者保留原实际发送文本。"""
    for attempt in attempts:
        instruction = await attempt.trace_input(instruction)
    return instruction


async def notify_request_end(
    attempts: Sequence[WorkerAttempt], outcome: RequestOutcome,
) -> None:
    """隔离普通记账失败，取消在通知其余处理器后继续传播。"""
    cancelled = None
    for attempt in attempts:
        try:
            await attempt.on_request_end(outcome)
        except asyncio.CancelledError as error:
            if cancelled is None:
                cancelled = error
        except Exception as exc:
            log_warning(f"员工发送结果通知失败：{type(exc).__name__}")
    if cancelled is not None:
        raise cancelled


async def prepare_instruction(
    attempts: Sequence[WorkerAttempt], instruction: str
) -> str:
    """输入由内向外封装，输出由外向内解包；最后统一确认实际发送文本。"""
    for attempt in reversed(attempts):
        instruction = await attempt.before_send(instruction)
    for attempt in attempts:
        await attempt.on_send(instruction)
    return instruction


async def _filter_reply(attempt: WorkerAttempt, item: ReplyItem) -> ReplyResult:
    """校验单项结果，不让无效数据进入下游或前端。"""
    result = await attempt.filter_reply(item)
    if not isinstance(result, ReplyResult):
        raise TypeError("回复整理必须返回 ReplyResult")
    if not isinstance(result.released, str):
        raise TypeError("补放正文必须是字符串")
    if isinstance(item, (ReplyStart, ReplyText)):
        if not isinstance(result.text, str):
            raise TypeError("正文整理结果必须是字符串")
    elif result.text is not None:
        raise ValueError("非正文项不能替换正文")
    if isinstance(item, ReplyStart) and result.released:
        raise ValueError("尝试开始时不能补发正文")
    if not isinstance(item, ReplyPause) and result.resume_data is not None:
        raise ValueError("只能在暂停时交接私有数据")
    return result


async def filter_reply_chain(
    attempts: Sequence[tuple[str, WorkerAttempt]], item: ReplyItem, *,
    identity: RunIdentity, resume_state: Mapping[str, Any] | None = None,
) -> tuple[list[str], str | None, dict[str, Any]]:
    """交回补放正文、本项文字和暂停数据；收尾失败后其余插件改收关闭或取消。"""
    released = []
    saved = {}
    failure = None
    ending = isinstance(item, (ReplyPause, ReplyEnd))
    for index, (key, attempt) in enumerate(attempts):
        if isinstance(item, ReplyStart):
            item = replace(item, resume_data=resume_state.get(key) if resume_state else None)
        cleanup = isinstance(item, ReplyEnd) and item.kind in ("closed", "cancelled")
        try:
            result = await _filter_reply(attempt, item)
            if result.released and not cleanup:
                tail, text, _ = await filter_reply_chain(
                    attempts[index + 1:],
                    ReplyText("content", "RunContent", result.released, identity),
                    identity=identity,
                )
                released.extend(tail)
                if text:
                    released.append(text)
        except BaseException as error:
            if not ending:
                raise
            if failure is None:
                failure = error
                item = ReplyEnd(
                    "cancelled" if isinstance(error, asyncio.CancelledError) else "closed",
                )
            else:
                log_warning(f"员工尝试退出收尾失败：{type(error).__name__}", exc_info=False)
            continue
        if isinstance(item, ReplyStart):
            item = replace(item, delivered_text=result.text)
        elif isinstance(item, ReplyText):
            item = replace(item, text=result.text)
        elif result.resume_data is not None:
            saved[key] = result.resume_data
    if failure is not None:
        raise failure
    text = item.delivered_text if isinstance(item, ReplyStart) else getattr(item, "text", None)
    return released, text, saved
