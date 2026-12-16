"""宿主事件和通用员工处理器的适配；注册、加工和清理只有一条组合链。"""

import asyncio
from contextlib import AsyncExitStack
from dataclasses import replace
from uuid import uuid4

from agno.run.agent import RunContentEvent
from agno.utils.log import log_warning

from extensions.contracts import (
    CallIdentity, Failure, RequestOutcome, RunIdentity, RunResult, TerminalStatus,
)
from extensions.workers import (
    CONTROL_EVENTS, ReplyEnd, ReplyNotice, ReplyPause, ReplyStart, ReplyText,
    WorkerContext, filter_reply_chain, notify_request_end, open_attempts, open_worker,
    prepare_instruction, project_trace_input,
)

_REPLY_TEXT_KINDS = {
    "RunContent": "content",
    "TeamRunContent": "team_content",
    "RunIntermediateContent": "intermediate",
    "TeamRunIntermediateContent": "intermediate",
    "RunCompleted": "completed",
    "TeamRunCompleted": "completed",
    "WorkflowCompleted": "completed",
}
_REPLY_NOTICE_KINDS = {
    prefix + suffix: kind
    for prefix in ("Run", "TeamRun", "Workflow")
    for suffix, kind in (("Started", "started"), ("Error", "error"))
}


def _reply_item(event, event_name, identity):
    """只把可整理的文字及相关远端事实交给插件。"""
    if event_name in _REPLY_NOTICE_KINDS:
        return ReplyNotice(_REPLY_NOTICE_KINDS[event_name], event_name, identity)
    if event_name in _REPLY_TEXT_KINDS:
        content = getattr(event, "content", None)
        if isinstance(content, str):
            return ReplyText(_REPLY_TEXT_KINDS[event_name], event_name, content, identity)
        if content is not None:
            return ReplyNotice("non_text", event_name, identity)
    return None


async def _mask_input_copy(value, mask, depth=0):
    """有界遍历输入副本；agno 消息只复制并更新正文，其余字段不变。"""
    if depth > 6:
        return value
    if isinstance(value, str):
        return await mask(value)
    if isinstance(value, (list, tuple)):
        masked = [await _mask_input_copy(item, mask, depth + 1) for item in value]
        return tuple(masked) if isinstance(value, tuple) else masked
    if isinstance(value, dict):
        return {
            key: await _mask_input_copy(item, mask, depth + 1)
            for key, item in value.items()
        }
    content = getattr(value, "content", None)
    model_copy = getattr(value, "model_copy", None)
    if isinstance(content, (str, list, tuple, dict)) and callable(model_copy):
        masked = await _mask_input_copy(content, mask, depth + 1)
        if masked != content:
            return model_copy(update={"content": masked})
    return value


class WorkerRetry(Exception):
    """宿主确认需要真实重发，供各处理器区分明确拒绝和未知发送。"""


def is_notification(event):
    """识别明确标记的本地通知，不按具体业务事件类型猜测。"""
    return getattr(event, "_extension_notification", False) is True


def notifications(events):
    """本地通知不得冒充宿主生命周期事件。"""
    events = tuple(events)
    if any(event.event in CONTROL_EVENTS for event in events):
        raise ValueError("本地通知不能是宿主生命周期事件")
    for event in events:
        setattr(event, "_extension_notification", True)
    return events


def worker_context(
    *, instruction, agent_info, session_state, step_id, workflow_run_id,
    target_kind, entry=None, followup_step=False, remote_run_id=None,
    continuation=False, session_id=None, user_id=None,
):
    """提取有限业务事实，连接、签名密钥和鉴权令牌不进入扩展上下文。"""
    identity = RunIdentity(
        workflow_run_id=workflow_run_id, remote_run_id=remote_run_id,
        step_id=step_id, agent_id=agent_info.agent_id,
        session_id=session_id, user_id=user_id, scope="worker", entry=entry,
    )
    return WorkerContext(
        identity=identity, logical_call_id=str(uuid4()), instruction=instruction,
        # 保留调用方的活状态引用（含空字典），观察类扩展需要就地记录本轮事实。
        target_kind=target_kind,
        session_state=session_state if session_state is not None else {},
        continuation=continuation, followup_step=followup_step,
        target={
            "agent_id": agent_info.agent_id,
            "name": agent_info.name,
            "platform_agent_key": agent_info.platform_agent_key,
            "input_schema": agent_info.input_schema,
            "output_schema": agent_info.output_schema,
            "output_schema_invalid": agent_info.output_schema_invalid,
            "worker_type": agent_info.worker_type,
            "sandbox_id": agent_info.sandbox_id,
            "category_name": agent_info.category_name,
            "endpoint": agent_info.endpoint,
            "follow_up_worker_id": agent_info.follow_up_worker_id,
        },
    )


async def open_execution(context, owner=None, *, delivered_text="", resume_state=None):
    """为首跑或续跑打开组合尝试，直接调用时同时拥有逻辑调用作用域。"""
    owned = owner is None
    owner = owner or WorkerCall()
    try:
        await owner.open(context)
        execution = WorkerExecution(owner)
        execution.owns_owner = owned
        return await execution.open(delivered_text=delivered_text, resume_state=resume_state)
    except BaseException as error:
        if owned:
            await owner.close(error)
        raise


class WorkerCall:
    """一个逻辑调用持有所有处理器，真实发送和重发分别创建尝试对象。"""

    def __init__(self):
        """构造不打开资源，目标确定后才装配本次调用。"""
        self.stack = AsyncExitStack()
        self.processors = None
        self.context = None
        self.attempt_count = 0

    async def open(self, context):
        """仅首次打开逻辑处理器，后续恢复尝试复用协商状态。"""
        if self.processors is None:
            self.context = context
            self.processors = await self.stack.enter_async_context(open_worker(context))
        return self

    async def close(self, error=None):
        """逆序关闭本次逻辑调用，不保留跨请求活动对象。"""
        await self.stack.__aexit__(
            type(error) if error is not None else None, error,
            error.__traceback__ if error is not None else None,
        )


class WorkerExecution:
    """将宿主的发送和消费时刻分派给全部处理器，支持有序组合。"""

    def __init__(self, owner):
        """保存逻辑调用；每次发送拥有独立的尝试栈。"""
        self.owner = owner  # 逻辑调用作用域，跨恢复尝试复用协商事实
        self.stack = AsyncExitStack()  # 本次尝试的处理器作用域，按打开逆序关闭
        self.attempts = ()  # 本次尝试的处理器对象，按声明顺序加工
        self.pending = []  # 已产生但尚未交付给宿主的本地通知
        self.send_started = False  # 宿主是否已发起真实发送，用于区分发送前中止
        self.response_seen = False  # 是否已看到远端身份或事件，作为真实响应证据
        self.request_ended = False  # 发送账是否已通知，保证每次尝试只记一次
        self.finalized = False  # 是否已分派流退出，组合链保证剩余收尾且不重放
        self.owns_owner = False  # 是否由本对象负责关闭逻辑调用作用域
        self.final_events = ()  # 终态或暂停时处理器释放、待交付的尾部事件
        self.result = None  # 可信终态结果，仅 terminal 填充
        self.remote_run_id = owner.context.identity.remote_run_id  # 当前远端运行标识

    @property
    def resume_state(self):
        """只把按注册键收集的私有接续数据交给内部暂停信号。"""
        return dict(self.saved_reply_state)

    async def open(self, reason=None, *, delivered_text="", resume_state=None):
        """顺序创建本次尝试，准备失败时释放此前已打开的资源。"""
        context = self.owner.context
        reason = reason or ("recovery" if self.owner.attempt_count else "initial")
        self.owner.attempt_count += 1
        self.call = CallIdentity(
            context.identity, context.logical_call_id, str(uuid4()),
            context.continuation, reason,
        )
        self.stack = AsyncExitStack()
        self.attempts = ()
        self.reply_attempts = ()
        self.reply_failed = False
        self.saved_reply_state = {}
        self.last_identity = self.call.run
        # 每次真实尝试独立重置发送、响应、记账与收口事实。
        self.send_started = self.response_seen = self.request_ended = False
        self.finalized = False
        self.final_events = ()
        self.result = None
        self.remote_run_id = context.identity.remote_run_id
        try:
            attempts = await self.stack.enter_async_context(
                open_attempts(self.owner.processors, self.call),
            )
            self.attempts = tuple(attempts.values())
            self.reply_attempts = tuple(attempts.items())
            # 经全部处理器封装后的实际发送文本，协议封装后不允许再被改写。
            self.instruction = await prepare_instruction(self.attempts, context.instruction)
            _, content, _ = await filter_reply_chain(
                self.reply_attempts, ReplyStart(delivered_text),
                identity=self.call.run, resume_state=resume_state,
            )
            # 续跑恢复的安全初值，仍未交付的尾部由本次尝试的处理器持有。
            self.initial_accumulated_content = content
        except BaseException as error:
            try:
                await self.finish("exception", exc=error)
            finally:
                await self.close(error)
            raise
        return self

    async def on_background_fallback(self):
        """明确拒绝后台模式后结束旧尝试，再为真实重发创建新身份。"""
        error = WorkerRetry("background_rejected")
        self.pending.extend(await self.finish("exception", exc=error))
        await self.close(error)
        await self.open("background_rejected")

    async def note_remote_run_id(self, remote_run_id):
        """先记录可信接受事实，通知不得改变宿主掌握的远端身份。"""
        self.response_seen = True
        self.remote_run_id = remote_run_id
        for attempt in self.attempts:
            await attempt.on_remote_run_id(remote_run_id)

    def observe(self, observation):
        """把交付前事实交给各尝试只读观察；观察失败只告警，不影响交付。"""
        for attempt in self.attempts:
            try:
                attempt.observe(observation)
            except Exception as exc:
                log_warning(f"员工事件观察失败：{type(attempt).__name__} {type(exc).__name__}")

    async def mask_trace_input(self, instruction):
        """实际发送文本和观测文本使用不同的加工入口。"""
        return await project_trace_input(self.attempts, instruction)

    async def aprocess_event(self, event, event_name, *, identity):
        """整理候选正文，遮盖输入副本，再按顺序交付原事件及补放正文。"""
        self.response_seen = True
        if not self.attempts:
            return (event,)
        ownership = replace(
            self.call.run, remote_run_id=identity.run_id, agent_id=identity.agent_id,
        )
        self.last_identity = ownership
        try:
            value = getattr(event, "additional_input", None)
            if value is not None:
                masked = await _mask_input_copy(value, self.mask_trace_input)
                if masked != value:
                    event.additional_input = masked
        except Exception as error:
            log_warning(f"员工事件输入副本遮盖失败：{type(error).__name__}", exc_info=False)
        try:
            released = ()
            item = _reply_item(event, event_name, ownership)
            if item is not None:
                released, text, _ = await filter_reply_chain(
                    self.reply_attempts, item, identity=ownership,
                )
                if isinstance(item, ReplyText) and text != item.text:
                    event.content = text
        except BaseException:
            self.reply_failed = True
            raise
        event._extension_original_run_id = identity.run_id
        event.run_id = identity.run_id or getattr(event, "run_id", None)
        return (*self._released_events(released, ownership), event)

    def _released_events(self, released, identity):
        """补放正文使用当前远端身份兜底，展示员工标识沿用实际派发目标。"""
        events = []
        for text in released:
            event = RunContentEvent(
                content=text, run_id=identity.remote_run_id or self.remote_run_id,
                agent_id=self.call.run.agent_id or "",
            )
            event._extension_original_run_id = identity.remote_run_id
            events.append(event)
        return tuple(events)

    async def _finalize(self, item: ReplyPause | ReplyEnd):
        """只分派一次流退出，失败后的剩余清理由组合链完成，不重放副作用。"""
        if self.finalized:
            return
        self.finalized = True
        if self.reply_failed:
            item = ReplyEnd("closed")
        identity = self.last_identity if isinstance(item, ReplyPause) else self.call.run
        try:
            released, _, saved = await filter_reply_chain(
                self.reply_attempts, item, identity=identity,
            )
        except Exception as error:
            # 插件逐项失败时原异常仍在传播，清理失败只告警，避免覆盖原因；取消照常传播。
            if not self.reply_failed:
                raise
            log_warning(f"员工尝试退出收尾失败：{type(error).__name__}", exc_info=False)
            return
        self.saved_reply_state = saved
        self.final_events = self._released_events(released, identity)
        if isinstance(item, ReplyEnd):
            self.result = item.result

    async def afinalize_pause(self):
        """按暂停事实收口员工处理器，不生成终态结果。"""
        await self._finalize(ReplyPause())

    async def afinalize_terminal(self, terminal):
        """先通知可信退出状态并收集尾部，最终输出待所有尾部交付后固定。"""
        if terminal.status != "completed" and not (
            terminal.status == "error" and terminal.last_event is not None
        ):
            await self.afinalize_interrupted(
                asyncio.CancelledError() if terminal.status == "cancelled" else None,
            )
            return
        result = RunResult(
            replace(self.call.run, remote_run_id=terminal.remote_run_id),
            TerminalStatus(terminal.status),
        )
        await self._finalize(ReplyEnd("terminal", result=result))

    def take_final_events(self):
        """取走已经经过下游处理的最终尾部，关闭阶段不再生成交付。"""
        events, self.final_events = self.final_events, ()
        return events

    def settle_output(self, terminal):
        """优先采用加工后的完成快照，不能用流式累计冒充权威完成稿。"""
        if self.result is not None:
            output = getattr(terminal.last_event, "content", None)
            if output is None:
                output = terminal.accumulated_content
            if hasattr(output, "model_dump"):
                output = output.model_dump(mode="json")
            self.result = replace(self.result, output=output, has_output=True)

    async def afinalize_interrupted(self, error=None):
        """异常或本地关闭只做退出清理，不伪造远端终态。"""
        await self._finalize(ReplyEnd(
            "cancelled" if isinstance(error, asyncio.CancelledError) else "exception",
            error=Failure(type(error).__name__, details={
                "status_code": getattr(error, "status_code", None),
            }) if error else None,
        ))

    def take_events(self):
        """取走已经提交的本地通知，明确标记其来源。"""
        events, self.pending = self.pending, []
        for attempt in self.attempts:
            events.extend(attempt.take_notifications())
        return notifications(events)

    async def finish(self, exit_kind, *, exc=None):
        """仅通知一次请求记账并取走通知；流收尾和资源释放由独立入口负责。"""
        if not self.request_ended:
            self.request_ended = True
            await notify_request_end(self.attempts, RequestOutcome(
                call=self.call, send_started=self.send_started,
                response_seen=self.response_seen,
                output=self.result.output if self.result else None,
                has_output=self.result is not None,
                error=Failure(type(exc).__name__, details={
                    "status_code": getattr(exc, "status_code", None),
                }) if exc else (
                    Failure("not_sent") if not self.send_started else None
                ),
            ))
        return self.take_events()

    async def close(self, error=None):
        """所有退出路径逆序关闭尝试，包括部分准备失败和生成器提前关闭。"""
        try:
            if not isinstance(error, WorkerRetry):
                try:
                    await self._finalize(ReplyEnd(
                        "cancelled" if isinstance(error, asyncio.CancelledError) else "closed",
                    ))
                except Exception as failure:
                    log_warning(f"员工尝试退出收尾失败：{type(failure).__name__}", exc_info=False)
        finally:
            try:
                await self.stack.__aexit__(
                    type(error) if error is not None else None, error,
                    error.__traceback__ if error is not None else None,
                )
            finally:
                if self.owns_owner and not isinstance(error, WorkerRetry):
                    await self.owner.close(error)
