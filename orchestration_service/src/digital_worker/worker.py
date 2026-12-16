# coding=utf-8
"""数字员工远程执行对象。

``DigitalWorker`` 持有一个数字员工的只读配置，对外提供执行与取消两个操作：

- ``arun``：组织完整执行链——共同输入准备、有效超时解析、受控重试、skills 技术预检、
  目标类型解析、首次运行与事件消费；暂停时发布 HITL、等待用户响应并多轮续跑；
- ``cancel_run``：已拿到远端 run ID 时解析取消地址，await 一次短超时通知并返回是否成功。

设计要点：

- 使用普通 class，不继承 agno ``Agent``。底层运行体可能是 RemoteAgent / RemoteTeam /
  RemoteWorkflow，这里只借用对象式调用方式，不接管本地 Agent 的模型、记忆与工具配置。
- 实例只持有员工配置，不持有活动运行状态。输入、会话关联、重试、暂停目标与终态都留在
  本次调用及其所属模块（streaming / stream_observers / hitl.flow）中，因此同一实例允许
  并发调用。构造函数不发起网络请求、不获取密钥；配置变化时重新构造实例。
"""

from __future__ import annotations

from contextlib import aclosing
from sys import exception
from typing import TYPE_CHECKING, Any, AsyncIterator, Literal

import httpx
from agno.utils.log import log_debug, log_warning

from digital_worker.cancel import notify_remote_cancel_from_fields
from digital_worker.hitl.flow import handle_remote_hitl
from digital_worker.hitl.registry import get_hitl_registry
from extensions.worker_runtime import WorkerCall, is_notification
from digital_worker.recovery import ErrorKind, with_recovery
from digital_worker.request_context import (
    filter_remote_arun_kwargs,
    prepare_execution_input,
    resolve_remote_auth_token,
)
from digital_worker.resolver import (
    build_remote_runnable,
    resolve_execution_timeout,
    resolve_remote_target,
)
from digital_worker.streaming import stream_remote_run
from digital_worker.types import (
    DigitalWorkerEvent,
    DigitalWorkerPauseSignal,
    DigitalWorkerTerminalState,
)
from schema.agent_info import AgentInfo

if TYPE_CHECKING:
    from sandbox.cloud_agent_sandbox import CloudAgentSandbox


# 云端数字员工执行前沙箱预检：惰性单例，避免每次执行重建 SandboxClient。
_sandbox_wrapper: CloudAgentSandbox | None = None


class DigitalWorker:
    """一个数字员工的远程执行对象。

    实例只按只读约定使用传入的 ``AgentInfo``，不持有活动运行状态，因此同一实例可以
    并发执行多个任务；员工配置变化时重新构造实例，不提供更新配置或重置运行的方法。

    Args:
        agent_info: 数字员工配置，提供 endpoint / need_auth / worker_type 等。
    """

    def __init__(self, agent_info: AgentInfo) -> None:
        self._agent_info = agent_info

    @property
    def id(self) -> str:
        """数字员工 ID。"""
        return self._agent_info.agent_id

    @property
    def name(self) -> str:
        """数字员工名称。"""
        return self._agent_info.name

    async def arun(
        self,
        instruction: str,
        *,
        step_id: str,
        run_session_id: str | None,
        user_id: str | None,
        session_state: dict[str, Any] | None = None,
        parent_run_id: str | None = None,
        workflow_run_id: str | None = None,
        timeout: float | httpx.Timeout | None = None,
        remote_options: dict[str, Any] | None = None,
        entry: Literal["direct", "orchestration"] | None = None,
        followup_step: bool = False,
    ) -> AsyncIterator[DigitalWorkerEvent | DigitalWorkerTerminalState]:
        """执行数字员工，暂停时等待用户响应并续跑直到终态。

        本方法是完整执行入口：调用方只需准备业务输入与关联信息，消费事件并把终态映射
        为自己的业务结果，不再自行组合预检、目标类型解析、恢复重试或 HITL 等待。

        Args:
            instruction: 本次执行指令，由调用方准备好业务上下文。
            step_id: 事件归属标识，用于改写事件 run_id。
            run_session_id: 实际传给远端的会话 ID，由适配层按直连或编排关系确定。
            user_id: 调用者用户 ID，首次运行写入 JWT ``sub``。
            session_state: 调用方活字典；出站时才投影过滤，回写必须落在原字典上。
            parent_run_id: 父级运行 ID，用于父子取消关联与重试间取消感知。
            workflow_run_id: 顶层工作流 run ID，用于事件归属与 HITL 关联；未提供时
                回退会话态中的 ``_workflow_run_id`` / ``_parent_run_id``。**记忆归属
                只认本参数显式给出的本轮可信 root**，不回退会话态旧值。
            timeout: 本次执行超时；``None`` 时按会话读超时、全局默认依次回退。
            remote_options: 多模态输入等远端扩展参数，仅接受既有远端参数白名单，
                不得覆盖执行关联、鉴权与回调等内部参数。
            entry: 调用点确认的入口（直连或编排）；只交给本地扩展，不进入远端参数。
            followup_step: 本次是否为系统合成的追加步骤。

        Yields:
            ``DigitalWorkerEvent``：远端框架事件与 HITL 请求、心跳、恢复事件；
            ``DigitalWorkerTerminalState``：执行完成时恰好一次。
            ``DigitalWorkerPauseSignal`` 是内部阶段信号，不向调用方产出。外部取消与
            异常退出不保证仍有终态；``CancelledError`` 继续传播。
        """
        # 共同输入准备与有效超时在重试之外解析一次：重试只重建执行尝试，不重复改写
        # 调用方的会话活字典。
        prepare_execution_input(session_state)
        effective_timeout = resolve_execution_timeout(timeout, session_state)
        run_options = filter_remote_arun_kwargs(remote_options or {})

        # 记忆归属只认调用点显式传入的本轮可信 root；旧 state 回退只服务事件归属，
        # 不能替代新链的可信记忆归属（design D1）。缺少可信值时无记忆继续。
        trusted_workflow_run_id = workflow_run_id or ""

        # 兼容未显式传 workflow_run_id 的旧路径（例如工具层透传 run_context.session_state）。
        if not workflow_run_id and session_state:
            workflow_run_id = session_state.get("_workflow_run_id") or session_state.get(
                "_parent_run_id"
            )

        # 逻辑处理器在恢复重试之外持有，插件自行保存跨尝试的协商事实。
        worker_call = WorkerCall()

        # 恢复层看到任何 yield 都会认为远端已开始输出；记忆失败/未知通知属本地事实，
        # 不能因此禁止本可恢复的连接错误重试。先并入调用局部缓冲，到安全交付点
        # （首个真实事件前或恢复最终退出时）再由本方法发布。
        pending_notifications: list[DigitalWorkerEvent] = []

        def _drain_notifications() -> list[DigitalWorkerEvent]:
            events = list(pending_notifications)
            pending_notifications.clear()
            return events

        async def _attempt() -> AsyncIterator[
            DigitalWorkerEvent | DigitalWorkerPauseSignal | DigitalWorkerTerminalState
        ]:
            """每次重试重新准备配置、解析目标并驱动首次运行，产出事件或终态。"""
            agent_info = await self._prepare_execution_agent_info()
            if isinstance(agent_info, DigitalWorkerTerminalState):
                yield agent_info
                return

            target = await resolve_remote_target(agent_info)
            if target is None:
                yield DigitalWorkerTerminalState(
                    status="error",
                    error_kind=ErrorKind.CONFIG_ERROR.value,
                    error_message=(
                        f"DIGITAL_WORKER_TARGET_UNRESOLVED: 数字员工 {agent_info.agent_id} "
                        f"的 endpoint {agent_info.endpoint} 未声明远端类型"
                        "（应形如 {base_url}/{agents|teams|workflows}/{id}），"
                        "且 GET endpoint 未能从响应中确定类型；"
                        "请检查站点下发的 agent_url 或远端 AgentOS 配置"
                    ),
                )
                return

            runnable = build_remote_runnable(target, timeout=effective_timeout)
            async with aclosing(stream_remote_run(
                step_id=step_id,
                agent_info=agent_info,
                instruction=instruction,
                runnable=runnable,
                run_session_id=run_session_id,
                user_id=user_id,
                session_state=session_state,
                parent_run_id=parent_run_id,
                workflow_run_id=workflow_run_id,
                is_workflow_cancelled=get_hitl_registry().is_workflow_cancelled,
                entry=entry,
                followup_step=followup_step,
                worker_call=worker_call,
                trusted_workflow_run_id=trusted_workflow_run_id,
                **run_options,
            )) as stream:
                async for item in stream:
                    if is_notification(item):
                        # 本地记忆通知不是远端已开始执行的证据，交给外层缓冲发布。
                        pending_notifications.append(item)
                        continue
                    yield item

        # 恢复只包围首次运行。暂停信号即确认运行已启动，即使此前没有普通事件，
        # 后续 HITL 发布、回填或续跑失败也不得重启远端。
        paused_signal = None
        try:
            async with aclosing(
                with_recovery(_attempt, parent_run_id=parent_run_id)
            ) as stream:
                async for item in stream:
                    for notification in _drain_notifications():
                        yield notification
                    if isinstance(item, DigitalWorkerPauseSignal):
                        paused_signal = item
                        break
                    yield item
        except BaseException as exc:
            # 恢复最终退出（不可恢复错误 / 重试耗尽）后再交付已持久通知；
            # GeneratorExit 期间不能再 yield。
            if not isinstance(exc, GeneratorExit):
                for notification in _drain_notifications():
                    yield notification
            raise
        finally:
            await worker_call.close(exception())
        for notification in _drain_notifications():
            yield notification
        if paused_signal is not None:
            # 先关闭本轮事件消费，再等待用户响应，避免跨轮持有连接。
            async with aclosing(handle_remote_hitl(
                step_id=step_id,
                agent_info=self._agent_info,
                paused_signal=paused_signal,
                continue_session_id=run_session_id,
                user_id=user_id,
                parent_run_id=parent_run_id,
                workflow_run_id=workflow_run_id,
                # 记忆归属与 HITL/取消关联分离：只复用首跑冻结的可信 root。
                trusted_workflow_run_id=trusted_workflow_run_id,
                session_state=session_state,
            )) as stream:
                async for item in stream:
                    yield item

    async def cancel_run(
        self,
        *,
        remote_run_id: str,
        session_id: str | None = None,
    ) -> bool:
        """通知远端取消一次已定位的运行，返回远端是否接受。

        取消地址由本实例持有的员工配置解析，与 ``arun`` 使用同一套 endpoint 解析
        规则（含探测缓存），调用方不需要再传远端目标。远端 run ID 只存在于本次运行
        的事件中、实例不持有运行态，仍由调用方传入。

        鉴权只对 ``need_auth=True`` 的员工准备：在协程内解密签名密钥并签发服务令牌，
        调用方不需要预先获取或传入 ``auth_token``；无鉴权员工不触碰签名密钥。返回
        True 只表示远端接受了取消通知，不表示运行已经进入 cancelled；需要不阻塞本地
        退出时由调用方自行 ``asyncio.create_task``。

        Args:
            remote_run_id: 真实远端运行 ID；Workflow 使用外层 workflow run ID。
            session_id: 远端运行的会话 ID，按既有取消 query 契约透传。

        Returns:
            bool: 远端返回 2xx 时为 True；缺少 run ID、端点无法解析、鉴权或请求失败
            时均为 False（失败只记日志，不抛异常）。
        """
        agent_info = self._agent_info
        if not remote_run_id:
            log_debug(
                f"digital_worker.cancel_run.skip reason=missing_remote_run_id "
                f"agent_id={agent_info.agent_id}"
            )
            return False
        try:
            target = await resolve_remote_target(agent_info)
            if target is None:
                log_warning(
                    f"digital_worker.cancel_run.unresolved_target "
                    f"agent_id={agent_info.agent_id} endpoint={agent_info.endpoint}"
                )
                return False
            auth_token = None
            if agent_info.need_auth:
                # 取消使用服务令牌口径（不带 sub），与既有 cancel 路径一致。
                auth_token = await resolve_remote_auth_token(agent_info)
            return await notify_remote_cancel_from_fields(
                endpoint=target.base_url,
                kind=target.kind,
                remote_id=target.remote_id,
                remote_run_id=remote_run_id,
                auth_token=auth_token,
                session_id=session_id,
            )
        except Exception as exc:  # noqa: BLE001 - 取消通知失败只记日志并返回 False
            log_warning(
                f"digital_worker.cancel_run.failed "
                f"agent_id={agent_info.agent_id} remote_run_id={remote_run_id} "
                f"error={exc}"
            )
            return False

    async def _prepare_execution_agent_info(
        self,
    ) -> AgentInfo | DigitalWorkerTerminalState:
        """执行 skill 沙箱预检，返回本次配置或不可用终态。

        非 skill 员工或缺少 ``sandbox_id`` 时跳过预检。进程死亡时预置恢复一次，
        新 endpoint 只写入本次配置副本，不修改实例持有的共享配置。

        Returns:
            本次有效配置；预检不可用或异常时返回错误终态。
        """
        agent_info = self._agent_info
        sandbox_id = agent_info.sandbox_id or ""
        if agent_info.worker_type != "skills":
            return agent_info

        global _sandbox_wrapper
        try:
            from sandbox.availability import get_skill_worker_availability

            availability = get_skill_worker_availability()
            availability.require_enabled()
            if not sandbox_id:
                return agent_info
            if _sandbox_wrapper is None:
                # 延迟导入：沙箱只服务云端数字员工（占少数），其余执行
                # 路径不必承担 sandbox / opensandbox 依赖的导入开销。
                from sandbox.cloud_agent_sandbox import CloudAgentSandbox

                _sandbox_wrapper = CloudAgentSandbox()
            ok, reason, agent_url = await _sandbox_wrapper.ensure_available(
                sandbox_id=sandbox_id,
                digital_worker_id=agent_info.agent_id,
                skills=agent_info.skills,
                cli=agent_info.cli,
            )
        except Exception as exc:  # noqa: BLE001 - 预检基础设施异常按不可用兜底
            ok, reason, agent_url = False, f"沙箱可用性检查异常: {exc}", None

        if not ok:
            return DigitalWorkerTerminalState(
                status="error",
                error_kind=ErrorKind.UNAVAILABLE.value,
                error_message=(
                    f"DIGITAL_WORKER_UNAVAILABLE: 数字员工 {agent_info.agent_id} {reason}"
                ),
            )
        if agent_url and agent_url != agent_info.endpoint:
            return agent_info.model_copy(update={"endpoint": agent_url})
        return agent_info
