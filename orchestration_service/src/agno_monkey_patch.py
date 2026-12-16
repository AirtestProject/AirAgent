# coding=utf-8
import json
from dataclasses import replace
from time import time
from typing import Any, Dict

from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.utils.log import logger

from utils.event_payload import event_to_dict


def _set_redis_cancellation_manager(redis_url: str) -> None:
    """用 RedisRunCancellationManager 替换 agno 全局 cancellation_manager。

    **当前刻意未被调用**（项目为单 pod 部署时进程内取消管理已够用）：保留为将来启用
    跨进程取消的入口，启用时在 ``full_app`` 构造 ``AgentOS`` 之前调用即可，参数取
    ``get_active_config().event_buffer_redis_url``（与事件缓冲同源 URL）。client 与事件
    缓冲独立连接池，避免与 XADD/XREAD BLOCK 等高频/阻塞调用共池争用；创建失败仅
    warning 降级回进程内内存实现（单 pod 仍可用）。

    Args:
        redis_url: 与事件缓冲相同的 Redis 连接 URL。
    """
    try:
        from agno.run import set_cancellation_manager
        from agno.run.cancellation_management import RedisRunCancellationManager
        from utils.redis_client import (
            create_async_redis_client,
            create_sync_redis_client,
        )

        # decode_responses=False：与 event_buffer client 风格一致，is_cancelled
        # 源码已兼容 bytes 返回值。sync client 服务 /cancel 的 cancel_run 同步链路，
        # async client 服务 background stream 的 aregister_run / acleanup_run 等异步
        # 链路（workflow._arun_background_stream 启动即 await aregister_run，缺
        # async client 会直接抛 RuntimeError 终止 run）。两者由工厂新建独立实例，
        # 与 event_buffer 的 XADD/XREAD BLOCK 阻塞调用分池，避免争用。
        sync_client = create_sync_redis_client(redis_url)
        async_client = create_async_redis_client(redis_url)
        if sync_client is None or async_client is None:
            # 工厂仅在未配置 URL 时返回 None；此处不该发生，保持进程内实现兜底。
            logger.warning(
                "Redis cancellation manager 缺少有效 redis_url，保持进程内实现"
            )
            return
        # 不再需要在本层包 fail-open：agno 3.x 的 RedisRunCancellationManager 已把
        # is_cancelled / ais_cancelled / aregister_run / acleanup_run 及其 member 变体
        # 全部实现为 fail-open（每个方法内部 ``except Exception`` + 降级告警）。
        # 注意上游用 ``except Exception`` 比早先本层的 ``except RedisError`` 更宽，
        # 重新包一层反而会把上游现在能吞掉的故障重新抛出去。
        set_cancellation_manager(
            RedisRunCancellationManager(
                redis_client=sync_client,
                async_redis_client=async_client,
            )
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Failed to set Redis cancellation manager, keeping in-memory: %s", exc
        )


def _patch_agno_workflow_run_output_from_dict() -> None:
    """修复 WorkflowRunOutput.from_dict 反序列化后 status 退化为 str 的问题。

    避免 SSE/WS 重连回放时，发生 'str' object has no attribute 'value' 的错误。
    agno 2.6.1 中 from_dict 未将 status 字符串转为 RunStatus 枚举。
    """
    if getattr(WorkflowRunOutput, "_status_patch_applied", False):
        return

    original_from_dict = WorkflowRunOutput.from_dict.__func__

    def patched_from_dict(cls, data: Dict[str, Any], _depth: int = 0) -> "WorkflowRunOutput":
        payload = dict(data)

        status = payload.get("status")
        if isinstance(status, str):
            normalized = status.strip()
            if normalized:
                try:
                    payload["status"] = RunStatus(normalized)
                except ValueError:
                    try:
                        payload["status"] = RunStatus(normalized.upper())
                    except ValueError:
                        # 历史脏数据保持原样，避免把单条坏数据放大成整个 session 反序列化失败
                        pass

        from workflow.custom_event_restore import (
            restore_session_run_triggered_event,
        )

        return restore_session_run_triggered_event(
            original_from_dict(cls, payload, _depth=_depth)
        )

    WorkflowRunOutput.from_dict = classmethod(patched_from_dict)
    WorkflowRunOutput._status_patch_applied = True


def _patch_agno_base_run_output_event_from_dict() -> None:
    """修复 ToolExecution.from_dict 收到 JSON 字符串导致 AttributeError 的问题。

    远端 AgentOS 在某些模型（如 Claude）下，tool 字段可能被双重 JSON 编码，
    导致 ``BaseRunOutputEvent.from_dict`` 在反序列化 SSE / DB / Buffer 事件时
    ``ToolExecution.from_dict(tool)`` 收到 ``str`` 而非 ``dict``，抛出
    ``AttributeError: 'str' object has no attribute 'get'`` 中断事件流。

    本 patch 在 ``from_dict`` 中增加防御性处理：若 ``tool`` / ``tools`` 元素
    是 ``str``，先 ``json.loads`` 还原为 ``dict`` 再交给 ``ToolExecution.from_dict``。
    无法还原的则丢弃该 tool 字段（降级为丢失该条事件信息，不中断流）。
    """
    from agno.run.base import BaseRunOutputEvent

    if getattr(BaseRunOutputEvent, "_tool_str_patch_applied", False):
        return

    _original_from_dict = BaseRunOutputEvent.from_dict.__func__

    @classmethod  # type: ignore[misc]
    def patched_from_dict(cls, data: Dict[str, Any]):
        tool = data.pop("tool", None)
        if tool:
            if isinstance(tool, str):
                try:
                    tool = json.loads(tool)
                except (json.JSONDecodeError, TypeError):
                    logger.warning(
                        "tool 字段为不可解析的 str，已丢弃: %.200s", tool
                    )
                    tool = None
            if tool is not None and isinstance(tool, dict):
                # 还原为 dict 后放回 data，让 _original_from_dict 走标准
                # ToolExecution.from_dict(dict) 路径完成反序列化
                data["tool"] = tool

        tools = data.pop("tools", None)
        if tools:
            normalized: list = []
            for t in tools:
                if isinstance(t, str):
                    try:
                        t = json.loads(t)
                    except (json.JSONDecodeError, TypeError):
                        logger.warning(
                            "tools 元素为不可解析的 str，已丢弃: %.200s", t
                        )
                        continue
                if isinstance(t, dict):
                    normalized.append(t)
            if normalized:
                data["tools"] = normalized

        return _original_from_dict(cls, data)

    BaseRunOutputEvent.from_dict = patched_from_dict
    BaseRunOutputEvent._tool_str_patch_applied = True


def _patch_agno_run_output_event_from_dict() -> None:
    """兜底未知 event 类型，并给通用 CustomEvent 留底原始事件载荷。

    agno 原生 ``run_output_event_from_dict`` 遇到不在
    ``RUN_EVENT_TYPE_REGISTRY`` 中的 ``event`` 值会 ``raise ValueError``。
    该异常在 SSE 客户端路径（``_parse_sse_events`` 仅捕获 ``ValueError`` 后
    ``continue``）能被吞掉，但在 ``RunOutput.from_dict`` 批量反序列化路径
    （``agno/run/agent.py``、``run/workflow.py``、``run/team.py`` 的事件循环
    无 try-catch）会直接中断整个 ``from_dict``，导致非流式接口硬失败。

    本 patch 在原生逻辑外层包一层：``event`` 类型未知时不再抛异常，而是
    记一条 warning，把原始 ``event`` 值挪到 ``custom_event`` 字段，其余字段
    原样保留，构造一个标准 ``CustomEvent``（``event="CustomEvent"``）返回。

    设计要点：
    - ``event`` 强制为 ``"CustomEvent"``：符合 agno CustomEvent 字段约定，
      下游再次 ``run_output_event_from_dict`` 时命中注册表，幂等安全；
    - 原始未知类型名挪到 ``custom_event``：不丢失类型信息，便于排查；
    - 其余字段原样透传：``CustomEvent.__init__(**kwargs)`` 用 ``setattr``
      承载任意字段，与项目 ``schema/task_events.py`` 中 CustomEvent 子类
      的使用方式一致；
    - ``custom_event`` 字段名冲突时优先用原始 ``event`` 值覆盖，因为该值
      才是本次降级的根因，留档价值高于原 ``custom_event``（极少同时存在）。
    - **通用 ``CustomEvent`` 额外留底原始 dict**（``_stored_event_dict``）：
      数据库读回的事件只会是通用 ``CustomEvent``，其 ``to_dict()`` 基于
      ``dataclasses.asdict``、会丢掉业务字段；DB 回放（``workflow.event_replay``）
      依赖该快照给出无损载荷。

    替换范围：``run_output_event_from_dict`` 是模块级函数，顶层
    ``from ... import`` 会把名字绑定到各调用模块的命名空间，仅替换
    ``agno.run.agent`` 模块属性无法影响已绑定的本地引用。因此除了替换定义模块的
    属性外，还需逐一重绑 agno 框架内 4 处本地引用（``run.agent`` / ``run.team`` /
    ``run.workflow`` / ``client.os``）以及项目 ``redis_event_buffer`` 的引用。
    """
    import agno.run.agent as run_agent_module
    from agno.run.agent import CustomEvent

    if getattr(run_agent_module, "_unknown_event_fallback_applied", False):
        return

    _original = run_agent_module.run_output_event_from_dict

    def patched_run_output_event_from_dict(data: Dict[str, Any]):
        """与原生签名一致的兜底工厂：未知 event 类型降级，通用 CustomEvent 留底原始载荷。

        除降级外还承担一项职责：给 ``event == "CustomEvent"`` 的对象挂一份**原始 dict**
        快照（``_stored_event_dict``）。agno 从数据库读回时只会把它反序列化成通用
        ``CustomEvent``，而该类的 ``to_dict()`` 基于 ``dataclasses.asdict``，仅输出
        dataclass 声明字段——``custom_event`` / ``payload`` / ``hitl_id`` / ``plan_id``
        等业务字段全部丢失，断线重连的 DB 回放（``workflow.event_replay``）只能拿到
        半条事件。快照必须在调用原生 ``from_dict`` **之前**做：原生实现会原地 pop /
        替换 ``tools``、``metrics`` 等字段。
        """
        event_type = data.get("event", "")
        custom_event = data.get("custom_event") if event_type == "CustomEvent" else None
        if custom_event == "SessionRunTriggered":
            # Workflow 的 CustomEvent 会被 Agno 优先路由到 Agent 事件工厂；
            # 该事件的 run_input 是普通字符串，通用 from_dict 会把它误当 RunInput
            # 解析而失败，必须由子类自己的 from_dict 接管。
            from schema.workflow_events import SessionRunTriggeredEvent

            return SessionRunTriggeredEvent.from_dict(dict(data))
        if custom_event == "WorkflowCheckpointCreated":
            # 显式恢复 dataclass，保证历史 run 再序列化时不会丢动态字段。
            from schema.workflow_events import WorkflowCheckpointCreatedEvent

            return WorkflowCheckpointCreatedEvent.from_dict(dict(data))

        # 仅通用自定义事件需要快照：其它事件类型的字段都声明在 dataclass 上，to_dict 无损。
        stored_payload = dict(data) if event_type == "CustomEvent" else None

        # 先尝试原生路径：已知类型直接走标准反序列化，行为零变化。
        try:
            event = _original(data)
        except ValueError as exc:
            # 原生仅在 event_type 查不到注册项时抛 "Unknown event type: <t>"。
            # 其它来源的 ValueError（如 from_dict 内部）消息不同，原样抛出
            # 不做降级，避免掩盖真实的数据畸形问题。
            #
            # 注意：team_run_output_event_from_dict / workflow_run_output_event_from_dict
            # 各自有独立的未知类型抛错逻辑（前缀为 "Unknown team/workflow event type"），
            # 不在本 patch 覆盖范围内——按设计仅 patch agent 工厂。
            if not str(exc).startswith("Unknown event type"):
                raise

            # 到此说明是未知 event 类型，降级为 CustomEvent。
            logger.warning(
                "Unknown agno event type %r, falling back to CustomEvent: %.500s",
                event_type,
                data,
            )
            payload = dict(data)
            # 原始未知类型名挪到 custom_event 留档；event 强制为 CustomEvent。
            payload.pop("event", None)
            if "custom_event" in payload:
                # 极少同时存在；用原始 event 类型覆盖，保留降级根因信息。
                payload["custom_event"] = event_type or payload["custom_event"]
            else:
                payload["custom_event"] = event_type
            # agno 的 CustomEvent.__init__ 被重写为 **kwargs + setattr，不调用
            # super().__init__()，因此 dataclass 声明的 created_at default_factory
            # 不会执行。源数据缺 created_at 时，实例上该属性不存在，下游
            # to_dict()/to_json() 里的 dataclasses.asdict 对声明字段做 getattr
            # 会抛 AttributeError，导致 SSE 格式化、Redis 写入、session 落库
            # 全链路失败。此处按 agno 默认工厂语义（int(time())）补齐。
            payload.setdefault("created_at", int(time()))
            event = CustomEvent(**payload)

        if stored_payload is not None:
            # 私有属性：不进 asdict()/to_dict()，对现有消费方零影响，仅供回放读取。
            event._stored_event_dict = stored_payload  # type: ignore[attr-defined]
        return event

    # 1) 替换原始模块属性（覆盖函数内延迟 import 的查找路径）。
    run_agent_module.run_output_event_from_dict = patched_run_output_event_from_dict
    run_agent_module._unknown_event_fallback_applied = True

    # 2) 替换各调用模块顶层 ``from ... import`` 绑定的本地引用。
    import agno.run.team as run_team_module
    import agno.run.workflow as run_workflow_module
    import agno.client.os as client_os_module
    run_team_module.run_output_event_from_dict = patched_run_output_event_from_dict  # type: ignore[attr-defined]
    run_workflow_module.run_output_event_from_dict = patched_run_output_event_from_dict  # type: ignore[attr-defined]
    client_os_module.run_output_event_from_dict = patched_run_output_event_from_dict  # type: ignore[attr-defined]

    # 3) 替换项目 redis_event_buffer 的本地引用（重连/回放核心路径）。
    try:
        import redis_event_buffer
        redis_event_buffer.run_output_event_from_dict = patched_run_output_event_from_dict  # type: ignore[attr-defined]
    except ImportError:
        # redis_event_buffer 是可选模块：缺失时不存在该本地引用，跳过即可。
        pass


def _patch_agno_workflow_event_to_dict_carry_event_index() -> None:
    """让 workflow 事件的 ``to_dict`` 带上 ``event_index``（补齐框架漏掉的注入）。

    背景：``_EventIndexCarrier``（``agno/run/base.py:47-71``）的设计是
    ``to_dict`` / ``from_dict`` 都**显式**携带 ``event_index``（非 dataclass 字段，
    ``asdict`` 看不到）：``BaseRunOutputEvent.to_dict``（base.py:113-118）与
    ``from_dict``（base.py:361-362）各自补了一次。但 workflow 事件自己重写了
    ``to_dict``（``BaseWorkflowRunOutputEvent.to_dict``，``agno/run/workflow.py``），
    漏掉了这段注入，于是：

    - 事件**对象**上有真实序号（事件流 ``add_event`` 回填，本项目由
      ``redis_event_stream.RedisBufferEventStream.add_event`` 完成）；
    - 但 run 行落库时 ``event.to_dict()`` 把它丢了，DB 里的事件没有序号。

    后果：框架的 DB 回放（``agno.os.utils.stored_event_replay_dicts``）只能按列表
    位置重新编号。而序号在重试 / 续跑 / 跨 pod 接管后**并不连续**，按位置重编号会
    让重连客户端收到"已经消费过"的事件（框架源码注释里点名的正是这个坑）。

    ``from_dict`` 侧框架已经会还原，所以只补 to_dict 注入即可让 DB 往返保持序号。
    本 patch 只新增一个键，不改动其它字段；``format_sse_event_with_index`` 在
    SSE 路径上会以传入的实际序号覆写同名字段，语义不变。
    """
    from agno.run.workflow import BaseWorkflowRunOutputEvent

    if getattr(BaseWorkflowRunOutputEvent, "_event_index_to_dict_patched", False):
        return

    _original_to_dict = BaseWorkflowRunOutputEvent.to_dict

    def patched_to_dict(self) -> Dict[str, Any]:
        result = _original_to_dict(self)
        event_index = getattr(self, "event_index", None)
        if event_index is not None and isinstance(result, dict):
            result["event_index"] = event_index
        return result

    BaseWorkflowRunOutputEvent.to_dict = patched_to_dict  # type: ignore[method-assign]
    BaseWorkflowRunOutputEvent._event_index_to_dict_patched = True  # type: ignore[attr-defined]

def _patch_agno_workflow_metrics_from_dict() -> None:
    """修复 WorkflowMetrics.from_dict 反序列化时 data 缺少 steps 键导致 KeyError 的问题。

    数据库中部分历史 workflow run 的 metrics 字段可能只包含 duration 等部分字段，
    缺少 steps 键，导致 ``data["steps"]`` 抛出 KeyError，中断整个 session 反序列化。
    """
    from agno.workflow.types import WorkflowMetrics

    if getattr(WorkflowMetrics, "_steps_patch_applied", False):
        return

    original_from_dict = WorkflowMetrics.from_dict.__func__

    @classmethod  # type: ignore[misc]
    def patched_from_dict(cls, data: Dict[str, Any]) -> "WorkflowMetrics":
        if "steps" not in data:
            data = dict(data)
            data["steps"] = {}
        return original_from_dict(cls, data)

    WorkflowMetrics.from_dict = patched_from_dict
    WorkflowMetrics._steps_patch_applied = True

def _patched_sync_run_response_with_model_response():
    """ 修复 agno 流式路径下 checkpoint 覆盖 HITL paused tools 的 bug。

    根因：_sync_run_response_with_model_response 用流式路径中的空 tool_executions 列表，
    覆盖了 run_response.tools 中已标记的 paused 工具，导致 workflow HITL 丢失。
    """
    import agno.agent._run as _agno_run_mod  # noqa: E402

    def patched_sync_run_response_with_model_response(run_response, run_messages, model_response):
        if model_response.tool_executions:
            run_response.tools = list(model_response.tool_executions)
        run_response.messages = [m for m in run_messages.messages if m.add_to_agent_memory]

    _agno_run_mod._sync_run_response_with_model_response = patched_sync_run_response_with_model_response


def _patch_agno_checkpoint_capture() -> None:
    """在 Agno 原生 marker 持久化成功后追加 Workflow 语义 checkpoint。"""
    import agno.agent._response as response_module
    import agno.agent._run as run_module

    if getattr(run_module.acheckpoint_run, "_workflow_checkpoint_patched", False):
        return

    from db.agent_run_checkpoint import AgentRunCheckpoint
    from agno_agent_persist_patch import intermediate_checkpoint_persist
    from utils.workflow_checkpoint import (
        CHECKPOINT_SCHEMA_VERSION,
        capture_semantic_state,
        checkpoint_event_key,
        checkpoint_capture_scope,
        has_pending_hitl,
    )

    original_checkpoint = run_module.acheckpoint_run
    original_model_response_stream = response_module.ahandle_model_response_stream

    def _valid_scope(agent, run_response, run_context):
        scope = checkpoint_capture_scope.get()
        if scope is None or agent is not scope.main_agent:
            return None
        if agent.__class__.__name__ != "LoopOrchestrationAgent":
            return None
        if scope.step_name != "loop_execute":
            return None
        if not scope.agent_session_id.endswith(":loop"):
            return None
        if run_response.session_id != scope.agent_session_id:
            return None
        workflow_run_id = (getattr(run_context, "session_state", None) or {}).get(
            "_workflow_run_id"
        )
        if not workflow_run_id or workflow_run_id != scope.workflow_run_id:
            return None
        if scope.agent_run_id and run_response.run_id != scope.agent_run_id:
            return None
        if not all(
            (
                scope.workflow_id,
                scope.workflow_session_id,
                scope.workflow_run_id,
                run_response.run_id,
            )
        ):
            return None
        return scope

    async def _insert_frozen(scope, run_response, payload, message_index) -> bool:
        repository = scope.repository
        if repository is None or not getattr(repository, "ready", False):
            return False
        try:
            await repository.insert(
                AgentRunCheckpoint(
                    session_id=scope.agent_session_id,
                    run_id=str(run_response.run_id),
                    message_index=message_index,
                    workflow_id=scope.workflow_id,
                    workflow_session_id=scope.workflow_session_id,
                    workflow_run_id=scope.workflow_run_id,
                    schema_version=CHECKPOINT_SCHEMA_VERSION,
                    semantic_state=payload,
                )
            )
            return True
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Workflow checkpoint semantic row write failed run_id=%s index=%s: %s",
                run_response.run_id,
                message_index,
                exc,
            )
            return False

    def _queue_created_event(scope, run_response, message_index, marker) -> None:
        """将双写成功的 checkpoint 转换为可持久化 Workflow 时间线事件。"""
        key = checkpoint_event_key(str(run_response.run_id), message_index)
        if key in scope.emitted_checkpoint_keys:
            return
        scope.emitted_checkpoint_keys.add(key)

        from schema.workflow_events import WorkflowCheckpointCreatedEvent

        scope.pending_events.append(
            WorkflowCheckpointCreatedEvent(
                checkpoint_key=key,
                source_agent_session_id=scope.agent_session_id,
                source_agent_run_id=str(run_response.run_id),
                message_index=message_index,
                continue_from=message_index,
                checkpoint_status=getattr(marker, "checkpoint_status", None),
                created_at=(
                    getattr(marker, "checkpoint_created_at", None) or int(time())
                ),
                workflow_id=scope.workflow_id,
                session_id=scope.workflow_session_id,
                run_id=scope.workflow_run_id,
                step_id=scope.step_name,
            )
        )

    def _checkpoint_boundary(agent, run_response):
        """返回持久化消息坐标及 Agno 将要标记的 live 消息。"""
        messages = run_response.messages or []
        if not messages:
            return 0, None

        marker = messages[-1]
        if getattr(agent, "store_history_messages", False):
            return len(messages), marker

        # Agno 持久化 RunOutput 前会移除 from_history 消息；表坐标必须指向
        # 持久化 transcript，而不是包含历史上下文的模型请求消息列表。
        message_index = sum(
            not getattr(message, "from_history", False) for message in messages
        )
        return message_index, marker

    def _has_checkpoint_marker(marker) -> bool:
        """确认 Agno 原生 checkpoint 已写入预期的 live 消息。"""
        return marker is not None and getattr(marker, "checkpoint_status", None) is not None

    async def patched_checkpoint(agent, run_response, session, run_context=None):
        scope = _valid_scope(agent, run_response, run_context)
        # 与 scope 无关：决定本次落库能否只写 run 行（暂停态必须全量写 session 行）。
        pending_hitl = has_pending_hitl(run_response)
        payload = None
        message_index, marker = _checkpoint_boundary(agent, run_response)
        if scope is not None and not pending_hitl and message_index > 0:
            try:
                # 无计划（无 task_toolkit_state）时返回 None：跳过语义快照即可，
                # 不是失败；只有状态形状非法才由下面捕获告警。
                payload = capture_semantic_state(
                    getattr(run_context, "session_state", None)
                    or getattr(run_response, "session_state", None)
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Workflow checkpoint semantic projection failed run_id=%s: %s",
                    run_response.run_id,
                    exc,
                )

        # 原始异常必须保持 Agno 语义；附加快照不得抢先或替代 marker。
        # tool-batch 中间检查点只写 run 行（session 行留到暂停/终态全量写，见
        # ``agno_agent_persist_patch``）；pending HITL 时必须全量写，故不进入该上下文。
        if pending_hitl:
            await original_checkpoint(agent, run_response, session, run_context)
        else:
            with intermediate_checkpoint_persist():
                await original_checkpoint(agent, run_response, session, run_context)
        if (
            scope is not None
            and payload is not None
            and _has_checkpoint_marker(marker)
        ):
            if await _insert_frozen(scope, run_response, payload, message_index):
                _queue_created_event(scope, run_response, message_index, marker)

    patched_checkpoint._workflow_checkpoint_patched = True  # type: ignore[attr-defined]
    run_module.acheckpoint_run = patched_checkpoint

    async def patched_model_response_stream(
        agent,
        session,
        run_response,
        run_messages,
        *args,
        **kwargs,
    ):
        run_context = kwargs.get("run_context")
        scope = _valid_scope(agent, run_response, run_context)
        if scope is not None and scope.finalize_resolved_batch:
            # continue 已把完成的 tool message 写入局部 run_messages；模型请求前先同步。
            run_response.messages = [
                message
                for message in run_messages.messages
                if message.add_to_agent_memory
            ]
            if not has_pending_hitl(run_response):
                payload = None
                try:
                    # 同上：无可存语义状态（None）时跳过，不算投影失败。
                    payload = capture_semantic_state(
                        getattr(run_context, "session_state", None)
                        or getattr(run_response, "session_state", None)
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "Resolved HITL checkpoint projection failed run_id=%s: %s",
                        run_response.run_id,
                        exc,
                    )
                message_index, marker = _checkpoint_boundary(agent, run_response)
                # 先关闭一次性标志，避免原生 checkpoint callback 再次走 finalizer。
                checkpoint_capture_scope.set(
                    replace(scope, finalize_resolved_batch=False)
                )
                await original_checkpoint(agent, run_response, session, run_context)
                if (
                    payload is not None
                    and _has_checkpoint_marker(marker)
                ):
                    if await _insert_frozen(scope, run_response, payload, message_index):
                        _queue_created_event(scope, run_response, message_index, marker)

        async for event in original_model_response_stream(
            agent,
            session,
            run_response,
            run_messages,
            *args,
            **kwargs,
        ):
            yield event

    response_module.ahandle_model_response_stream = patched_model_response_stream


def _patch_user_feedback_question_to_dict_allow_free_text() -> None:
    """patch ``UserFeedbackQuestion.to_dict``，使所有 ask_user 的 feedback question
    序列化输出带 ``allow_free_text=True``，前端据此渲染"其他（自定义）"输入框。

    背景：ask_user 的选项表单应支持自由输入（仿 Claude Code）。项目已在
    ``digital_worker/hitl.py`` 的 ``_serialize_schema_with_request_id`` 给 feedback
    注入 ``allow_free_text``，但该序列化只覆盖 ``RemoteAgentHITLRequestEvent`` 与
    主 Agent 的 ``TaskHITLInfo(review)``。

    主 Agent 本地 HITL 的 schema 另有两条路径走 agno 原生 ``to_dict``，不经项目序列化：
    1. SSE 事件 ``StepExecutorPausedEvent.executor_requirements``（RunRequirement.to_dict
       → UserFeedbackQuestion.to_dict）；
    2. 前端回查 ``GET /workflows/{id}/runs/{run_id}`` 拿到的 ``step_requirements``
       （WorkflowRunOutput.to_dict → ... → UserFeedbackQuestion.to_dict）。

    这两条路径下前端拿到的 question dict 缺 ``allow_free_text``，无法渲染自由输入框。

    为什么 patch 类方法而非项目层改写 event：
    - 回查路径的 ``UserFeedbackQuestion`` 是 agno os router 层序列化 db 中反序列化
      重建的对象，项目层无插入点；
    - 在 yield 前改写 event.executor_requirements 会破坏下游
      ``_build_main_agent_hitl_review`` 等对原对象的读取；实例级 patch to_dict
      又无法覆盖回查路径（不同实例）；
    - patch 类 ``to_dict`` 是覆盖所有序列化路径的唯一简洁方式。

    副作用可控：
    - 前端忽略未知字段，旧前端不受影响；
    - agno ``UserFeedbackQuestion.from_dict`` 忽略未知 key，round-trip 无损；
    - 远程子 Agent 路径的 ``_serialize_schema_with_request_id`` 在 to_dict 后再
      ``setdefault("allow_free_text", True)``，幂等无冲突；
    - ``allow_free_text=True`` 对所有 ask_user question 成立——产品语义即"选项之外
      始终允许自由输入"，与项目既定策略一致。

    注意：本 patch 不影响 ``UserInputField``（get_user_input 的输入框字段，本就允许
    自由输入，无需此标志）。
    """
    from agno.tools.function import UserFeedbackQuestion

    if getattr(UserFeedbackQuestion.to_dict, "_allow_free_text_patched", False):
        return

    _original_to_dict = UserFeedbackQuestion.to_dict

    def patched_to_dict(self) -> Dict[str, Any]:
        result = _original_to_dict(self)
        if isinstance(result, dict):
            result["allow_free_text"] = True
        return result

    patched_to_dict._allow_free_text_patched = True  # type: ignore[attr-defined]
    UserFeedbackQuestion.to_dict = patched_to_dict


def _patch_base_remote_get_auth_headers() -> None:
    """patch ``BaseRemote._get_auth_headers``，续跑远程数字员工时注入 ``X-User-ID`` 请求头。

    背景：HITL resume 续跑远程数字员工时，操作用户（HITL 响应人，可能并非
    run 发起人）不再以 ``user_id`` 表单参数传递——远端 agno 框架会据此校验
    请求人是否有权限 continue 该 run，导致非发起人无法响应 HITL。改为以
    ``X-User-ID`` 请求头透传：远端不触发 ``user_id`` 表单参数的权限校验，又能
    从请求头拿到实际操作用户。

    机制：``stream_remote_continue`` 的每次尝试在调用
    ``runnable.acontinue_run`` 前通过 ``set_x_user_id`` 写入 contextvar；
    ``acontinue_run`` 内部调用 ``_get_auth_headers`` 构造请求头时读取该
    contextvar，把 ``X-User-ID`` 并入 headers。同步返回迭代器时立即恢复上下文；
    Workflow 等返回协程时在同一作用域内完成等待，再通过 finally 恢复上下文。
    事件流消费和向调用方交付事件均不处于响应人绑定作用域内。

    影响范围：``_get_auth_headers`` 是 ``BaseRemote`` 上所有远程调用（arun /
    acontinue_run / cancel 等）的公共请求头构造点，但 contextvar 仅在
    ``stream_remote_continue`` 的请求构造阶段（续跑路径）设置，初始 ``arun`` 与
    ``cancel`` 不设置，故本 patch 只对续跑请求生效，不影响其它远程调用。
    ``_get_auth_headers`` 未被 ``RemoteAgent`` / ``RemoteTeam`` / ``RemoteWorkflow``
    覆写，patch 基类即可全覆盖。
    """
    from agno.remote.base import BaseRemote
    from digital_worker.request_context import get_x_user_id

    if getattr(BaseRemote._get_auth_headers, "_x_user_id_patched", False):
        return

    _original = BaseRemote._get_auth_headers

    def patched_get_auth_headers(self, auth_token=None):  # type: ignore[no-untyped-def]
        headers = _original(self, auth_token)
        x_user_id = get_x_user_id()
        if not x_user_id:
            # 续跑路径之外（初始 arun / cancel 等）不注入，保持原生行为
            return headers
        # 复制一份再写入，避免改动原生实现可能返回的缓存 dict
        merged = dict(headers) if headers else {}
        merged["X-User-ID"] = x_user_id
        return merged

    patched_get_auth_headers._x_user_id_patched = True  # type: ignore[attr-defined]
    BaseRemote._get_auth_headers = patched_get_auth_headers  # type: ignore[assignment]
    logger.info("Patched BaseRemote._get_auth_headers: 续跑远程数字员工时注入 X-User-ID 请求头")


def _patch_workflows_resume_generator() -> None:
    """把 workflows router 的 ``_resume_stream_generator`` 改为分页流式回放。

    问题（两次演进）：
    1. 初版直接调同步 ``event_buffer.get_events()``：10 万条事件的 stream 全量读取
       会阻塞事件循环超过 1 秒。
    2. 项目改为 ``RedisBufferEventStream`` 后回放走异步接口，不再冻结事件循环，但整段
       事件仍在**第一个 SSE 帧之前**全部读完、反序列化、合并、打包。事件越多，重连后
       无输出的时间越长：实测约 21-38 us/条，54 万条（150 事件/秒 跑 1 小时）约 11 秒。

    方案：替换 3.1.2 的 ``_resume_stream_generator``，回放阶段改用事件流的
    ``aiter_replay_pages(...)``：读一页就发一页。首个数据页的延迟只与**游标位置与
    页大小**有关，不再与整段事件总量线性相关。适配器没有该扩展方法时（内存事件流、
    框架自带 ``RedisEventStream``）退回原生 ``replay()``，行为与原实现一致。

    代价：``replay`` / ``catch_up`` 元事件里的数量字段（PATH 2 是 ``total_events``，
    PATH 1 是 ``missed_events``）变成**估算值**，且单位是**原始事件条数**（合并前，
    不是 ``replay_events`` 的 payload 条数）。精确值要读完才知道。因此额外下发
    ``*_estimated: true`` 与 ``count_unit: "raw_events"``，避免客户端误解计数。

    必须整段替换而不是包装原函数：原函数在 ``await event_stream.replay(...)`` 之后才
    产出第一帧，无法从外部把这次 await 拆成多页。
    """
    import asyncio
    import contextlib

    from agno.os.event_streams import get_event_stream
    from agno.os.utils import replayed_payload_to_sse, sse_error_frame
    from agno.run.base import RunStatus as _RunStatus
    from agno.utils.log import log_debug, log_error
    from agno.workflow.remote import RemoteWorkflow

    from agno.os.routers.workflows import router as workflows_router

    async def _aiter_replay_pages(
        event_stream,
        run_id: str,
        last_event_index,
    ):
        """按页回放；事件流没有分页扩展时退化为"整段一页"。"""
        page_iter = getattr(event_stream, "aiter_replay_pages", None)
        if page_iter is None:
            yield await event_stream.replay(
                run_id, last_event_index=last_event_index
            )
            return
        async for page in page_iter(run_id, last_event_index=last_event_index):
            yield page

    def _estimate_missed(total_buffered: int, last_event_index) -> int:
        """估算待回放条数：总序号数减去客户端已收到的前缀（不做全量读）。"""
        lower = (last_event_index + 1) if last_event_index is not None else 0
        return max(0, total_buffered - lower)

    async def _new_resume_stream_generator(
        workflow,
        run_id: str,
        last_event_index,
        session_id,
        user_id=None,
    ):
        """SSE generator for the /resume endpoint（分页流式回放版）。"""
        event_stream = get_event_stream()

        async def _db_replay_frames() -> list[str] | None:
            """数据库回放帧；不可回放时返回 None（调用方回 not found 错误）。"""
            if not session_id or isinstance(workflow, RemoteWorkflow):
                return None
            try:
                run_output = await workflow.aget_run_output(
                    run_id=run_id, session_id=session_id, user_id=user_id
                )
            except Exception as e:
                error = {
                    "event": "error",
                    "error": f"Failed to fetch run from database: {str(e)}",
                }
                return [f"event: error\ndata: {json.dumps(error)}\n\n"]
            if run_output and run_output.events:
                from workflow.event_replay import stored_event_replay_frames

                return stored_event_replay_frames(
                    run_output, run_id, last_event_index
                )
            if run_output:
                meta = {
                    "event": "replay",
                    "run_id": run_id,
                    "status": run_output.status.value
                    if hasattr(run_output.status, "value")
                    else (run_output.status or "unknown"),
                    "total_events": 0,
                    "message": "Run completed but no events stored.",
                }
                return [f"event: replay\ndata: {json.dumps(meta)}\n\n"]
            return None

        try:
            buffer_status = await event_stream.get_run_status(run_id)
        except Exception as e:
            # 网络型事件流可能在这里失败；响应头已发出，只能回一帧错误（不能静默关闭，
            # 也不能悄悄落到 DB 回放路径）。
            log_error(f"Resume: event stream status probe failed for run {run_id}: {e}")
            yield sse_error_frame(f"event stream unavailable: {str(e)[:200]}")
            return

        if buffer_status is None:
            # PATH 3：缓冲里没有该 run——退回数据库回放。
            frames = await _db_replay_frames()
            if frames is not None:
                for frame in frames:
                    yield frame
                return

            # 缓冲与数据库都找不到该 run。
            error = {
                "event": "error",
                "error": f"Run {run_id} not found in buffer or database",
            }
            yield f"event: error\ndata: {json.dumps(error)}\n\n"
            return

        if buffer_status in (
            _RunStatus.completed,
            _RunStatus.error,
            _RunStatus.cancelled,
            _RunStatus.paused,
        ):
            # PATH 2：run 已结束——分页回放未收到的事件。
            total_buffered = await event_stream.get_event_count(run_id)

            # ``total_buffered`` 取自元数据 ``next_index``，只删事件 Stream、保留
            # ``agno:run`` 时它仍 > 0。物理条数（XLEN）才能识别这种残留状态：
            # 为 0 时不能再发"声称有事件"的 meta，直接回退数据库回放。
            # 适配器没有物理探测能力（-1）时保持原有分页行为。
            physical_count = -1
            probe = getattr(event_stream, "get_physical_event_count", None)
            if probe is not None:
                try:
                    physical_count = await probe(run_id)
                except Exception as e:
                    log_debug(
                        f"Workflow resume physical count probe failed: "
                        f"run_id={run_id}, error={e}"
                    )
            if physical_count == 0:
                log_debug(
                    f"Workflow resume PATH 2 empty stream, fallback DB: "
                    f"run_id={run_id}, status={buffer_status.value}, "
                    f"total_buffered={total_buffered}"
                )
                frames = await _db_replay_frames()
                if frames is not None:
                    for frame in frames:
                        yield frame
                    return
                # DB 也没有该 run（可能刚被清理）：按"无缓存事件"发正常 meta 0，
                # 不报 not found，也绝不重新编号下发。
                meta = {
                    "event": "replay",
                    "run_id": run_id,
                    "status": buffer_status.value,
                    "total_events": 0,
                    "message": f"Run {buffer_status.value}. No buffered events.",
                }
                yield f"event: replay\ndata: {json.dumps(meta)}\n\n"
                return

            estimated = _estimate_missed(total_buffered, last_event_index)
            log_debug(
                f"Workflow resume PATH 2: run_id={run_id}, "
                f"status={buffer_status.value}, "
                f"last_event_index={last_event_index}, "
                f"total_buffered={total_buffered}, "
                f"missed_events~{estimated}"
            )

            meta = {
                "event": "replay",
                "run_id": run_id,
                "status": buffer_status.value,
                "total_events": estimated,
                "total_events_estimated": True,
                "count_unit": "raw_events",
                "total_buffered": total_buffered,
                "last_event_index_requested": last_event_index
                if last_event_index is not None
                else -1,
                "message": (
                    f"Run {buffer_status.value}. Replaying about {estimated} "
                    f"raw events (of {total_buffered} total)."
                ),
            }
            yield f"event: replay\ndata: {json.dumps(meta)}\n\n"

            async for page in _aiter_replay_pages(
                event_stream, run_id, last_event_index
            ):
                for ev_index, payload in page:
                    yield replayed_payload_to_sse(payload, ev_index, run_id)
            return

        # PATH 1：run 仍在运行（或排队中）——先分页回放未收到的事件，再 tail 实时事件。
        # tail() 自己负责"回放/订阅"的竞态、按 event_index 去重与终态检测。
        current_count = await event_stream.get_event_count(run_id)
        last_replayed_index = last_event_index if last_event_index is not None else -1
        pages = _aiter_replay_pages(event_stream, run_id, last_event_index)
        try:
            first_page = await anext(pages)
        except StopAsyncIteration:
            first_page = None

        if first_page:
            estimated = _estimate_missed(current_count, last_event_index)
            meta = {
                "event": "catch_up",
                "run_id": run_id,
                "status": "running",
                "missed_events": estimated,
                "missed_events_estimated": True,
                "count_unit": "raw_events",
                "current_event_count": current_count,
                "message": f"Catching up on about {estimated} raw events.",
            }
            yield f"event: catch_up\ndata: {json.dumps(meta)}\n\n"

            for ev_index, payload in first_page:
                yield replayed_payload_to_sse(payload, ev_index, run_id)
                last_replayed_index = max(last_replayed_index, ev_index)
            async for page in pages:
                for ev_index, payload in page:
                    yield replayed_payload_to_sse(payload, ev_index, run_id)
                    last_replayed_index = max(last_replayed_index, ev_index)

        # 确认已订阅实时事件。
        subscribed = {
            "event": "subscribed",
            "run_id": run_id,
            "status": "running",
            "current_event_count": current_count,
            "message": "Subscribed to workflow run. Receiving live events.",
        }
        yield f"event: subscribed\ndata: {json.dumps(subscribed)}\n\n"

        log_debug(
            f"SSE client subscribed to workflow run {run_id} "
            f"(last_event_index: {last_event_index})"
        )

        # 用队列泵 tail：空闲时可以发心跳而不取消 tail 生成器（取消 __anext__ 会杀掉它）。
        tail_queue: asyncio.Queue = asyncio.Queue()

        async def _pump_tail() -> None:
            try:
                async for tail_item in event_stream.tail(
                    run_id, last_event_index=last_replayed_index
                ):
                    await tail_queue.put(tail_item)
            except Exception as e:
                # 死掉的 tail 不能看起来像正常结束：回一帧错误让客户端据此重连。
                log_error(f"Resume tail failed for run {run_id}: {e}")
                with contextlib.suppress(Exception):
                    await tail_queue.put(
                        (-1, sse_error_frame(f"stream tail failed: {str(e)[:200]}"))
                    )
            finally:
                await tail_queue.put(None)

        pump_task = asyncio.create_task(_pump_tail())
        try:
            while True:
                try:
                    item = await asyncio.wait_for(tail_queue.get(), timeout=30.0)
                except asyncio.TimeoutError:
                    # tail 空闲（排队中或静默 run）：保活连接。
                    yield ": heartbeat\n\n"
                    continue
                if item is None:
                    # tail 结束：run 已到终态。
                    break
                _ev_index, sse_data = item
                yield sse_data
        finally:
            pump_task.cancel()
            # 抑制一切异常（不只是 CancelledError）：此处上抛会落到已发送响应头的 ASGI 层，
            # 而泵已经把错误作为错误帧发过了。
            with contextlib.suppress(BaseException):
                await pump_task

    workflows_router._resume_stream_generator = _new_resume_stream_generator
    logger.info(
        "✅ Patched workflows router _resume_stream_generator: "
        "分页流式回放（aiter_replay_pages）"
    )


def _patch_agno_stored_event_replay() -> None:
    """把 agno 的 DB 回放函数替换为项目的序号收口实现。

    背景：``agno.os.utils.stored_event_replay_dicts`` 对缺失 ``event_index``
    的事件使用 ``enumerate`` 列表位置编号；真实序号与位置混排会出现回退
    （例如 23 -> 16、132 -> 28）。项目实现（``workflow.event_replay``）
    保留真实序号，只对缺失序号的事件在前后空洞内合成，且不推高后续真实序号。

    替换范围：定义模块属性 + 已直接 ``from-import`` 的模块（workflow router
    在模块顶层绑定了 ``stored_event_replay_dicts``）。函数内延迟 import 的
    调用方（如本项目 resume 生成器）会直接使用项目模块，无需重绑。
    """
    import sys

    import agno.os.utils as agno_os_utils

    from workflow.event_replay import (
        stored_event_replay_dicts,
        stored_event_replay_frames,
    )

    if getattr(agno_os_utils, "_project_event_replay_patched", False):
        return

    original_dicts = agno_os_utils.stored_event_replay_dicts
    original_frames = agno_os_utils.stored_event_replay_frames
    agno_os_utils.stored_event_replay_dicts = stored_event_replay_dicts  # type: ignore[assignment]
    agno_os_utils.stored_event_replay_frames = stored_event_replay_frames  # type: ignore[assignment]

    for module in tuple(sys.modules.values()):
        if getattr(module, "stored_event_replay_dicts", None) is original_dicts:
            module.stored_event_replay_dicts = stored_event_replay_dicts  # type: ignore[attr-defined]
        if getattr(module, "stored_event_replay_frames", None) is original_frames:
            module.stored_event_replay_frames = stored_event_replay_frames  # type: ignore[attr-defined]

    agno_os_utils._project_event_replay_patched = True  # type: ignore[attr-defined]
    logger.info(
        "Patched agno DB replay: 保留真实 event_index，缺失序号按空洞合成"
    )


def _patch_format_sse_event_with_index() -> None:
    """把 agno 的 SSE 帧格式化换成 orjson 编码。

    === 要解决的问题 ===

    ``/runs``（``stream=True, background=True``）的**原始连接**由 agno
    ``_arun_background_stream`` 内嵌的 ``_background_producer`` 逐事件生成 SSE 帧
    （``agno/workflow/workflow.py:4556``）。它调用
    ``agno.os.utils.format_sse_event_with_index``，内部用标准库 ``json.dumps``
    编码。这是事件链路上最后一个标准库编码点：每条事件除了写 Redis（已换
    orjson）之外，还要再完整编码一次推给客户端。

    === 为什么只改模块属性就够 ===

    生产者对它的引用是**函数内 import**（``workflow.py:4499``），调用时才从
    ``agno.os.utils`` 取属性，因此替换模块属性即生效，不需要改 site-packages。
    已按顶层 ``from-import`` 绑定旧函数的模块，这里一并重绑，避免漏网。

    === 输出等价性 ===

    新实现与 agno 原实现逐字节一致：同样注入 ``event_index`` / ``run_id``，同样
    的紧凑分隔符与 ``ensure_ascii=False``，只换编码器。少数 orjson 不支持的值
    （超过 64 位的整数、孤立代理对等）由 ``event_json_bytes`` 自动回退标准库，
    不会因换编码器丢帧。异常分支保持 agno 原样：降级 ``event.to_json()``，事件
    类型写成 ``message``。

    幂等：重复调用直接返回。
    """
    import functools
    import sys

    import agno.os.utils as agno_os_utils
    from agno.utils.serialize import json_serializer

    from utils.json_codec import event_json_bytes

    original = agno_os_utils.format_sse_event_with_index
    if getattr(original, "_agno_orjson_sse", False):
        return

    @functools.wraps(original)
    def _orjson_format_sse_event_with_index(
        event: Any,
        event_index: int | None = None,
        run_id: str | None = None,
    ) -> str:
        try:
            event_type = event.event or "message"
            event_dict = event_to_dict(event)

            if event_index is not None:
                event_dict["event_index"] = event_index
            if run_id and "run_id" not in event_dict:
                event_dict["run_id"] = run_id

            clean_json = event_json_bytes(
                event_dict, default=json_serializer
            ).decode("utf-8")
            return f"event: {event_type}\ndata: {clean_json}\n\n"
        except Exception:  # noqa: BLE001 - 与 agno 原实现一致，降级到 to_json
            clean_json = event.to_json(separators=(",", ":"), indent=None)
            return f"event: message\ndata: {clean_json}\n\n"

    _orjson_format_sse_event_with_index._agno_orjson_sse = True  # type: ignore[attr-defined]

    agno_os_utils.format_sse_event_with_index = (  # type: ignore[assignment]
        _orjson_format_sse_event_with_index
    )

    # 重绑已直接引用原函数的模块；函数内 import 的模块（如 workflow.py）无需处理。
    for module in tuple(sys.modules.values()):
        if getattr(module, "format_sse_event_with_index", None) is original:
            module.format_sse_event_with_index = (  # type: ignore[attr-defined]
                _orjson_format_sse_event_with_index
            )

    logger.info(
        "Patched agno SSE formatter: format_sse_event_with_index 改用 orjson 编码"
        "（原始 /runs 连接的每帧编码，输出与标准库逐字节一致）"
    )


def patch() -> None:
    """安装全部 agno 兼容性/修复补丁（agentos_main 启动早期调用一次）。

    注意：事件流的安装不在这里——配置 Redis 时由 ``full_app`` 经
    ``AgentOS(event_stream=build_redis_event_stream())`` 显式安装
    （见 :mod:`redis_event_stream`）。
    """
    _patch_agno_workflow_run_output_from_dict()
    _patch_agno_base_run_output_event_from_dict()
    _patch_agno_run_output_event_from_dict()
    _patch_agno_workflow_event_to_dict_carry_event_index()
    _patch_format_sse_event_with_index()
    _patch_agno_workflow_metrics_from_dict()
    _patched_sync_run_response_with_model_response()
    _patch_agno_checkpoint_capture()
    # agent run 的 session/run 行落库：同步 DB 下移出事件循环 + 中间检查点跳过 session 行
    from agno_agent_persist_patch import install as _install_agent_run_persist_patch

    _install_agent_run_persist_patch()
    # 远端 SSE 保活/信息帧（heartbeat、RunKeepAlive 等）不是 agno 事件，
    # 解析前丢弃，避免 ERROR 堆栈与 CustomEvent 降级告警刷屏。
    from agno_sse_keepalive_patch import install as _install_sse_keepalive_patch

    _install_sse_keepalive_patch()
    _patch_user_feedback_question_to_dict_allow_free_text()
    _patch_base_remote_get_auth_headers()
    _patch_workflows_resume_generator()
    _patch_agno_stored_event_replay()
