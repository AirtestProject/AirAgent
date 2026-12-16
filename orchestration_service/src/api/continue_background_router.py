# coding=utf-8
"""``/continue`` background 能力的自定义路由模块。

agno 原生 ``continue_workflow_run``（agno/os/routers/workflows/router.py:1340）不支持
``background`` 参数，HTTP SSE 续跑由 generator 消费驱动，断开即终止。本路由覆盖
原生 ``POST /workflows/{workflow_id}/runs/{run_id}/continue``，新增 ``background``
Form 参数，按 ``background × stream`` 分流：

- ``background=True, stream=True``：抢 continue 锁 → 立即启动完整事件管道 detached task，
  原始请求只订阅 indexed SSE 队列。客户端断开不会取消续跑，前端用 ``/resume``
  重连补发——与 agno 原生 ``/runs`` 的 ``background=True, stream=True``（``workflow_resumable_response_streamer``
  → ``_arun_background_stream``）语义完全对称；抢输方返回 ``202 in_progress`` + ``last_event_index``。
- ``background=True, stream=False``：抢锁后 detached task 续跑，立即返回 ``202``。
- ``background=False, stream=True``：透传 agno 原生同步语义（事件对象流 + ``format_sse_event``）。
- ``background=False, stream=False``：不支持，返回 ``400``。非流式续跑（框架
  ``_acontinue_execute``）不会把 workflow 的活 session_state / run_context 传给
  executor，续跑期数字员工的写入只能落到暂停快照副本；生产请求方恒用
  ``background=True, stream=True``，故这里显式拒绝而非静默降级。

请求级副本契约：agno 原生 workflow 端点（含 ``/continue``）经 ``resolve_workflow`` →
``workflow.deep_copy()`` 为每个请求创建 OrchestrationWorkflow 副本续跑，防止运行时状态
写入共享实例造成并发请求间串扰。本路由通过 ``_OrchestrationContinueRoute`` 已精确匹配
非工厂的 orchestrator，故在 POST 处理器内直接 ``orchestrator.deep_copy()`` 实现同一契约，
无需 AgentOS 注册表依赖。GET checkpoints 端点只读 DB，仍使用单例。

路由以注册式工厂 ``get_continue_background_router(orchestrator) -> APIRouter`` 提供，
在 ``full_app.py`` 中通过 **prepend**（插入到 app.router.routes 头部）覆盖 agno
原生同路径路由（FastAPI 首匹配优先，include 顺序在后的会输给原生，故须 prepend）。

ownership / paused 校验复用 agno 公开 helper（``resolve_workflow`` /
``verify_run_in_session`` / ``get_scoped_user_id``），不绕过安全检查。
"""

from __future__ import annotations

import json
from typing import Optional
from uuid import uuid4

from fastapi import APIRouter, BackgroundTasks, Depends, Form, HTTPException, Query, Request
from fastapi.routing import APIRoute
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel
from starlette.routing import Match

from agno.os.auth import get_authentication_dependency, require_resource_access
from agno.os.middleware.user_scope import get_scoped_user_id, verify_run_in_session
from agno.run.base import RunStatus
from agno.utils.log import log_error, log_warning
from agno.workflow.types import StepRequirement

from utils.content_guardrail import scan_content
from utils.continue_lock import make_continue_lock_owner, try_acquire_continue_lock
from workflow.run_persistence import asave_agent_run, asave_workflow_run


class _ContinueBackgroundAccepted(BaseModel):
    """``background=True`` 立即返回的响应体。"""

    run_id: str
    session_id: Optional[str] = None
    status: str  # "continued" | "in_progress"
    last_event_index: Optional[int] = None


async def _has_live_checkpoint_conflict(session_id: str, source_run_id: str) -> bool:
    """仅依据进程内任务、远程任务注册表或分布式 continue 锁判断活性。"""
    from agno.workflow.workflow import _workflow_background_tasks
    from utils.continue_lock import get_continue_lock_owner
    from utils.graceful_shutdown import get_graceful_shutdown_manager

    for task in tuple(_workflow_background_tasks):
        if task.done():
            continue
        name = task.get_name()
        if source_run_id in name:
            return True
    if any(
        item.get("session_id") == session_id
        for item in get_graceful_shutdown_manager().running_tasks_snapshot()
    ):
        return True
    return await get_continue_lock_owner(source_run_id) is not None


async def _get_last_event_index(run_id: str) -> Optional[int]:
    """取事件流中某 run 的最末事件 index，用于前端 SSE 重连。

    与 ``api/hitl_resume._get_last_event_index`` 同实现，统一经
    ``utils.event_stream`` 门面读事件流。
    """
    try:
        from utils.event_stream import get_run_event_stream

        idx = await get_run_event_stream().get_last_index(run_id)
        return idx if isinstance(idx, int) and idx >= 0 else None
    except Exception as exc:  # noqa: BLE001
        log_warning("get_last_event_index 失败 run_id=%s: %s", run_id, exc)
        return None


async def _scan_checkpoint_continuation(content: str | None) -> None:
    """在恢复 checkpoint 前扫描本次新增的用户文本。

    Args:
        content: ``input`` 或 regenerate 的 ``additional_instructions``。

    Returns:
        None。文本安全时正常返回，否则抛出 HTTPException。
    """
    if content is None:
        return

    try:
        scan = await scan_content(content)
    except Exception as exc:  # noqa: BLE001
        # agno 日志助手第 2 位置参是 center 标志而非 printf 参数，统一预格式化。
        log_error(f"checkpoint continue content safety scan failed: {exc}")
        raise HTTPException(
            status_code=503,
            detail="Content safety scan is unavailable",
        ) from exc

    if not isinstance(scan, dict) or not isinstance(scan.get("safe"), bool):
        log_error("checkpoint continue content safety scan returned an invalid result")
        raise HTTPException(
            status_code=503,
            detail="Content safety scan is unavailable",
        )
    if not scan["safe"]:
        log_warning(
            f"checkpoint continue content rejected issues={scan.get('issues', [])}"
        )
        raise HTTPException(
            status_code=400,
            detail="Input failed content safety scan",
        )


def get_continue_background_router(orchestrator, settings=None) -> APIRouter:
    """构造 /continue background 路由。

    Args:
        orchestrator: OrchestrationWorkflow 实例（已混入 ContinueBackgroundMixin），
            提供 ``acontinue_run`` 与 ``aget_run_output``。
        settings: ``AgnoAPISettings`` 实例，用于构造与 agno 原生 workflow router
            一致的认证依赖（``get_authentication_dependency(settings)``）。None 时
            用默认 ``AgnoAPISettings()``。传入与 AgentOS 相同的 settings 可保证
            authorization_enabled 等配置与原生路由行为完全一致。

    Returns:
        已配置 ``POST /workflows/{workflow_id}/runs/{run_id}/continue`` 路由的 APIRouter。
        在 full_app.py 中须 **prepend** 到 app.router.routes 头部以覆盖 agno 原生路由。
    """
    # 与 agno get_workflow_router 一致的 router 级认证依赖（JWT），保证 authorization
    # 开启时本路由与原生 /continue 有一致的前置认证；缺失会让未认证调用方可达。
    if settings is None:
        from agno.os.settings import AgnoAPISettings

        settings = AgnoAPISettings()
    class _OrchestrationContinueRoute(APIRoute):
        """只匹配当前 OrchestrationWorkflow，其他 workflow 交给原生路由。"""

        def matches(self, scope):
            match, child_scope = super().matches(scope)
            if match == Match.FULL:
                workflow_id = child_scope.get("path_params", {}).get("workflow_id")
                if orchestrator.id is not None and workflow_id != orchestrator.id:
                    return Match.NONE, child_scope
            return match, child_scope

    router = APIRouter(
        dependencies=[Depends(get_authentication_dependency(settings))],
        tags=["Workflows"],
        route_class=_OrchestrationContinueRoute,
    )

    async def _load_checkpoint_source(
        *,
        workflow,
        workflow_id: str,
        workflow_run_id: str,
        session_id: str,
        user_id: str | None,
    ):
        """按固定 Workflow/Agent Session 坐标加载来源与坐标列表。

        Args:
            workflow: 执行本次请求的 workflow 实例。POST /continue 传入请求级
                deep_copy 副本；GET checkpoints 端点只读，传单例。
        """
        from db.agent_run_checkpoint import (
            CheckpointRepositoryUnavailable,
            get_repository,
        )

        try:
            repository = get_repository(required=True)
            assert repository is not None
            repository.require_ready()
        except CheckpointRepositoryUnavailable as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        workflow_session = await workflow.aget_session(
            session_id=session_id,
            user_id=user_id,
        )
        if workflow_session is None:
            raise HTTPException(status_code=404, detail="Workflow session not found")
        source_workflow_run = workflow_session.get_run(workflow_run_id)
        if source_workflow_run is None:
            raise HTTPException(status_code=404, detail="Run not found")

        coordinates = await repository.list_for_workflow(
            workflow_id,
            session_id,
            workflow_run_id,
        )
        if not coordinates:
            return (
                repository,
                workflow_session,
                source_workflow_run,
                None,
                None,
                [],
            )
        agent_keys = {(item.session_id, item.run_id) for item in coordinates}
        expected_agent_session_id = f"{session_id}:loop"
        if len(agent_keys) != 1 or next(iter(agent_keys))[0] != expected_agent_session_id:
            raise HTTPException(
                status_code=500,
                detail="Checkpoint persistence coordinates are inconsistent",
            )
        source_agent_session_id, source_agent_run_id = next(iter(agent_keys))
        main_agent = getattr(workflow, "_loop_orchestration_agent", None)
        if main_agent is None:
            raise HTTPException(status_code=400, detail="Checkpoint requires loop orchestration mode")
        agent_session = await main_agent.aget_session(
            session_id=source_agent_session_id,
            user_id=user_id,
        )
        if agent_session is None:
            raise HTTPException(status_code=404, detail="Source Agent session not found")
        source_agent_run = agent_session.get_run(source_agent_run_id)
        if source_agent_run is None:
            raise HTTPException(status_code=404, detail="Source Agent run not found")
        return (
            repository,
            workflow_session,
            source_workflow_run,
            agent_session,
            source_agent_run,
            coordinates,
        )

    async def _verify_checkpoint_ownership(
        request: Request,
        workflow_id: str,
        workflow_run_id: str,
        session_id: str | None,
    ) -> str | None:
        scoped_user_id = get_scoped_user_id(request)
        if scoped_user_id is not None:
            if not session_id:
                raise HTTPException(status_code=400, detail="session_id is required")
            await verify_run_in_session(
                orchestrator,
                session_id,
                workflow_run_id,
                scoped_user_id,
                component_type="workflows",
                component_id=workflow_id,
            )
        return scoped_user_id

    @router.get(
        "/workflows/{workflow_id}/runs/{run_id}/checkpoints",
        operation_id="list_workflow_run_checkpoints",
        dependencies=[Depends(require_resource_access("workflows", "read", "workflow_id"))],
    )
    async def _list_workflow_checkpoints(
        workflow_id: str,
        run_id: str,
        request: Request,
        session_id: str = Query(...),
    ):
        scoped_user_id = await _verify_checkpoint_ownership(
            request, workflow_id, run_id, session_id
        )
        (
            _,
            _,
            _,
            _,
            source_agent_run,
            coordinates,
        ) = await _load_checkpoint_source(
            workflow=orchestrator,
            workflow_id=workflow_id,
            workflow_run_id=run_id,
            session_id=session_id,
            user_id=scoped_user_id,
        )
        if source_agent_run is None:
            return {"run_id": run_id, "session_id": session_id, "checkpoints": []}

        from agno.os.checkpoints import list_run_checkpoints
        from utils.workflow_checkpoint import (
            checkpoint_event_key,
            validate_checkpoint_boundary,
        )

        coordinate_indexes = {item.message_index for item in coordinates}
        entries = []
        for entry in list_run_checkpoints(source_agent_run):
            index = entry.get("message_index")
            if entry.get("reason") != "checkpoint" or index not in coordinate_indexes:
                continue
            try:
                validate_checkpoint_boundary(source_agent_run, index)
            except ValueError:
                continue
            entries.append(entry)
        for ordinal, entry in enumerate(entries, start=1):
            entry["checkpoint_id"] = str(ordinal)
            entry["source_agent_run_id"] = source_agent_run.run_id
            entry["checkpoint_key"] = checkpoint_event_key(
                str(source_agent_run.run_id),
                int(entry["message_index"]),
            )
        return {"run_id": run_id, "session_id": session_id, "checkpoints": entries}

    @router.get(
        "/workflows/{workflow_id}/runs/{run_id}/checkpoints/{message_index}",
        operation_id="get_workflow_run_checkpoint",
        dependencies=[Depends(require_resource_access("workflows", "read", "workflow_id"))],
    )
    async def _get_workflow_checkpoint(
        workflow_id: str,
        run_id: str,
        message_index: int,
        request: Request,
        session_id: str = Query(...),
    ):
        scoped_user_id = await _verify_checkpoint_ownership(
            request, workflow_id, run_id, session_id
        )
        (
            _,
            _,
            _,
            _,
            source_agent_run,
            coordinates,
        ) = await _load_checkpoint_source(
            workflow=orchestrator,
            workflow_id=workflow_id,
            workflow_run_id=run_id,
            session_id=session_id,
            user_id=scoped_user_id,
        )
        if source_agent_run is None or message_index not in {
            item.message_index for item in coordinates
        }:
            raise HTTPException(status_code=404, detail="Checkpoint not found")
        from agno.os.checkpoints import build_run_checkpoint_snapshot
        from utils.workflow_checkpoint import validate_checkpoint_boundary

        try:
            validate_checkpoint_boundary(source_agent_run, message_index)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        payload = build_run_checkpoint_snapshot(source_agent_run, message_index)
        snapshot = payload.get("snapshot")
        if isinstance(snapshot, dict):
            snapshot.pop("session_state", None)
            snapshot.pop("metadata", None)
        return payload

    @router.post(
        "/workflows/{workflow_id}/runs/{run_id}/continue",
        operation_id="continue_workflow_run_background",
        response_model_exclude_none=True,
        summary="Continue Workflow Run (background-capable)",
        description=(
            "Continue a paused OrchestrationWorkflow run. Extends agno native /continue "
            "with an optional `background` Form param: background=true decouples "
            "continuation from the SSE connection (survives client disconnect, reconnect "
            "via /resume). 本路由专服务于 OrchestrationWorkflow，workflow_id 须匹配。"
            "background=true & stream=true 返回 resumable SSE 流（断开后 detached task "
            "续跑至终态，前端 /resume 重连）；background=true & stream=false 立即返回 202；"
            "background=false 保持与 agno 原生 /continue 一致的同步 SSE 语义，"
            "此时必须 stream=true（非流式续跑已下线，stream=false 返回 400）。"
        ),
        responses={
            200: {
                "description": "Workflow run continued successfully (resumable SSE stream for background=true,stream=true; or sync SSE for background=false,stream=true)",
                "content": {"text/event-stream": {}},
            },
            202: {
                "description": (
                    "Background continuation accepted. 返回于两种情况："
                    "（1）background=true & stream=false 立即返回；"
                    "（2）抢锁失败（另一 pod 已在续跑，status=in_progress），前端走 /resume 重连。"
                )
            },
            400: {"description": "Invalid continuation parameters, unsafe input, or background=false & stream=false"},
            404: {"description": "Workflow / run not found, or workflow_id not served by this router"},
            409: {"description": "Run is not paused. Only PAUSED runs can be continued."},
            503: {"description": "Content safety scan unavailable"},
        },
        # 与 agno 原生 continue_workflow_run 一致的 RBAC 依赖：授权开启时校验
        # JWT scope 对该 workflow_id 的 run 权限，否则 403。不得缺失。
        dependencies=[Depends(require_resource_access("workflows", "run", "workflow_id"))],
    )
    async def _continue_workflow_run(
        workflow_id: str,
        run_id: str,
        request: Request,
        background_tasks: BackgroundTasks,
        background: bool = Form(False, description="Run continuation in background (survives client disconnect, reconnect via /resume)"),
        stream: bool = Form(True, description="Enable streaming responses via SSE (must be true when background=false)"),
        step_requirements: str = Form("", description="JSON string of step requirement objects with resolution status"),
        session_id: Optional[str] = Form(None, description="Session ID for the paused run"),
        user_id: Optional[str] = Form(None, description="User identifier for tracking and personalization"),
        factory_input: Optional[str] = Form(
            None,
            description="JSON object with factory-specific parameters for dynamic workflow reconstruction",
        ),
        continue_from: str = Form("end"),
        fork: bool = Form(False),
        regenerate: bool = Form(False),
        replace_original: Optional[bool] = Form(None),
        input: Optional[str] = Form(None),
        additional_instructions: Optional[str] = Form(None),
    ):

        if hasattr(request.state, "user_id") and request.state.user_id is not None:
            user_id = request.state.user_id
        if hasattr(request.state, "session_id") and request.state.session_id is not None:
            session_id = request.state.session_id

        # 本路由专服务于 orchestrator；workflow_id 不匹配则交回 agno 原生路由
        # （404 让原生路由有机会处理其他 workflow）。orchestrator.id 在注册后由
        # agno 赋值，未注册时为 None，此时只要传入非空 workflow_id 即视为不匹配。
        if orchestrator.id is not None and workflow_id != orchestrator.id:
            raise HTTPException(
                status_code=404,
                detail=f"workflow {workflow_id} not served by continue-background router",
            )

        selector: str | int
        try:
            selector = int(continue_from)
            if selector <= 0:
                raise ValueError
        except ValueError:
            selector = continue_from
            if selector not in {"end", "last_user"}:
                raise HTTPException(status_code=400, detail="Invalid continue_from selector")

        is_numeric_checkpoint = isinstance(selector, int)
        is_checkpoint_mode = is_numeric_checkpoint or regenerate
        if input is not None and additional_instructions is not None:
            raise HTTPException(status_code=400, detail="input and additional_instructions are mutually exclusive")
        if step_requirements and any(
            (
                is_checkpoint_mode,
                fork,
                replace_original is not None,
                input is not None,
                additional_instructions is not None,
            )
        ):
            raise HTTPException(status_code=400, detail="step_requirements cannot be combined with checkpoint options")
        if is_numeric_checkpoint and not fork:
            raise HTTPException(status_code=400, detail="numeric continue_from requires fork=true")
        if fork and not is_numeric_checkpoint:
            raise HTTPException(status_code=400, detail="fork=true requires a numeric continue_from")
        if regenerate and (is_numeric_checkpoint or fork):
            raise HTTPException(status_code=400, detail="regenerate cannot be combined with numeric checkpoint or fork")
        if replace_original is not None and not regenerate:
            raise HTTPException(status_code=400, detail="replace_original requires regenerate=true")
        if additional_instructions is not None and not regenerate:
            raise HTTPException(status_code=400, detail="additional_instructions requires regenerate=true")
        if input is not None and not is_checkpoint_mode:
            raise HTTPException(status_code=400, detail="input requires checkpoint fork or regenerate")
        if not regenerate and selector == "last_user":
            raise HTTPException(status_code=400, detail="last_user is only supported for regenerate")
        if is_checkpoint_mode and (not background or not stream):
            raise HTTPException(
                status_code=400,
                detail="checkpoint restore requires background=true and stream=true",
            )
        # 非 background 分支只支持流式续跑：非流式续跑（框架 ``_acontinue_execute``）
        # 不产出事件、也拿不到续跑期的活 session_state，语义与流式路径不对等（见
        # ``OrchestrationWorkflow.acontinue_run`` 的说明）。生产请求方恒用
        # background=true & stream=true，这里对显式的非流式请求直接拒绝。
        if not background and not stream:
            raise HTTPException(
                status_code=400,
                detail="background=false requires stream=true; non-stream continuation is not supported",
            )

        continuation_text = additional_instructions if regenerate else input
        if is_checkpoint_mode:
            await _scan_checkpoint_continuation(continuation_text)

        # 解析 step_requirements JSON
        try:
            step_requirements_data = json.loads(step_requirements) if step_requirements else None
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="Invalid JSON in step_requirements field")

        # 请求级副本：与 agno 原生 /continue 契约一致（resolve_workflow →
        # workflow.deep_copy()），续跑使用 deep_copy 副本而非全局单例，避免续跑
        # 期间的运行时状态（bookkeeping/tracker/agent 实例态）写入单例，造成并发
        # /continue 请求间跨会话串扰。本路由的 route class 已精确匹配非工厂的
        # orchestrator，直接 deep_copy 与 resolve_workflow 等价且无需 AgentOS 依赖。
        # 解析点放在安全扫描之后：扫描不依赖 workflow 副本，失败请求
        # （400/503）不必承担构造副本的开销。
        workflow = orchestrator.deep_copy()

        # ownership 校验（非 admin 调用方须拥有 session 且 run 属于该 workflow）
        scoped_user_id = get_scoped_user_id(request)
        if scoped_user_id is not None:
            if not session_id:
                raise HTTPException(status_code=400, detail="session_id is required")
            await verify_run_in_session(
                workflow,
                session_id,
                run_id,
                scoped_user_id,
                component_type="workflows",
                component_id=workflow_id,
            )

        # 先加载来源 run；只有 HITL 分支要求 paused。
        existing_run = await workflow.aget_run_output(
            run_id=run_id, session_id=session_id, user_id=scoped_user_id or user_id
        )
        if existing_run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        if not is_checkpoint_mode and not getattr(existing_run, "is_paused", False):
            status = getattr(existing_run, "status", None)
            raise HTTPException(
                status_code=409,
                detail=f"run is not paused (status={getattr(status, 'value', status)})",
            )

        # 解析 StepRequirement
        parsed_requirements: Optional[list[StepRequirement]] = None
        if step_requirements_data:
            try:
                parsed_requirements = [
                    StepRequirement.from_dict(req) for req in step_requirements_data
                ]
            except Exception as exc:  # noqa: BLE001
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid structure or content for step_requirements: {str(exc)}",
                )

        effective_user_id = scoped_user_id if scoped_user_id is not None else user_id

        if is_checkpoint_mode:
            if not session_id:
                raise HTTPException(status_code=400, detail="session_id is required")
            if await _has_live_checkpoint_conflict(session_id, run_id):
                raise HTTPException(
                    status_code=409,
                    detail="The source or another run in this session is still active",
                )
            (
                repository,
                workflow_session,
                source_workflow_run,
                agent_session,
                source_agent_run,
                coordinates,
            ) = await _load_checkpoint_source(
                workflow=workflow,
                workflow_id=workflow_id,
                workflow_run_id=run_id,
                session_id=session_id,
                user_id=effective_user_id,
            )
            if source_agent_run is None or agent_session is None:
                raise HTTPException(status_code=404, detail="No restorable checkpoint found")
            if source_agent_run.status == RunStatus.cancelled:
                raise HTTPException(status_code=409, detail="Cancelled Agent run cannot be continued")

            selected_index: int
            if regenerate:
                from agno.agent._run import _find_regenerate_checkpoint

                selected_index = _find_regenerate_checkpoint(source_agent_run)
            else:
                selected_index = int(selector)
            coordinate = next(
                (item for item in coordinates if item.message_index == selected_index),
                None,
            )
            if coordinate is None:
                raise HTTPException(status_code=404, detail="Checkpoint not found")

            from utils.workflow_checkpoint import (
                CheckpointRestoreDescriptor,
                CheckpointRestoreRuntime,
                checkpoint_restore_runtime,
                validate_checkpoint_boundary,
            )

            try:
                validate_checkpoint_boundary(source_agent_run, selected_index)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            checkpoint = await repository.get(
                coordinate.session_id,
                coordinate.run_id,
                selected_index,
            )
            if checkpoint is None:
                raise HTTPException(status_code=404, detail="Checkpoint payload not found")
            if (
                checkpoint.workflow_id != workflow_id
                or checkpoint.workflow_session_id != session_id
                or checkpoint.workflow_run_id != run_id
            ):
                raise HTTPException(status_code=500, detail="Checkpoint lineage mismatch")

            target_workflow_run_id = str(uuid4())
            target_agent_run_id = str(uuid4())
            descriptor = CheckpointRestoreDescriptor(
                workflow_id=workflow_id,
                workflow_session_id=session_id,
                source_workflow_run_id=run_id,
                source_agent_session_id=coordinate.session_id,
                source_agent_run_id=coordinate.run_id,
                source_message_index=selected_index,
                target_workflow_run_id=target_workflow_run_id,
                target_agent_run_id=target_agent_run_id,
                mode="regenerate" if regenerate else "fork",
                continuation_text=continuation_text,
            )
            runtime = CheckpointRestoreRuntime(
                descriptor=descriptor,
                semantic_state=checkpoint.semantic_state,
                source_agent_run=source_agent_run,
            )

            if regenerate and replace_original is not False:
                source_agent_run.status = RunStatus.regenerated
                source_workflow_run.status = RunStatus.regenerated
                # agno 3.x 起 run 独立成 runs 表：session 保存不再携带 runs，
                # 两个状态翻转必须显式写 run 行，否则 DB 仍是旧状态。
                await asave_agent_run(
                    getattr(workflow, "_loop_orchestration_agent"),
                    source_agent_run,
                    session_id=agent_session.session_id,
                    user_id=agent_session.user_id,
                )
                await asave_workflow_run(
                    workflow,
                    source_workflow_run,
                    session_id=workflow_session.session_id,
                    user_id=workflow_session.user_id,
                )

            from agno.os.routers.workflows.router import workflow_resumable_response_streamer

            async def _restore_stream():
                token = checkpoint_restore_runtime.set(runtime)
                try:
                    async for event in workflow_resumable_response_streamer(
                        workflow,
                        input=source_workflow_run.input,
                        session_id=session_id,
                        user_id=effective_user_id,
                        background_tasks=background_tasks,
                        run_id=target_workflow_run_id,
                    ):
                        yield event
                finally:
                    checkpoint_restore_runtime.reset(token)

            return StreamingResponse(
                _restore_stream(),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            )

        # factory_input 仅用于 factory 重建的动态 workflow；本路由专服务
        # OrchestrationWorkflow（非 factory 生成），接收以保持与 agno 原生
        # continue_workflow_run 签名一致，但此处不使用。
        _ = factory_input

        # ── 非 background：透传 acontinue_run(background=False, stream=True)，
        # 由 super 的 _acontinue_execute_stream 走原生同步 SSE，事件对象流 + format_sse_event。
        # 非流式请求已在上面按 400 拒绝。
        if not background:
            return await _passthrough_continue(
                workflow=workflow,
                run_id=run_id,
                session_id=session_id,
                step_requirements=parsed_requirements,
                background_tasks=background_tasks,
            )

        # ── background 分支：抢 continue 锁，保证并发 /continue 仅一个续跑
        owner = make_continue_lock_owner()
        if not await try_acquire_continue_lock(run_id, owner):
            # 抢输：另一 pod/请求已在续跑。续跑 SSE 流只能由真正在续跑的 pod 产出，
            # 本 pod 无流可透传，返回 202 in_progress + last_event_index 让前端走 /resume。
            return JSONResponse(
                status_code=202,
                content=_ContinueBackgroundAccepted(
                    run_id=run_id,
                    session_id=session_id,
                    status="in_progress",
                    last_event_index=await _get_last_event_index(run_id),
                ).model_dump(),
            )

        # 在返回响应前启动 task，确保客户端在响应头或首事件后断开时续跑仍已接管。
        # detached task 持有副本引用直至续跑终态，副本生命周期与请求解耦。
        try:
            handle = workflow.start_background_continue(
                run_id=run_id,
                session_id=session_id,
                step_requirements=parsed_requirements,
                continue_lock_owner=owner,
                stream_to_client=stream,
                user_id=effective_user_id,
                background_tasks=background_tasks,
            )
        except Exception:
            from utils.continue_lock import release_continue_lock

            await release_continue_lock(run_id, owner)
            raise

        if stream:
            if handle.subscription is None:
                raise RuntimeError("background continue SSE subscription was not created")
            return StreamingResponse(
                handle.subscription.iter_sse(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "X-Accel-Buffering": "no",
                },
            )

        # background=True, stream=False：同一 detached runner 完整消费事件管道，
        # 仅不创建原始 SSE 订阅，端点立即返回 202。
        return JSONResponse(
            status_code=202,
            content=_ContinueBackgroundAccepted(
                run_id=run_id,
                session_id=session_id,
                status="continued",
                last_event_index=await _get_last_event_index(run_id),
                ).model_dump(),
            )

    return router


async def _passthrough_continue(
    *, workflow, run_id, session_id, step_requirements, background_tasks,
):
    """非 background 分支：透传 agno 原生同步 SSE 续跑语义。

    调 ``acontinue_run(background=False, stream=True)``，由 super 的
    ``_acontinue_execute_stream`` 走原生事件对象流，``format_sse_event`` 格式化 yield。
    与 agno 原生 ``workflow_continue_response_streamer`` 一致：执行循环不做传输，
    每个事件先经 ``_apublish_stream_event`` 写入事件流（重连 / ``/resume`` 可见），
    再推给本次连接。

    ``stream=false`` 已在端点校验处返回 400（非流式续跑下线），故本函数无该分支。
    """
    from agno.os.utils import format_sse_event
    from agno.run.workflow import WorkflowRunOutput

    async def _stream():
        run_response = await workflow.acontinue_run(
            run_id=run_id,
            session_id=session_id,
            step_requirements=step_requirements,
            stream=True,
            stream_events=True,
            background_tasks=background_tasks,
            background=False,
        )
        async for chunk in run_response:
            if not isinstance(chunk, WorkflowRunOutput):
                # 框架发布入口（agno 原生 continue 流同款调用）；失败只告警、不中断续跑。
                await workflow._apublish_stream_event(chunk, run_id)
            yield format_sse_event(chunk)

    return StreamingResponse(_stream(), media_type="text/event-stream")


__all__ = ["get_continue_background_router"]
