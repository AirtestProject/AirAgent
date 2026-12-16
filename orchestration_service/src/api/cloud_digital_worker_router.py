# coding=utf-8
"""云端数字员工预置路由工厂。

使用工厂函数返回已配置 ``POST`` 端点的
``APIRouter``，在 ``full_app.py`` 中通过 ``app.include_router`` 挂载
（``/api/skill_digital_worker`` 为全新路径，无原生同路径冲突，无需 prepend 覆盖）。

端点流程：接收 JSON 载荷（数字员工 id + skill 列表）→ 基本字段校验（缺失返回
400）→ 同一数字员工已有预置任务进行中时返回 409（in-flight 去重，基于 Redis，
多 pod 部署共享同一锁）→ 后台启动 ``CloudAgentSandbox.provision``（不阻塞
HTTP），依次执行创建沙箱 → 下载 skills → 后台启动 claude code agent 三步，端点立即
返回 202。
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from digital_worker.provisioning import acquire as acquire_inflight, provision_worker
from webapi.models import SkillsResponse

if TYPE_CHECKING:
    from sandbox.cloud_agent_sandbox import CloudAgentSandbox

# 端点路径。对外路径暂时保留旧名，待端点统一改名时一并调整。
CLOUD_DIGITAL_WORKER_PATH = "/api/skill_digital_worker"

# 后台预置任务集合，防止被 GC 回收（与 agno _workflow_background_tasks 同思路）。
_provision_background_tasks: set[asyncio.Task[None]] = set()


class CloudDigitalWorkerRequest(BaseModel):
    """``POST /api/skill_digital_worker`` 请求体。

    Args:
        digital_worker_id: 数字员工 id，兼作沙箱 user_id（决定索引名与复用）。
        skills: skill 列表，格式对齐 ``SkillsResponse``（url 为 zip 下载地址）。
        cli: 数字员工使用的 coding agent cli，
            决定预置时启动哪个 agno agent wrapper 及 agent_url 路径。
    """

    digital_worker_id: str = Field(..., description="数字员工 id")
    skills: list[SkillsResponse] = Field(default_factory=list, description="skill 列表")
    cli: str = Field(
        default="claudecode",
        description="使用的 coding agent cli",
    )


class CloudDigitalWorkerAccepted(BaseModel):
    """``POST /api/skill_digital_worker`` 立即返回的响应体。

    202 时 ``status="accepted"``；409（in-flight 去重拒绝）时复用本模型，
    ``status="conflict"``，``task_id`` 为进行中任务的任务 id。
    """

    status: str
    digital_worker_id: str
    task_id: str


def get_cloud_digital_worker_router(
    wrapper: CloudAgentSandbox | None = None,
) -> APIRouter:
    """构造云端数字员工预置路由。

    Args:
        wrapper: ``CloudAgentSandbox`` 实例，端点据此执行预置流程。
            None 时惰性构造默认实例（self profile + 默认镜像）。

    Returns:
        已配置 ``POST /api/skill_digital_worker`` 路由的 APIRouter。
    """
    router = APIRouter(tags=["CloudDigitalWorker"])

    @router.post(
        CLOUD_DIGITAL_WORKER_PATH,
        summary="预置云端数字员工：创建沙箱并下发 skills、启动 agent",
        description=(
            "接收数字员工 id 与 skill 列表，后台异步依次执行：\n"
            "1. 在 self 配置上创建挂存储的沙箱（按 digital_worker_id 复用，PVC 持久化）；\n"
            "2. 把每个 skill 覆盖式下载解压到沙箱 /app/project/.claude/skills 目录；\n"
            "3. 若上一次运行的 coding agent 进程仍在，终结其整个进程树；\n"
            "4. 按 cli 后台启动对应 agno agent wrapper（沙箱内命令立即返回，不等待 agent 退出）。\n\n"
            "请求体为 JSON：\n"
            "- ``digital_worker_id``（必填，数字员工 id）：兼作沙箱 user_id。\n"
            "- ``skills``（必填，skill 列表）：格式对齐 ``SkillsResponse``，"
            "每项含 skill_id / skill_name / url(zip) / version。\n"
            "- ``cli``（可选，默认 claudecode）：使用的 coding agent cli。\n\n"
            "端点立即返回 202，预置流程在后台执行；可通过返回的 task_id 与"
            "数字员工对应日志观测结果。"
        ),
        responses={
            202: {"description": "预置任务已接受，后台执行中"},
            400: {"description": "digital_worker_id 为空或 skills 列表非法"},
            409: {"description": "同一 digital_worker_id 已有预置任务进行中（in-flight 去重）"},
            503: {"description": "员工沙箱已禁用，预置任务未受理"},
        },
    )
    async def _cloud_digital_worker_route(request: CloudDigitalWorkerRequest):
        nonlocal wrapper
        # 基本字段校验：digital_worker_id 为空返回 400，不静默失败
        digital_worker_id = request.digital_worker_id.strip()
        if not digital_worker_id:
            raise HTTPException(status_code=400, detail="digital_worker_id 不能为空")

        if wrapper is None:
            from sandbox.cloud_agent_sandbox import CloudAgentSandbox

            wrapper = CloudAgentSandbox()
        availability = wrapper.availability
        if not availability.enabled:
            return JSONResponse(status_code=503, content={
                "status": "unavailable",
                "code": "SANDBOX_DISABLED",
                "digital_worker_id": digital_worker_id,
                "reason": availability.reason,
            })

        # in-flight 去重（跨 pod）：基于 Redis SET NX EX 原子锁，锁键按
        # digital_worker_id 命名（见 digital_worker/provisioning）。已有进行中
        # 任务时拒绝重复请求（409，响应体带进行中任务 task_id 供查日志）；未配置
        # Redis 时降级为进程内去重（仅对本 pod 生效）。
        task_id = str(uuid4())
        acquired, in_flight_task_id = await acquire_inflight(
            digital_worker_id, task_id
        )
        if not acquired:
            return JSONResponse(
                status_code=409,
                content=CloudDigitalWorkerAccepted(
                    status="conflict",
                    digital_worker_id=digital_worker_id,
                    task_id=in_flight_task_id,
                ).model_dump(),
            )

        # 预置流程在后台执行，不阻塞 HTTP 请求。
        task = asyncio.create_task(
            provision_worker(
                digital_worker_id=digital_worker_id,
                task_id=task_id,
                skills=request.skills,
                cli=request.cli,
                wrapper=wrapper,
            ),
            name=f"cloud-digital-worker-{task_id}",
        )
        _provision_background_tasks.add(task)
        task.add_done_callback(_provision_background_tasks.discard)

        return JSONResponse(
            status_code=202,
            content=CloudDigitalWorkerAccepted(
                status="accepted",
                digital_worker_id=digital_worker_id,
                task_id=task_id,
            ).model_dump(),
        )

    return router


__all__ = ["CLOUD_DIGITAL_WORKER_PATH", "get_cloud_digital_worker_router"]
