# coding=utf-8
"""把 ``GET /sessions/{session_id}/runs`` 的「读取 + 构建 + 编码」全链路移入线程。

=== 要解决的问题 ===

该端点是 async 处理器（``agno/os/routers/session/session.py`` 的
``get_session_runs``，3.1.2 下约 681 行起），但本项目注册的是**同步**
``PostgresDb``（``configuration.DbConfiguration.get_db``）。

agno 3.1.2 已把其中的**读库**移入线程池：路由委托
``agno.os.services.sessions.get_session_runs``，后者在 ``_get_session_dict`` 里用
``starlette.concurrency.run_in_threadpool`` 执行 ``db.get_session``。但线程只包住
了这一步——逐 run 的 ``RunSchema`` / ``TeamRunSchema`` / ``WorkflowRunSchema``
``from_dict`` 构建、``model_dump(mode="json")``、JSON 编码，以及 FastAPI 在处理器
返回后的 ``response_model`` 校验与响应渲染，仍全部跑在事件循环线程上。本项目读取
的会话常有数十个 run、数 MB JSON，这些 CPU 段依旧会占满循环，SSE 推流出现秒级
延迟。

因此本模块在框架已线程化读取的基础上再往前走一步：在**一次**
``asyncio.to_thread`` 里完成「读库 → 构建 schema → 编码 JSON」并直接返回预编码的
``Response``，事件循环上只剩一次 await。换言之，3.1.2 下本模块不再是「把读库搬出
循环」的补丁，而是「把构建与编码也搬出循环 + 给整条链路设并发上限」的增益。

=== 为什么编码也必须一起搬进线程 ===

只把读库放进线程、仍返回 Pydantic 模型（B 变体）只有约一半收益：FastAPI 在处理
函数 return 之后，仍会在事件循环上做 ``response_model`` 校验（``field.validate``）、
``field.serialize`` 与响应渲染（``fastapi/routing.py`` 的 ``serialize_response``）。
因此本模块的端点直接返回**预编码**的 ``Response``：FastAPI 见到返回值是
``Response`` 实例就跳过整条序列化管线（``fastapi/routing.py``：
``if isinstance(raw_response, Response)``），循环上只剩一次
``await asyncio.to_thread``。

2.6.20 时代曾用 ``src/tmp`` 下的一次性只读脚本量化过收益（同一进程内交替探测、
各 5 次，三次运行的滞后中位数区间；当时读库也在循环上）：2.7MB 响应会话循环最大
滞后中位 97~117ms → 26~33ms，端到端 102~122ms → 82~94ms；6.6MB 会话 176~229ms →
45~66ms，181~229ms → 128~178ms（该环境下空响应路由的心跳噪声地板约 10ms）。
3.1.2 已把读库移入线程，本模块的增量只剩构建与编码，量级小于上述数字，方向不变；
该脚本未入库。

代价是这次跳过了 ``response_model`` 的运行时校验。为保持语义等价，同步构建函数里
显式用 ``model_dump(mode="json", exclude_none=True)`` 对齐 FastAPI 的
``response_model_exclude_none=True`` + ``by_alias=True`` 序列化参数（这些 schema
没有字段别名，故无需传 ``by_alias``）。

=== 为什么还要给线程化读取设并发上限 ===

把读库放进工作线程解决了循环阻塞，但并发度变成由事件循环的**默认线程池**决定
（本机 12 核 → 16 线程，核多时最多 32），而 DB 侧是**共享**连接池：agno
``PostgresDb`` 用 ``create_engine`` 默认参数建 ``QueuePool``（``pool_size=5`` +
``max_overflow=10`` = 15 条），且与 workflow 落库等写路径共用同一引擎
（``configuration.DbConfiguration.get_db`` 全进程缓存同一实例）。不设限时，突发读会把
连接占满，写路径跟着排队等连接，``pool_timeout`` 30 秒后直接 500。

因此补丁按连接池容量的一半建一个 ``asyncio.Semaphore``（见
``_resolve_read_concurrency``，下限 1、上限 16）。超出上限的请求只等在信号量上——
在事件循环上 await，既不占线程也不占连接，循环继续服务 SSE；默认线程池也不会被本
端点占满，``agent_mailbox`` drain 等其他 ``to_thread`` 调用不受影响。

=== 为什么用路由替换而不是改 site-packages ===

``.venv/Lib/site-packages`` 属于第三方包，不允许改。这里按
``utils/json_codec.apply_fastapi_json_response`` 的既有模式，在应用启动、所有路由
注册完成后就地替换目标路由的处理器：

1. 按 ``operation_id == "get_session_runs"`` 定位 ``APIRoute``（不按路径匹配，
   避免与 ``/sessions/{session_id}/runs/{run_id}`` 混淆）；
2. 换 ``route.endpoint`` 后**必须**用 ``get_dependant`` 重建 ``route.dependant``：
   ``APIRoute.__init__`` 里依赖树是由旧 endpoint 的签名构建的，只换 endpoint 不生效
   （路径/查询参数仍按旧签名解析）；
3. 重建时要用 ``route.dependencies`` 把路由级依赖补回去，否则 session router 上的
   鉴权 ``Depends`` 会失效；
4. 再 ``route.app = request_response(route.get_route_handler())``。必须用 FastAPI
   自己的 ``request_response``（会往 scope 写 ``fastapi_inner_astack``），
   Starlette 的同名函数没有这一步。

``response_model`` 等 OpenAPI 声明原样保留，故文档不变。与 json_codec 的响应类替换
互不冲突：那条路径对「处理器直接返回 ``Response``」的路由本就不生效。

=== 并发纪律 ===

同步构建函数内**禁止 await**，也**禁止跨线程持有连接/事务**：一次 ``to_thread``
调用就是一次完整的读操作（连接在函数内取、用完即还），与
``agent_mailbox/store.py`` 顶部注释的约束一致（连接对象不可在线程之间传递，跨
``await`` 持锁会破坏线程安全）。

=== 本次范围外的残留 ===

- ``resolve_db_and_scope`` 在传了 ``table`` 查询参数时会同步调用 ``table_exists``
  （3.1.2 的 ``agno.os.utils.get_db`` 仍如此，非本次引入），仍有一小段 DB 调用留在
  事件循环上；
- 响应体最终仍要在事件循环上交给客户端，且 orjson / pydantic_core 编解码不释放
  GIL，工作线程的 CPU 段会与循环争抢 CPU，所以滞后不会降到零。列表视图瘦身（去掉
  ``events`` / ``messages`` 等）能把这段残余进一步压小，另行评估；
- 单 run 端点 ``/sessions/{session_id}/runs/{run_id}`` 是同类问题，另行处理。
"""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Optional, Union

from agno.db.base import AsyncBaseDb, BaseDb, SessionType
from agno.db.utils import detect_session_type
from agno.os.auth import get_auth_token_from_request
from agno.os.middleware.user_scope import resolve_db_and_scope
from agno.os.schema import RunSchema, TeamRunSchema, WorkflowRunSchema
from agno.remote.base import RemoteDb
from agno.utils.log import log_error, log_exception, log_info
from fastapi import HTTPException, Path, Query, Request, Response
from fastapi.dependencies.models import Dependant
from fastapi.dependencies.utils import (
    # 私有名，但正是 APIRoute.__init__ 用来算 body_field 的同一函数，
    # 复用它比重写一份判据更不容易走样。pyproject 精确锁定 fastapi 版本，
    # 升级导致的改名会在启动导入时立刻暴露。
    _should_embed_body_fields,
    get_body_field,
    get_dependant,
    get_flat_dependant,
    get_parameterless_sub_dependant,
)
from fastapi.routing import APIRoute
# 与 utils/json_codec 同样必须用 FastAPI 自己的 request_response，原因见模块说明。
from fastapi.routing import request_response

from extensions.projections import project_data_sync as scrub
from utils.json_codec import json_dumps_bytes

# 目标端点的 operation_id（GET /sessions/{session_id}/runs）。按它定位比按路径更稳：
# 路径里既有一层也有两层的 ``/runs`` 端点。
TARGET_OPERATION_ID = "get_session_runs"

# 替换时需要改动、失败时需要回滚的路由属性（``_`` 前缀两个是 FastAPI 的内部字段，
# 由 ``APIRoute.__init__`` 从 endpoint 签名推导，必须一起重建）。
_SWAPPED_ATTRS = (
    "endpoint",
    "dependant",
    "_flat_dependant",
    "_embed_body_fields",
    "body_field",
    "app",
)

# dbs 字典的类型别名，与 agno session router 工厂的入参一致。
DbsMap = dict[str, list[Union[BaseDb, AsyncBaseDb, RemoteDb]]]

# 线程化读取的并发上限取值区间。上限按连接池容量的一半推导，理由见模块说明；
# 取不到连接池信息（非 QueuePool、DB 未建引擎）时用默认值。
MIN_READ_CONCURRENCY = 1
MAX_READ_CONCURRENCY = 16
DEFAULT_READ_CONCURRENCY = 8


def build_session_runs_response(
    db: Union[BaseDb, AsyncBaseDb, RemoteDb],
    session_id: str,
    session_type: Optional[SessionType],
    user_id: Optional[str],
    created_after: Optional[int],
    created_before: Optional[int],
) -> Response:
    """同步完成「读库 → 类型探测 → 时间戳过滤 → 构建 schema → JSON 编码」。

    本函数在 ``asyncio.to_thread`` 的线程里运行，因此内部**不允许出现 await**，
    也不允许跨调用持有连接或事务（见模块说明的并发纪律）。

    分支逻辑对齐 agno 3.1.2 的 ``agno.os.services.sessions.get_session_runs`` /
    ``classify_session_run``：agent 会话全部转 ``RunSchema``；team 会话按
    ``agent_id`` / ``team_id`` 逐 run 分派，两者都没有的 run 被丢弃；workflow 会话按
    ``workflow_id`` / ``team_id`` / 兜底分派。时间戳过滤同样只在「边界与
    ``created_at`` 都非 None」时比较（0 是合法 epoch 时间戳，不能当未设置）。

    Args:
        db: 同步 DB 实例（``AsyncBaseDb`` 不在此函数的支持范围内，调用方需先探测）。
        session_id: 会话 ID。
        session_type: 调用方显式指定的会话类型；None 时由 ``detect_session_type`` 探测。
        user_id: 用户隔离作用域内的 user_id（``resolve_db_and_scope`` 的返回值）。
        created_after: 仅保留 ``created_at >= created_after`` 的 run（Unix 秒，0 有效）。
        created_before: 仅保留 ``created_at <= created_before`` 的 run（Unix 秒，0 有效）。

    Returns:
        预编码的 ``application/json`` 响应。无 run 或过滤后为空时响应体为 ``[]``。

    Raises:
        HTTPException: 会话不存在时 404；会话类型非法时 400。同步函数里抛出的
            ``HTTPException`` 会穿透 ``to_thread`` 交给 FastAPI 的异常处理器。
    """
    session = db.get_session(
        session_id=session_id,
        session_type=session_type,
        user_id=user_id,
        deserialize=False,
    )

    if not session:
        raise HTTPException(status_code=404, detail=f"Session with ID {session_id} not found")

    if session_type is None:
        detected = detect_session_type(session if isinstance(session, dict) else {})
        session_type = SessionType(detected)

    runs = session.get("runs")
    if not runs:
        return _json_response([])

    # 按时间戳过滤（与 agno 3.1.2 服务层一致：过滤仍在 Python 侧，未下推 DB）。
    # 边界与 ``created_at`` 都用 ``is not None`` 判断：0 是合法 epoch 时间戳，用真值
    # 判断会把 ``created_after=0`` / ``created_before=0`` 当成"未传"，也会把
    # ``created_at=0`` 的 run 当成"无时间戳"而错误保留。``created_at`` 缺失的 run 保留。
    filtered_runs = []
    for run in runs:
        run_created_at = run.get("created_at")
        if created_after is not None and run_created_at is not None and run_created_at < created_after:
            continue
        if created_before is not None and run_created_at is not None and run_created_at > created_before:
            continue

        # 出站清洗：run 行可能夹带记忆提供的内部凭据（会话状态副本、事件载荷里的会话
        # 状态等，**任意层级**）。这里按整份 run 清洗而不是逐个已知载体，是因为载体由
        # 框架版本决定、点名清单必然滞后；清洗是只读的（干净数据直接返回原对象，不复制），
        # 也不影响上面的时间戳过滤。
        filtered_runs.append(scrub(run))

    if not filtered_runs:
        return _json_response([])

    run_payloads: list[Any] = []

    if session_type == SessionType.AGENT:
        run_payloads = [RunSchema.from_dict(run) for run in filtered_runs]
    elif session_type == SessionType.TEAM:
        for run in filtered_runs:
            if run.get("agent_id") is not None:
                run_payloads.append(RunSchema.from_dict(run))
            elif run.get("team_id") is not None:
                run_payloads.append(TeamRunSchema.from_dict(run))
    elif session_type == SessionType.WORKFLOW:
        for run in filtered_runs:
            if run.get("workflow_id") is not None:
                run_payloads.append(WorkflowRunSchema.from_dict(run))
            elif run.get("team_id") is not None:
                run_payloads.append(TeamRunSchema.from_dict(run))
            else:
                run_payloads.append(RunSchema.from_dict(run))
    else:
        raise HTTPException(status_code=400, detail=f"Invalid session type: {session_type}")

    # mode="json" 负责 datetime 等类型的 JSON 化，exclude_none 对齐路由上的
    # response_model_exclude_none=True。这一步与随后的编码是本次要搬离事件循环的主体。
    body = [payload.model_dump(mode="json", exclude_none=True) for payload in run_payloads]
    return _json_response(body)


def _json_response(payload: Any) -> Response:
    """把已 JSON 化的对象编码成紧凑 UTF-8 响应体。"""
    return Response(content=json_dumps_bytes(payload), media_type="application/json")


def _resolve_read_concurrency(dbs: DbsMap) -> int:
    """按 dbs 里 DB 连接池的容量推导本端点的读取并发上限。

    取所有连接池中最小容量的 1/2（容量最小的那个最先被打满，按它设限最保守），
    并把结果夹到 ``[MIN_READ_CONCURRENCY, MAX_READ_CONCURRENCY]``。

    agno 3.1.2 的 ``PostgresDb`` 仍以 ``create_engine`` 默认参数建 ``QueuePool``
    （``db_engine.pool``，``size()`` 可取），因此正常部署能取到容量；换引擎或连接池
    实现导致取不到时回落默认值，不影响启动。

    Args:
        dbs: ``AgentOS.dbs``。

    Returns:
        并发上限。取不到连接池容量时返回 ``DEFAULT_READ_CONCURRENCY``。
    """
    capacities: list[int] = []
    for db_list in (dbs or {}).values():
        for db in db_list or []:
            pool = getattr(getattr(db, "db_engine", None), "pool", None)
            size = getattr(pool, "size", None)
            if not callable(size):
                continue
            try:
                # 最大溢出数没有公开 getter（QueuePool 只有 _max_overflow），
                # 取不到就只按 pool_size 算。
                capacities.append(int(size()) + int(getattr(pool, "_max_overflow", 0) or 0))
            except Exception:  # noqa: BLE001 - 推导失败只影响上限取值，不该影响启动
                continue

    if not capacities:
        return DEFAULT_READ_CONCURRENCY
    return max(MIN_READ_CONCURRENCY, min(MAX_READ_CONCURRENCY, min(capacities) // 2))


def _build_endpoint(dbs: DbsMap) -> Callable[..., Any]:
    """构造线程化端点，闭包捕获构造 session router 用的同一份 ``dbs`` 字典。

    Args:
        dbs: ``AgentOS.dbs``，键为 db_id、值为该 id 下的 DB 列表。

    Returns:
        签名与 agno 3.1.2 原 ``get_session_runs`` 一致的 async 端点函数。
    """
    # 并发上限在补丁期算一次：它依赖 DB 连接池容量，运行期不会变。
    read_concurrency = _resolve_read_concurrency(dbs)
    read_slots = asyncio.Semaphore(read_concurrency)
    log_info(
        f"会话 runs 端点读取并发上限={read_concurrency}"
        f"（按 DB 连接池容量的一半，其余留给写路径）"
    )

    async def get_session_runs_threaded(
        request: Request,
        session_id: str = Path(description="Session ID to get runs from"),
        session_type: Optional[SessionType] = Query(
            default=None,
            description="Session type (agent, team, or workflow). If not provided, auto-detected from session data.",
            alias="type",
        ),
        user_id: Optional[str] = Query(default=None, description="User ID to query runs from"),
        created_after: Optional[int] = Query(
            default=None,
            description="Filter runs created after this Unix timestamp (epoch time in seconds)",
        ),
        created_before: Optional[int] = Query(
            default=None,
            description="Filter runs created before this Unix timestamp (epoch time in seconds)",
        ),
        db_id: Optional[str] = Query(default=None, description="Database ID to query runs from"),
        table: Optional[str] = Query(default=None, description="Table to query runs from"),
    ) -> Any:
        """读取会话的 runs 列表。

        参数含义与 agno 3.1.2 原端点一致（描述文案也逐字保留，保证 OpenAPI 不变）。
        非 RemoteDb 分支把整个「读取 + 构建 + 编码」交给线程池，并在信号量上排队
        （上限见 ``_resolve_read_concurrency``，避免把共享的 DB 连接池占满）；
        RemoteDb 分支保持原样：由远端算好并返回结构化结果，再走 FastAPI 的
        response_model 序列化，不占本地连接。
        """
        db, effective_user_id = await resolve_db_and_scope(request, dbs, db_id, table, fallback_user_id=user_id)

        if isinstance(db, RemoteDb):
            auth_token = get_auth_token_from_request(request)
            headers = {"Authorization": f"Bearer {auth_token}"} if auth_token else None
            return await db.get_session_runs(
                session_id=session_id,
                session_type=session_type,
                user_id=effective_user_id,
                created_after=created_after,
                created_before=created_before,
                db_id=db_id,
                table=table,
                headers=headers,
            )

        # 超限时只在这里 await：不占线程、不占连接，事件循环继续跑其他任务。
        async with read_slots:
            return await asyncio.to_thread(
                build_session_runs_response,
                db,
                session_id,
                session_type,
                effective_user_id,
                created_after,
                created_before,
            )

    return get_session_runs_threaded


def _has_async_db(dbs: DbsMap) -> bool:
    """判断 dbs 字典里是否注册了异步 DB。

    同步构建函数不能 await ``AsyncBaseDb.get_session``。本项目注册的是同步
    ``PostgresDb``，但 ``configuration.DbConfiguration`` 支持按 URL 识别
    ``AsyncPostgresDb``：那种部署下不能替换（否则 ``get_session`` 返回协程，
    端点必然 500），放弃替换并告警，保持 agno 原端点的行为。
    """
    for db_list in (dbs or {}).values():
        for db in db_list or []:
            if isinstance(db, AsyncBaseDb):
                return True
    return False


def _rebuild_dependant(route: APIRoute, endpoint: Callable[..., Any]) -> Dependant:
    """按 ``APIRoute.__init__`` 的做法为新端点重建依赖树。

    逐项对照 fastapi 0.128.5 的 ``APIRoute.__init__``：``get_dependant`` 的
    ``scope="function"``、路由级依赖的插入顺序、``_flat_dependant`` /
    ``_embed_body_fields`` / ``body_field`` 的推导方式一致。

    Args:
        route: 被替换的目标路由（用于取路径与路由级依赖）。
        endpoint: 新的端点函数。

    Returns:
        与 ``APIRoute.__init__`` 等价的新 ``Dependant``。
    """
    dependant = get_dependant(path=route.path_format, call=endpoint, scope="function")
    # 路由级依赖（session router 上的鉴权 Depends）挂在 route.dependencies 上，
    # 不在 endpoint 签名里，必须按同样的顺序补回，否则替换后鉴权失效。
    for depends in route.dependencies[::-1]:
        dependant.dependencies.insert(
            0,
            get_parameterless_sub_dependant(depends=depends, path=route.path_format),
        )
    return dependant


def apply_session_runs_threaded(app: Any, dbs: DbsMap) -> int:
    """把 ``GET /sessions/{session_id}/runs`` 的处理器替换为线程化端点。

    必须在所有路由注册完成之后调用（本项目在 ``configure_json_codec(app)`` 之后）。
    替换同时给线程化读取设并发上限（按 DB 连接池容量推导，见
    ``_resolve_read_concurrency``），避免突发读占满与写路径共享的连接池。
    替换失败时回滚全部被改动的属性并保留原处理器，与
    ``utils/json_codec.apply_fastapi_json_response`` 一样不让路由处于半改状态。

    Args:
        app: FastAPI 应用实例。
        dbs: 构造 agno session router 时使用的 dbs 字典（即 ``AgentOS.dbs``）。
            端点拿不到原工厂闭包，需要它来解析 ``db_id`` / ``table``。

    Returns:
        被替换的路由条数（正常为 1；未找到目标路由或存在异步 DB 时为 0）。
    """
    if _has_async_db(dbs):
        log_error(
            "检测到异步 DB，跳过会话 runs 端点的线程化替换："
            "同步构建函数无法 await AsyncBaseDb.get_session，保留 agno 原端点"
        )
        return 0

    endpoint = _build_endpoint(dbs)
    replaced = 0
    for route in list(getattr(getattr(app, "router", None), "routes", []) or []):
        if not isinstance(route, APIRoute) or route.operation_id != TARGET_OPERATION_ID:
            continue

        # endpoint 变了，dependant / body_field 都要按新签名重建；
        # response_model 等声明不动，OpenAPI 保持不变。
        rollback = {name: getattr(route, name) for name in _SWAPPED_ATTRS}
        try:
            route.endpoint = endpoint
            route.dependant = _rebuild_dependant(route, endpoint)
            flat_dependant = get_flat_dependant(route.dependant)
            setattr(route, "_flat_dependant", flat_dependant)
            embed_body_fields = _should_embed_body_fields(flat_dependant.body_params)
            setattr(route, "_embed_body_fields", embed_body_fields)
            route.body_field = get_body_field(
                flat_dependant=flat_dependant,
                name=route.unique_id,
                embed_body_fields=embed_body_fields,
            )
            route.app = request_response(route.get_route_handler())
        except Exception as exc:  # noqa: BLE001 - 单条路由失败不应中断启动
            for name, value in rollback.items():
                setattr(route, name, value)
            log_exception(f"替换路由 {getattr(route, 'path', '?')} 的处理器失败: {exc}")
            continue

        replaced += 1
        log_info(f"会话 runs 端点已线程化: {route.methods} {route.path}")

    if replaced == 0:
        log_error(f"未找到 operation_id={TARGET_OPERATION_ID} 的路由，会话 runs 端点未线程化")
    return replaced


__all__ = ["apply_session_runs_threaded"]
