"""
Agno 服务通信层

封装与 Agno 的所有网络交互（SSE / WebSocket / HTTP），
不依赖 Django Consumer，通过 async generator 向调用方 yield 事件。

调用方（consumers.py）负责：DB 操作、前端消息转发。
"""

import json
import asyncio
import logging
from typing import AsyncIterator, Optional

import httpx
import websockets

from aiplatform import settings
from channels.db import database_sync_to_async
from agent.utils.session_commons import mark_context_messages_consumed, mark_session_failed

logger = logging.getLogger(__name__)


# ═════════════════════════════════════════════════════════════════════════════
# 常量
# ═════════════════════════════════════════════════════════════════════════════

# WebSocket 模式终态事件（workflow 类型）
TERMINAL_EVENTS = frozenset({

})

# SSE 模式终态事件（agent / team 类型）
SSE_TERMINAL_EVENTS = frozenset({

})

# SSE 模式错误事件子集
ERROR_EVENTS = frozenset({"RunError", "WorkflowError"})

# HIL 暂停事件名集合：与 consumers.py 的暂停判定保持一致。
# Agno 同时可能抛 RunPaused（workflow 级）或 StepExecutorPaused（step 级），
# 二者均代表 workflow 已挂起、需要 HITL 介入。
HIL_PAUSE_EVENTS = frozenset({"RunPaused", "StepExecutorPaused"})


def is_main_agent_pause(event_name: str, obj: dict) -> bool:
    """是否为 HIL 暂停事件（``RunPaused`` / ``StepExecutorPaused``）。

    consumers.py 的事件流处理与 stream_continue 等 SSE 消费者共享此判定，
    避免暂停语义在多处出现不一致的字符串字面量。
    """
    if (
        event_name == "StepExecutorPaused"
        and obj.get("workflow_id") == settings.AGNO_WORKFLOW_ID
        and ":" not in obj.get("run_id", "")  # 排除单 worker run_id 格式
    ):
        return True
    return False


# Agno Host Header：用于 Ingress 路由（当 AGNO_BASE_URL 使用集群内部地址时）
_AGNO_HOST_HEADER = getattr(settings, 'AGNO_HOST_HEADER', '') or ''


def _build_headers(extra: dict = None) -> dict:
    """构建 HTTP 请求 headers，自动附加 Host header（如已配置 AGNO_HOST_HEADER）。

    当 AGNO_BASE_URL 使用集群内部地址（如 ingress-nginx-controller.ingress-nginx.svc.cluster.local）
    访问 Ingress 时，需要设置 Host header 为 Ingress 域名，使 Nginx 能匹配正确的 server block
    并应用 upstream-hash-by 等路由策略。
    """
    headers = {}
    if _AGNO_HOST_HEADER:
        headers["Host"] = _AGNO_HOST_HEADER
    if extra:
        headers.update(extra)
    return headers


# SSE 模式下不需要后端识别终态事件：
# Agno 的 /runs 端点（agno.os.routers.workflows.router）在工作流 async generator
# 耗尽 / 异常 / 取消时都会通过 finally + sentinel 关闭 SSE 流，FastAPI 自动结束响应。
# 详见 env: agno/workflow/workflow.py:_arun_background_stream finally 块。
# 这里留空，避免误把内层 RunCompleted（子 Agent / 子 step）当作整体结束。
SSE_TERMINAL_EVENTS = frozenset()
# 工具函数
# ═════════════════════════════════════════════════════════════════════════════

def get_run_mode_id() -> str:
    """根据 settings.AGNO_MODE 返回对应的 workflow_id / team_id。"""
    if settings.AGNO_MODE == "teams":
        return settings.AGNO_TEAM_ID
    return settings.AGNO_WORKFLOW_ID


def infer_agent_type(agent_url: str) -> str:
    """
    通过 agent_url 路径模式推断 agent 类型。

    - /agents/    → "agent"
    - /teams/     → "team"
    - /workflows/ → "workflow"
    - 均不匹配   → "workflow"（回退默认值）
    """
    if not agent_url:
        return "workflow"
    url_lower = agent_url.lower()
    if "/agents/" in url_lower:
        return "agent"
    if "/teams/" in url_lower:
        return "team"
    return "workflow"


def parse_message(raw: str) -> dict | None:
    """
    解析 Agno 消息，兼容纯 JSON 和 SSE 两种格式。

    - 纯 JSON:  {"event": "WorkflowStarted", ...}
    - SSE 格式: event: WorkflowStarted\\ndata: {"event": ...}
    """
    # 1. 优先直接 JSON
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        pass

    # 2. SSE 格式
    event_type = None
    json_str = None
    for line in raw.splitlines():
        line = line.strip()
        if line.startswith("event: "):
            event_type = line[7:].strip()
        elif line.startswith("data: "):
            json_str = line[6:].strip()

    if not json_str or json_str == "[DONE]":
        return None
    try:
        obj = json.loads(json_str)
        if event_type and not obj.get("event") and not obj.get("type"):
            obj["event"] = event_type
        return obj
    except json.JSONDecodeError:
        return None


def http_to_ws_url(url: str) -> str:
    """将 HTTP(S) URL 转为 WS(S) 协议并追加 /ws 路径。"""
    return url.replace("https://", "wss://").replace("http://", "ws://").rstrip("/") + "/ws"


def parse_agent_url_for_ws(agent_url: str) -> tuple:
    """
    从 agent_url 中解析出正确的 WebSocket URL 和资源 ID。

    Agno AgentOS 的 WebSocket 路由是统一路径（不含资源 ID）：
      - Agent:   /agents/ws        （不是 /agents/{agent_id}/ws）
      - Team:    /teams/ws
      - Workflow: /workflows/ws

    资源 ID（workflow_id / team_id / agent_id）通过 WebSocket 消息体传递。

    Args:
        agent_url: 形如 "http://host:port/workflows/content-pipeline"

    Returns:
        (ws_url, resource_id): 如 ("ws://host:port/workflows/ws", "content-pipeline")
    """
    url = agent_url.rstrip("/")
    # 分离最后一段作为 resource_id，倒数第二段是 resource_type
    # http://host:port/workflows/content-pipeline → resource_id="content-pipeline"
    parts = url.rsplit("/", 1)
    if len(parts) == 2:
        base_url = parts[0]       # http://host:port/workflows
        resource_id = parts[1]    # content-pipeline
    else:
        base_url = url
        resource_id = ""

    ws_url = base_url.replace("https://", "wss://").replace("http://", "ws://") + "/ws"

    return ws_url, resource_id


def build_sse_payload(agno_msg: dict) -> dict:
    """
    从 agno_msg 中提取 SSE /runs 请求所需的 payload 字段。

    注意：Agno AgentOS 的 /runs 端点要求 multipart/form-data 格式，
    因此返回的 dict 应作为 httpx 的 data= 参数使用（而非 json=）。
    布尔值需转为字符串 "true"/"false"；dict / list 需 JSON 序列化为字符串。

    透传字段：
      - 标量: ``message``, ``session_id``, ``user_id``, ``model``
      - dict/list: ``session_state``（Agno workflows router 在 ``request.state`` 中
        消费此字段；需 JSON 序列化为 form 字段。详见
        ``agno/os/routers/workflows/router.py``。注意是 ``session_state`` 而非
        ``session_data``）
    """
    payload = {"message": agno_msg.get("message") or "", "stream": "true"}
    for key in ("session_id", "user_id", "model"):
        if agno_msg.get(key):
            payload[key] = agno_msg[key]
    # session_state：Agno 端按 form 字段解析，必须 JSON 序列化为字符串
    session_state = agno_msg.get("session_state")
    if session_state:
        if isinstance(session_state, (dict, list)):
            payload["session_state"] = json.dumps(session_state, ensure_ascii=False)
        else:
            payload["session_state"] = session_state
    return payload


# ═════════════════════════════════════════════════════════════════════════════
# URL 构造工具函数
# ═════════════════════════════════════════════════════════════════════════════

def _append_session_id(url: str, session_id: str = "") -> str:
    """为 URL 附加 session_id 查询参数，供 nginx upstream_hash_by 路由到同一 Pod。"""
    if not session_id:
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}session_id={session_id}"


def build_sse_workflow_url(agent_url: str, session_id: str = "") -> str:
    """从 agent_url 构造 SSE /runs 端点 URL。

    Args:
        agent_url: 形如 "http://host:port/workflows/content-pipeline"
        session_id: 会话 ID，用于 nginx upstream_hash_by 路由到同一 Pod

    Returns:
        形如 "http://host:port/workflows/content-pipeline/runs?session_id=xxx"
    """
    url = f"{agent_url.rstrip('/')}/runs"
    return _append_session_id(url, session_id)


def build_resume_url(agent_url: str, run_id: str, session_id: str = "") -> str:
    """构造 SSE /resume 端点 URL。

    Args:
        agent_url: 形如 "http://host:port/workflows/content-pipeline"
        run_id: 工作流 run_id
        session_id: 会话 ID，用于 nginx upstream_hash_by 路由到同一 Pod

    Returns:
        形如 "http://host:port/workflows/content-pipeline/runs/{run_id}/resume?session_id=xxx"
    """
    base_url = settings.AGNO_BASE_URL.rstrip('/')
    service_url = (getattr(settings, 'AGNO_SERVICE_URL', '') or '').rstrip('/')
    agent_url = agent_url.rstrip('/')
    if service_url and agent_url.startswith(base_url + '/'):
        agent_url = service_url + agent_url[len(base_url):]
    url = f"{agent_url}/runs/{run_id}/resume"
    return _append_session_id(url, session_id)


# ═════════════════════════════════════════════════════════════════════════════
# SSE 流式通信（agent / team 类型）
# ═════════════════════════════════════════════════════════════════════════════

async def stream_sse(agent_url: str, agno_msg: dict,
                     log_tag: str = "Agno-SSE",
                     background: bool = False) -> AsyncIterator[dict]:
    """
    向 {agent_url}/runs 发起 SSE 流式请求，逐条 yield 解析后的事件 dict。

    Args:
        agent_url: Agent/Team/Workflow 的完整 URL
        agno_msg: 包含 message, session_id, user_id 等字段
        log_tag: 日志标签
        background: 是否以 background 模式启动（workflow 需设为 True，
                    使任务在 Agno 服务端后台运行，客户端断开不中止）

    特殊 yield 格式（调用方据此判断）：
      - 普通事件:  {"event": "...", ...}
      - 终态事件:  {"event": "RunCompleted"|"RunError"|..., ...}  （调用方需检查 SSE_TERMINAL_EVENTS）
      - 错误:      {"_agno_error": True, "event": "RunError", "content": "..."}

    Raises:
        httpx.TimeoutException, httpx.RequestError — 连接层异常由调用方处理
    """
    session_id = agno_msg.get("session_id", "")
    runs_url = _append_session_id(f"{agent_url.rstrip('/')}/runs", session_id)
    payload = build_sse_payload(agno_msg)
    if background:
        payload["background"] = "true"
    logger.info(f"[{log_tag}] POST {runs_url}, payload={json.dumps(payload, ensure_ascii=False)}")
    timeout = httpx.Timeout(
        getattr(settings, 'AGNO_SSE_TIMEOUT', 600.0),
        connect=30.0,
    )
    async with httpx.AsyncClient(timeout=timeout, headers=_build_headers()) as client:
        async with client.stream(
            "POST", runs_url, data=payload,
            headers={"Accept": "text/event-stream"},
        ) as resp:
            # 非 200 → yield 错误事件后返回
            if resp.status_code != 200:
                err_text = ""
                async for chunk in resp.aiter_text():
                    err_text += chunk
                    if len(err_text) > 500:
                        break
                # 将 session 中的 status 标记为 failed
                try:
                    await database_sync_to_async(
                        mark_session_failed)(session_id)
                except Exception as e:
                    logger.error(f"[{log_tag}] 标记 session {session_id} 为 failed 失败: {e}")
                error_msg = f"触发 run 失败: HTTP {resp.status_code}, {err_text[:500]}"
                logger.error(f"[{log_tag}] {error_msg}")
                yield {"_agno_error": True, "event": "RunError", "content": error_msg}
                return

            # 逐行读取 SSE 流
            async for raw_line in resp.aiter_lines():
                if not raw_line.strip():
                    continue
                obj = parse_message(raw_line)
                if obj:
                    yield obj
                    event_name = obj.get("event") or obj.get("type") or ""
                    if event_name in SSE_TERMINAL_EVENTS:
                        logger.info(f"[{log_tag}] 终态事件: {event_name}")
                        return


async def stream_sse_resume(agent_url: str, run_id: str,
                            last_event_index: int = None,
                            session_id: str = None,
                            log_tag: str = "Agno-Resume") -> AsyncIterator[dict]:
    """
    通过 POST 到 /resume 端点实现断线恢复，逐条 yield SSE 事件。

    Agno /resume 有三条路径：
      1. Run 仍活跃：先补发遗漏事件，再实时推送
      2. Run 已完成（在 buffer 中）：补发遗漏事件
      3. Run 已完成（在 DB 中）：从数据库回放

    Args:
        agent_url: workflow 完整 URL，如 "http://host:port/workflows/content-pipeline"
        run_id: 要恢复的 run_id
        last_event_index: 客户端最后收到的 event_index（0-based），None 表示从头获取
        session_id: 用于 DB fallback 路径

    特殊 yield 格式：
      - 元事件:   {"event": "replay"|"catch_up"|"subscribed", ...}
      - 普通事件: {"event": "...", "event_index": N, ...}
      - 终态事件: {"event": "WorkflowCompleted"|..., ...}
      - 错误:     {"_agno_error": True, "event": "ResumeError", "content": "..."}
    """
    resume_url = build_resume_url(agent_url, run_id, session_id=session_id or "")
    form_data = {}
    if last_event_index is not None:
        form_data["last_event_index"] = str(last_event_index)
    if session_id:
        form_data["session_id"] = session_id
    logger.info(f"[{log_tag}] POST {resume_url}, data={form_data}")

    timeout = httpx.Timeout(
        getattr(settings, 'AGNO_SSE_TIMEOUT', 600.0),
        connect=30.0,
    )
    async with httpx.AsyncClient(timeout=timeout, headers=_build_headers()) as client:
        async with client.stream(
            "POST", resume_url, data=form_data,
            headers={"Accept": "text/event-stream"},
        ) as resp:
            if resp.status_code != 200:
                err_text = ""
                async for chunk in resp.aiter_text():
                    err_text += chunk
                    if len(err_text) > 500:
                        break
                error_msg = f"resume 请求失败: HTTP {resp.status_code}, {err_text[:500]}"
                logger.error(f"[{log_tag}] {error_msg}")
                yield {"_agno_error": True, "event": "ResumeError", "content": error_msg}
                return

            # SSE 解析
            buffer = ""
            async for chunk in resp.aiter_text():
                buffer += chunk
                while "\n\n" in buffer:
                    block, buffer = buffer.split("\n\n", 1)
                    if not block.strip():
                        continue
                    obj = parse_message(block)
                    if obj is None:
                        continue

                    # Agno /resume 对已死 run 返回 HTTP 200 + `event: error`（如 "Run … not
                    # found in buffer or database"），**非 HTTP 非 200**。此前 parse_message
                    # 不标 _agno_error、当普通事件 yield，被 drive_sse 当 progress 记
                    # had_progress=True → reconnect 漏判死 run → 群继续死锁（design D5 /
                    # Context #7）。标 _agno_error=True 让 drive_sse 既有错误分支统一处理
                    # （广播 HILError + on_error + return progress_seen）——顺带修 web 侧同款盲区
                    # （web HITL resume 也走本函数，行为变更见 design D5 / task 9.6 回归）。
                    if obj.get("event") == "error" or obj.get("type") == "error":
                        obj["_agno_error"] = True
                        if not obj.get("content"):
                            obj["content"] = obj.get("error") or obj.get("message") or ""

                    yield obj

                    event_name = obj.get("event") or obj.get("type") or ""
                    if event_name in TERMINAL_EVENTS or event_name in SSE_TERMINAL_EVENTS:
                        logger.info(f"[{log_tag}] resume 终态事件: {event_name}")
                        return


# ═════════════════════════════════════════════════════════════════════════════
# WebSocket 流式通信（workflow 类型 / orchestration）
# ═════════════════════════════════════════════════════════════════════════════

async def stream_ws(ws_url: str, agno_msg: dict,
                    log_tag: str = "Agno-WS") -> AsyncIterator[dict]:
    """
    连接 Agno WebSocket，完成握手后发送 agno_msg，逐条 yield 解析后的事件 dict。

    特殊 yield：
      - 心跳:  {"_agno_keepalive": True}
      - 连接关闭: {"_agno_error": True, "event": "ReconnectError", "content": "..."}
      - 终态事件后自动停止迭代

    Raises:
        OSError, asyncio.CancelledError — 连接层异常由调用方处理
    """
    logger.info(f"[{log_tag}] 连接 {ws_url}")

    async with websockets.connect(
        ws_url,
        max_size=10 * 1024 * 1024,
        open_timeout=10,
        ping_interval=300,
        ping_timeout=300,
    ) as ws:
        logger.info(f"[{log_tag}] 连接成功")

        # 1. 握手
        _first_raw = None
        try:
            hello_raw = await asyncio.wait_for(ws.recv(), timeout=10)
            hello = parse_message(hello_raw) or {}
            logger.info(f"[{log_tag}] 握手: {hello.get('event')}")
            if hello.get("event") != "connected":
                logger.warning(f"[{log_tag}] 首条消息非 connected，缓存")
                _first_raw = hello_raw
        except asyncio.TimeoutError:
            logger.warning(f"[{log_tag}] 握手超时，直接发送指令")

        # 2. 发送指令
        _payload_str = json.dumps(agno_msg, ensure_ascii=False)
        logger.info(f"[{log_tag}] 发送指令: {_payload_str}")
        await ws.send(_payload_str)

        # 3. 处理可能缓存的首条消息
        if _first_raw is not None:
            obj = parse_message(_first_raw)
            if obj:
                yield obj
                event_name = obj.get("event") or obj.get("type") or ""
                if event_name in TERMINAL_EVENTS:
                    logger.info(f"[{log_tag}] 首条即终态: {event_name}")
                    return
            else:
                yield {"_agno_raw": _first_raw}

        # 4. 循环接收
        _msg_count = 0
        while True:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=180)
                _msg_count += 1
                if _msg_count % 50 == 0:
                    await asyncio.sleep(0)
            except asyncio.TimeoutError:
                logger.info(f"[{log_tag}] 180s 无消息，心跳")
                yield {"_agno_keepalive": True}
                continue
            except websockets.exceptions.ConnectionClosed as exc:
                logger.error(f"[{log_tag}] 连接关闭: code={getattr(exc, 'code', '?')}")
                yield {
                    "_agno_error": True,
                    "event": "ReconnectError",
                    "content": f"WebSocket 连接关闭: {exc}",
                }
                return

            obj = parse_message(raw)
            if not obj:
                continue

            yield obj

            event_name = obj.get("event") or obj.get("type") or ""
            if event_name in TERMINAL_EVENTS:
                logger.info(f"[{log_tag}] 终态事件: {event_name}")
                return


# ═════════════════════════════════════════════════════════════════════════════
# Cancel Run（HTTP POST）
# ═════════════════════════════════════════════════════════════════════════════

async def cancel_run(cancel_url: str, log_tag: str = "Agno-Cancel") -> dict:
    """
    POST cancel_url 取消 run。

    Returns:
        {"ok": True, "result": ...}   成功
        {"ok": False, "error": "..."}  失败
    """
    logger.info(f"[{log_tag}] POST {cancel_url}")
    try:
        async with httpx.AsyncClient(timeout=30.0, headers=_build_headers()) as client:
            resp = await client.post(cancel_url)
            if resp.status_code == 200:
                try:
                    result = resp.json()
                except json.JSONDecodeError:
                    result = resp.text
                logger.info(f"[{log_tag}] 取消成功")
                return {"ok": True, "result": result}
            else:
                err = resp.text[:500]
                logger.warning(f"[{log_tag}] 取消失败: HTTP {resp.status_code}")
                return {"ok": False, "error": f"HTTP {resp.status_code}, {err}"}
    except httpx.TimeoutException as exc:
        logger.error(f"[{log_tag}] 超时: {exc}")
        return {"ok": False, "error": f"请求超时: {exc}"}
    except httpx.RequestError as exc:
        logger.error(f"[{log_tag}] 连接失败: {exc}")
        return {"ok": False, "error": f"无法连接: {exc}"}
    except Exception as exc:
        logger.error(f"[{log_tag}] 异常: {exc}", exc_info=True)
        return {"ok": False, "error": f"异常: {exc}"}


# ═════════════════════════════════════════════════════════════════════════════
# Human-in-the-Loop (HIL) 支持
# ═════════════════════════════════════════════════════════════════════════════

# 暂停轮询配置
HIL_POLL_INTERVAL_SEC = 0.3
HIL_POLL_MAX_ATTEMPTS = 30


async def fetch_paused_run(
    client: httpx.AsyncClient,
    base_url: str,
    workflow_id: str,
    run_id: str,
    session_id: str,
    log_tag: str = "Agno-HIL",
) -> dict:
    """
    通过 REST API 获取已暂停的 WorkflowRunOutput。

    Args:
        client: httpx 异步客户端
        base_url: Agno 服务基础 URL（如 http://host:port）
        workflow_id: 工作流 ID
        run_id: 当前已暂停的 run_id
        session_id: 工作流 session_id

    Returns:
        经 WorkflowRunOutput.to_dict 序列化后的运行对象字典。

    Raises:
        httpx.HTTPStatusError: HTTP 非 2xx 响应
    """
    url = f"{base_url.rstrip('/')}/workflows/{workflow_id}/runs/{run_id}"
    url = _append_session_id(url, session_id)
    logger.info(f"[{log_tag}] GET {url} (session_id={session_id})")
    resp = await client.get(url, params={"session_id": session_id})
    resp.raise_for_status()
    return resp.json()


async def wait_for_paused_run(
    client: httpx.AsyncClient,
    base_url: str,
    workflow_id: str,
    run_id: str,
    session_id: str,
    log_tag: str = "Agno-HIL",
) -> Optional[dict]:
    """
    轮询直到 Workflow 把暂停状态写回数据库。

    RunPaused 事件早于 Workflow 持久化暂停状态抵达 WS，需要短间隔轮询
    直到 status == "paused" 且 step_requirements 非空。

    Args:
        client: httpx 异步客户端
        base_url: Agno 服务基础 URL
        workflow_id: 工作流 ID
        run_id: 工作流 run_id
        session_id: 工作流 session_id

    Returns:
        已暂停且 step_requirements 落库的运行对象；超时返回 None。
    """
    for attempt in range(HIL_POLL_MAX_ATTEMPTS):
        try:
            run_dict = await fetch_paused_run(
                client, base_url, workflow_id, run_id, session_id, log_tag)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                await asyncio.sleep(HIL_POLL_INTERVAL_SEC)
                continue
            raise

        status = (run_dict.get("status") or "").upper()
        step_requirements = run_dict.get("step_requirements") or []
        is_paused = (
            status == "PAUSED"
            or run_dict.get("paused_step_name")
            or run_dict.get("pause_kind")
        )
        if is_paused and step_requirements:
            logger.info(f"[{log_tag}] 暂停状态已就绪 (attempt={attempt+1})")
            return run_dict
        await asyncio.sleep(HIL_POLL_INTERVAL_SEC)

    logger.warning(f"[{log_tag}] 轮询超时 ({HIL_POLL_MAX_ATTEMPTS} 次)")
    return None


async def _stream_continue_common(
    base_url: str,
    workflow_id: str,
    run_id: str,
    session_id: str,
    form_data: dict,
    user_id: str = "",
    log_tag: str = "Agno-Continue",
) -> AsyncIterator[dict]:
    """continue 端点公共 SSE 流消费。

    构造 URL、发起 POST、解析 SSE 事件并逐条 yield。
    由 stream_continue / stream_checkpoint_continue 调用。
    """
    url = f"{base_url.rstrip('/')}/workflows/{workflow_id}/runs/{run_id}/continue"
    url = _append_session_id(url, session_id)
    logger.info(f"[{log_tag}] POST {url} (session_id={session_id}, user_id={user_id})")
    timeout = httpx.Timeout(
        getattr(settings, 'AGNO_SSE_TIMEOUT', 600.0),
        connect=30.0,
    )
    headers = _build_headers({"X-User-ID": user_id} if user_id else None)

    async with httpx.AsyncClient(timeout=timeout, headers=headers) as client:
        async with client.stream("POST", url, data=form_data) as resp:
            if resp.status_code not in [200, 201, 202]:
                err_text = ""
                async for chunk in resp.aiter_text():
                    err_text += chunk
                    if len(err_text) > 500:
                        break
                error_msg = f"continue 请求失败: HTTP {resp.status_code}, {err_text[:500]}"
                logger.error(f"[{log_tag}] {error_msg}")
                yield {"_agno_error": True, "event": "HILError", 
                       "content": error_msg, "session_id": session_id, "run_id": run_id}
                return

            buffer = ""
            async for chunk in resp.aiter_text():
                buffer += chunk
                while "\n\n" in buffer:
                    block, buffer = buffer.split("\n\n", 1)
                    if not block.strip():
                        continue
                    evt = parse_message(block)
                    if evt is None:
                        continue

                    event_name = evt.get("event") or evt.get("type") or ""
                    yield evt

                    if event_name in TERMINAL_EVENTS or event_name in SSE_TERMINAL_EVENTS:
                        logger.info(f"[{log_tag}] continue 流终态: {event_name}")
                        return


async def stream_continue(
    base_url: str,
    workflow_id: str,
    run_id: str,
    session_id: str,
    user_id: str,
    step_requirements: list,
    log_tag: str = "Agno-HIL",
    session_state: dict | None = None,
) -> AsyncIterator[dict]:
    """HITL 恢复：提交 step_requirements 继续运行。"""
    form_data = {
        "session_id": session_id,
        "background": "true",
        "stream": "true",
        "step_requirements": json.dumps(step_requirements, ensure_ascii=False),
    }
    if session_state:
        form_data["session_state"] = json.dumps(session_state, ensure_ascii=False)

    async for evt in _stream_continue_common(
        base_url, workflow_id, run_id, session_id,
        form_data=form_data, user_id=user_id, log_tag=log_tag,
    ):
        yield evt


async def stream_checkpoint_continue(
    base_url: str,
    workflow_id: str,
    run_id: str,
    session_id: str,
    continue_from: int,
    input_text: str = "",
    log_tag: str = "Agno-Checkpoint",
) -> AsyncIterator[dict]:
    """从指定 checkpoint 继续运行（fork 模式）。"""
    form_data = {
        "session_id": session_id,
        "background": "true",
        "stream": "true",
        "fork": "true",
        "continue_from": str(continue_from),
    }
    if input_text:
        form_data["input"] = input_text

    async for evt in _stream_continue_common(
        base_url, workflow_id, run_id, session_id,
        form_data=form_data, log_tag=log_tag,
    ):
        yield evt
        

# ---------------------------------------------------------------------------
# 通用 SSE → channel group 广播
# ---------------------------------------------------------------------------

# 内容类事件名：on_agent_text 仅对这些事件提取 content。
# RunContent / RunResponse / RunResponseContent 是 Agno 携带 agent 文本片段的事件。
_AGENT_TEXT_EVENTS = frozenset({"RunContent", "RunResponse", "RunResponseContent"})


def _normalize_content_text(content) -> str:
    """把 Agno ``content``（str / list / dict 三态）归一为可读文本片段。

    参照 ``agno_trigger_views.py:1381/1394`` 的防御处理：str 直返；list 拼接 str 片段、
    dict 元素取 text/content；dict 取 text/content；其余 JSON 兜底。
    """
    if isinstance(content, str):
        return content
    if content is None:
        return ''
    if isinstance(content, list):
        # 拼接 str 片段；dict 元素尝试取 text/字段
        parts = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                parts.append(str(item.get('text') or item.get('content') or ''))
        return ''.join(parts)
    if isinstance(content, dict):
        return str(content.get('text') or content.get('content') or '')
    try:
        return json.dumps(content, ensure_ascii=False)
    except Exception:
        return str(content)


def _extract_agent_text(obj: dict) -> str:
    """从一条 SSE 事件中提取可读 agent 文本片段。

    内容类事件（``RunContent``/``RunResponse``/``RunResponseContent``）取 ``content``；
    ``CustomEvent`` 先解包 ``custom_event`` 名。``content`` 可能是 str / list / dict 三态，
    经 ``_normalize_content_text`` 归一。

    另：主层 ``WorkflowCompleted.content``（委派 workflow 主卡内容兜底，Part 3）——主 agent
    无 ``nested_depth=0`` 的 ``RunContent`` 时最终输出落此。**仅提取 content，不改**
    ``_AGENT_TEXT_EVENTS``：流式 ``on_agent_text`` 块按事件名过滤不会对 ``WorkflowCompleted``
    触发（避免重复喂），由 gate 的 Part 3 分支显式调本函数提取并喂主 writer。

    Returns:
        可读文本片段；非内容类事件（且非主层 WorkflowCompleted）或无可读内容时返回 ''。
    """
    if not isinstance(obj, dict):
        return ''
    event_name = obj.get('event') or obj.get('type') or ''
    if event_name == 'CustomEvent':
        event_name = obj.get('custom_event') or ''

    # 主层 WorkflowCompleted.content（委派 workflow 主卡内容兜底，Part 3）
    if event_name == 'WorkflowCompleted':
        return _normalize_content_text(obj.get('content'))

    if event_name not in _AGENT_TEXT_EVENTS:
        return ''

    return _normalize_content_text(obj.get('content'))


def _extract_run_content(value) -> str:
    """从 run 级 ``content`` / ``run_input`` 字段提取可读文本（三态 str/list/dict 防御）。

    与 ``_extract_agent_text`` 的 content 解析口径一致，但不依赖 SSE 事件名——runs
    列表里每个 run 是 dict，``content`` 是直接字段（agent 回复正文），``run_input``
    是 user 输入。list 形态拼接 str 项 + dict 项取 ``text``/``content``；dict 形态取
    ``text``/``content``；非 str/list/dict 兜底 ``json.dumps``。

    供 ``fetch_session_runs_history`` 复用（C+ 可平移：纯函数，无状态依赖）。
    """
    if isinstance(value, str):
        return value
    if value is None:
        return ''
    if isinstance(value, list):
        parts = []
        for item in value:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                parts.append(str(item.get('text') or item.get('content') or ''))
            else:
                try:
                    parts.append(json.dumps(item, ensure_ascii=False))
                except Exception:
                    parts.append(str(item))
        return ''.join(parts)
    if isinstance(value, dict):
        return str(value.get('text') or value.get('content') or '')
    try:
        return json.dumps(value, ensure_ascii=False)
    except Exception:
        return str(value)


# runs 历史提取时视为"agent 实质输出"的事件名（解包 CustomEvent 后匹配）。
# 比 SSE 流式用的 _AGENT_TEXT_EVENTS 更宽：需含 StepCompleted 定稿报告与 HITL 暂停正文——
# run 顶层 content 在 RUNNING/暂停时常为空，这些事件才是 agent 实际产出所在。
# RunPaused / StepExecutorPaused：本地 Agent ask_user 工具的 HITL 暂停，content 只是发问引子，
# 真正的问题正文+选项在 tools/requirements.tool_args.questions 里（见 _extract_ask_user_questions）。
_RUN_HISTORY_TEXT_EVENTS = frozenset({
    'RunContent', 'RunResponse', 'RunResponseContent',
    'StepCompleted', 'RemoteAgentHITLRequest',
    'RunPaused', 'StepExecutorPaused',
})

# Agno RemoteAgentHITLRequest 的通用英文引子（content 非真实问题正文，只是"我有工具但需你确认/
# 输入"类占位话术）。归一化后精确匹配，命中则不当正文并进 agent_reply（否则混进进展卡，见 #80 形态 A）。
# fail-open：未知 content 一律保留，防误杀真实正文。
_GENERIC_HITL_INTROS = frozenset({
    'i have tools to execute, but i need confirmation',
    'i have tools to execute, but i need user input',
})


def _is_generic_hitl_intro(text: str) -> bool:
    """判断 RemoteAgentHITLRequest 的 ``content`` 是否为 Agno 通用英文引子。

    归一化：去首尾空白、小写、去尾句点/✅ 等装饰符号；精确匹配 ``_GENERIC_HITL_INTROS``。
    未知文本返回 False（fail-open，保留）——不用"看起来像英文引子"类模糊启发式，防误杀真实 content。
    """
    if not text:
        return False
    t = text.strip().lower().lstrip('✅✔').strip()
    t = t.rstrip('.').strip()
    return t in _GENERIC_HITL_INTROS


def _extract_run_events_text(run: dict) -> str:
    """从单个 raw run 的 ``events`` 列表提取 agent 实质输出文本（供喂 LLM 对话记录用）。

    遍历 ``run['events']``（按 Agno 原始数组顺序；event 级 ``created_at`` 类型不统一，不排序），
    仅对内容类事件取 ``content``：

      - ``RunContent`` / ``RunResponse`` / ``RunResponseContent``：agent 流式输出片段
        （进行中任务的唯一实质信息源）。
      - ``CustomEvent`` 且 ``custom_event == 'RemoteAgentHITLRequest'``：远程子 Agent 的 HITL
        暂停。其 ``content`` 常为空，此时回退取 ``output_review_requests[].message`` /
        ``user_feedback_schema.prompt``（见 :func:`_extract_hitl_request_text`），否则待确认
        问题进不了 agent_reply、进展总结会丢"待确认"段。
      - ``RunPaused`` / ``StepExecutorPaused``：本地 Agent ``ask_user`` 工具的 HITL 暂停。
        ``content`` 只是发问引子（如"好的，我来问你一个问题："），真正的问题正文+选项在
        ``tools``/``requirements``/``executor_requirements`` 的 ``tool_args.questions[]`` 里
        （见 :func:`_extract_ask_user_questions`）。取 content（引子）+ 问题正文拼接。
      - ``StepCompleted``：步骤定稿输出；``content`` 可能是 str 或 dict，dict 时优先取
        ``step_response``（示例：bug 检测报告、用例上传结果常在此）。

    复用 :func:`_extract_run_content` 做 value 三态归一。非内容类事件跳过。

    与 :func:`_extract_agent_text` 的区别：后者服务 SSE 流式 ``on_agent_text``，事件白名单
    （``_AGENT_TEXT_EVENTS``）只含 ``RunContent`` 等，**不含** ``StepCompleted`` / HITL——
    流式时这些事件不是"逐帧文本"；而 runs 历史提取要含定稿与暂停正文，故单独走本函数，
    不扩大 ``_AGENT_TEXT_EVENTS`` 以免影响流式路径。

    Returns:
        拼接后的 agent 文本；无 events / 无内容类事件 → ``''``。
    """
    if not isinstance(run, dict):
        return ''
    events = run.get('events')
    if not isinstance(events, list):
        return ''
    parts: list = []
    seen_texts: set = set()  # 同 run 内 RunPaused/StepExecutorPaused 成对出现，问题正文相同→去重
    seen_ask_user_q: set = set()  # ask_user 问题正文去重键（RunPaused 与 StepExecutorPaused 同问）
    for evt in events:
        if not isinstance(evt, dict):
            continue
        event_name = evt.get('event') or evt.get('type') or ''
        if event_name == 'CustomEvent':
            event_name = evt.get('custom_event') or ''
        if event_name not in _RUN_HISTORY_TEXT_EVENTS:
            continue
        content = evt.get('content')
        # StepCompleted 的 content 有时是含 step_response 的 dict（步骤定稿产出在 step_response 里）
        if event_name == 'StepCompleted' and isinstance(content, dict) and 'step_response' in content:
            content = content.get('step_response')
        text = _extract_run_content(content)
        # HITL 暂停事件：content 常只是发问引子或为空，真正的问题正文在专用字段里。
        #   - RemoteAgentHITLRequest（远程子 Agent）：content 可能是通用引子（如
        #     "I have tools to execute, but I need confirmation."）非空——故**加法**拼接
        #     content + _extract_hitl_request_text（confirmation_requests/output_review_requests
        #     的 message），让结构化问题正文（如"请确认执行 choose_lang？"）进 agent_reply。
        #     与 ask_user（RunPaused/StepExecutorPaused）同构（引子+问题正文）。seen_texts 去重。
        #   - RunPaused / StepExecutorPaused（本地 ask_user）：content=引子（可能空/'null'）→
        #     tools/requirements.tool_args.questions 的问题正文+选项。
        # RunPaused 与 StepExecutorPaused 在同一 run 内成对出现、问题正文相同——按问题正文去重，
        # 只让先到的事件（RunPaused，带引子）输出，后到的 StepExecutorPaused 跳过，避免重复。
        if event_name == 'RemoteAgentHITLRequest':
            # 通用英文引子（"I have tools to execute, but I need confirmation." 等）不是真实
            # 问题正文，命中清单则丢弃（#80 形态 A）——保留 _extract_hitl_request_text 的结构化
            # 问题正文（confirmation_requests/output_review_requests 的 message），否则引子会当
            # 正文并进 agent_reply 混进进展卡。
            if text and text != 'null' and _is_generic_hitl_intro(text):
                text = ''
            req_text = _extract_hitl_request_text(evt)
            if req_text:
                # 加法拼接：引子 content（若非空且非 'null'）+ 结构化问题正文
                if text and text != 'null' and text not in req_text:
                    text = f'{text}\n{req_text}'
                else:
                    text = req_text
            elif text == 'null':
                text = ''
        elif event_name in ('RunPaused', 'StepExecutorPaused'):
            qtext = _extract_ask_user_questions(evt)
            if qtext:
                if qtext in seen_ask_user_q:
                    # 同一问题已由配对的 RunPaused/StepExecutorPaused 输出过，跳过避免重复
                    continue
                seen_ask_user_q.add(qtext)
                # 引子（如"好的，我来问你一个问题："）+ 问题正文+选项
                text = f'{text}\n{qtext}'.strip() if text and text != 'null' else qtext
            elif text == 'null':
                # 个别事件 content 序列化成 'null' 字符串（无意义），丢弃
                text = ''
        if text and text not in seen_texts:
            seen_texts.add(text)
            parts.append(text)
    return '\n\n'.join(parts)


def _extract_ask_user_questions(evt: dict) -> str:
    """从本地 Agent ask_user 的 HITL 暂停事件提取问题正文+选项（可读文本）。

    本地 Agent 用 ``ask_user`` 工具发问时，Agno 抛 ``RunPaused`` / ``StepExecutorPaused``，
    事件 ``content`` 只是发问引子（如"好的，我来问你一个问题："），真正的问题正文与选项在
    ``tool_args.questions[]`` 里，每项形如::

        {'header': str, 'question': str, 'options': [{'label','description'}, ...],
         'multi_select': bool}

    questions 可能挂在三条路径之一（不同事件/版本字段名不同，全查、择其有者）：

      - ``tools[].tool_args.questions``（RunPaused 常见）
      - ``requirements[].tool_execution.tool_args.questions``（RunPaused/StepExecutorPaused）
      - ``executor_requirements[].tool_execution.tool_args.questions``（StepExecutorPaused）

    每个问题拼成 ``<question 或 header>\\n选项：label1 / label2 / ...``，多问题用空行分隔。
    问题正文优先 ``question``，退回 ``header``；选项只取 ``label``（description 太长不进 LLM）。

    供 :func:`_extract_run_events_text` 让本地 ask_user 的待确认问题进入 agent_reply（喂给
    进展总结 LLM）。纯函数、无状态。

    Returns:
        拼接后的问题文本；无 questions → ``''``。
    """
    if not isinstance(evt, dict):
        return ''
    # 收集所有 tool_args.questions 列表（三条路径）
    question_lists: list = []

    def _collect_tool_args_questions(container):
        """从 container 里抽取所有 tool_args.questions 列表。"""
        if isinstance(container, list):
            for item in container:
                if not isinstance(item, dict):
                    continue
                ta = (item.get('tool_args') or {}) if isinstance(item.get('tool_args'), dict) else {}
                qs = ta.get('questions')
                if isinstance(qs, list):
                    question_lists.append(qs)
                te = item.get('tool_execution')
                if isinstance(te, dict):
                    ta2 = te.get('tool_args')
                    if isinstance(ta2, dict):
                        qs2 = ta2.get('questions')
                        if isinstance(qs2, list):
                            question_lists.append(qs2)
        elif isinstance(container, dict):
            ta = container.get('tool_args')
            if isinstance(ta, dict):
                qs = ta.get('questions')
                if isinstance(qs, list):
                    question_lists.append(qs)

    # 路径1：tools[]（每项可能直接是 {tool_args:{questions}} 或 {tool_execution:{tool_args:{questions}}})
    _collect_tool_args_questions(evt.get('tools'))
    # 路径2：requirements[].tool_execution.tool_args.questions
    _collect_tool_args_questions(evt.get('requirements'))
    # 路径3：executor_requirements[].tool_execution.tool_args.questions
    _collect_tool_args_questions(evt.get('executor_requirements'))

    parts: list = []
    seen_q: set = set()
    for qs in question_lists:
        for q in qs:
            if not isinstance(q, dict):
                continue
            body = (q.get('question') or q.get('header') or q.get('prompt') or '').strip()
            if not body or body in seen_q:
                continue
            seen_q.add(body)
            opts = []
            for opt in (q.get('options') or []):
                if isinstance(opt, dict):
                    label = (opt.get('label') or '').strip()
                    if label:
                        opts.append(label)
                elif isinstance(opt, str) and opt.strip():
                    opts.append(opt.strip())
            line = body if len(body) <= 200 else body[:200] + '…'
            if opts:
                line += f'\n选项：{" / ".join(opts)}'
            parts.append(line)
    return '\n\n'.join(parts)


def _as_schema_items(schema) -> list:
    """把 ``user_feedback_schema`` / ``user_input_schema`` 归一成 ``list[dict]``。

    真实事件体是**复数 list**（远程子 Agent HITL，见 ``agent/utils/agno.py`` 暂停落盘
    处按 ``or []`` 处理），历史/个别上游为单数 dict；其余形态按空处理。纯函数、无状态。
    """
    if isinstance(schema, dict):
        return [schema]
    if isinstance(schema, list):
        return [item for item in schema if isinstance(item, dict)]
    return []


def _schema_option_labels(item: dict) -> list:
    """取 schema 条目的选项 label（``options[].label`` 或 ``options[]`` 字符串）。"""
    labels = []
    for opt in (item.get('options') or []):
        if isinstance(opt, dict):
            label = (opt.get('label') or '').strip()
            if label:
                labels.append(label)
        elif isinstance(opt, str) and opt.strip():
            labels.append(opt.strip())
    return labels


def _extract_hitl_request_text(evt: dict) -> str:
    """从 RemoteAgentHITLRequest 事件提取待确认问题正文（content 为空时的回退）。

    RemoteAgentHITLRequest 的 ``content`` 在远程子 Agent HITL 暂停时常为空串或通用引子，
    真正的待确认问题在以下字段（按优先级拼接全部非空者）：

      - ``confirmation_requests`` (list)：每项 ``{'id','message','note','tool_name','tool_args'}``，
        取 ``message``/``note``（与 output_review_requests 同构逐项拼接）。真实事件体字段名是
        复数 list（非单数 dict ``confirmation``）。
      - ``output_review_requests`` (list)：每项 ``{'message': ...}``，拼接全部非空 message。
      - ``user_feedback_schema`` (list)：每项 ``{'prompt','options'}``，取 ``prompt``/``question``
        并附 ``选项：…``（兼容单数 dict 旧形态）。
      - ``user_input_schema`` (list)：填空题同理取 ``prompt``/``question``。

    供 :func:`_extract_run_events_text` 让 HITL 待确认问题进入 agent_reply（喂给进展总结 LLM）。
    纯函数、无状态。

    Returns:
        拼接后的待确认问题文本；无任何字段 → ``''``。
    """
    if not isinstance(evt, dict):
        return ''
    parts: list = []
    # confirmation_requests：复数 list，逐项取 message/note（真实数据字段名，非单数 confirmation）。
    cr = evt.get('confirmation_requests')
    if isinstance(cr, list):
        for item in cr:
            if isinstance(item, dict):
                msg = item.get('message') or item.get('prompt') or ''
                if isinstance(msg, str) and msg.strip():
                    parts.append(msg.strip())
                else:
                    # message 空时，confirmation 兜底取 tool_name 构 "请确认执行 X？"（与
                    # lifecycle._extract_hitl_questions 同口径），让进展侧也能显示待确认事项。
                    tool_name = (item.get('tool_name') or '').strip()
                    raw_id = (item.get('id') or '').strip()
                    if not tool_name and ':' in raw_id:
                        tool_name = raw_id.rsplit(':', 1)[0]
                    if tool_name:
                        parts.append(f'请确认执行 {tool_name}？')
    orr = evt.get('output_review_requests')
    if isinstance(orr, list):
        for item in orr:
            if isinstance(item, dict):
                msg = item.get('message') or item.get('prompt') or ''
                if isinstance(msg, str) and msg.strip():
                    parts.append(msg.strip())
    ufs = evt.get('user_feedback_schema')
    # 真实事件体里 user_feedback_schema 是**复数 list**（每项含 prompt/options），
    # 仅旧形态/个别上游为单数 dict。旧代码只认 dict → 远程子 Agent HITL（A 分支）
    # 的选项题正文全部落空，HITL 文本兜底恒为空串（现场：群里既无卡也无任何提问文字）。
    for item in _as_schema_items(ufs):
        prompt = item.get('prompt') or item.get('question') or ''
        if isinstance(prompt, str) and prompt.strip():
            line = prompt.strip()
            opts = _schema_option_labels(item)
            if opts:
                line += f'\n选项：{" / ".join(opts)}'
            parts.append(line)
    # user_input_schema：填空题同样携带 prompt；旧代码完全未取，填空型 A 分支恒空。
    for item in _as_schema_items(evt.get('user_input_schema')):
        prompt = item.get('prompt') or item.get('question') or ''
        if isinstance(prompt, str) and prompt.strip():
            parts.append(prompt.strip())
    # 去重保序（confirmation_requests 与 output_review_requests/ufs 可能重复同一句）
    seen = set()
    uniq = []
    for p in parts:
        if p not in seen:
            seen.add(p)
            uniq.append(p)
    return '\n'.join(uniq)


def _run_has_hitl_pause_event(run: dict) -> bool:
    """run 的 events 是否含 HITL 暂停事件（RunPaused/StepExecutorPaused/RemoteAgentHITLRequest）。

    真实数据显示 HITL 暂停 run 的顶层 ``status`` 常为 ``RUNNING``（父 run 编排等待中保持
    RUNNING）而非 ``PAUSED``。进展侧按事件存在性识别暂停态（非 status），本 helper 供
    :func:`extract_paused_hitl_questions` 与 :func:`_run_to_round` 共用。

    注意：仅判事件存在性，不区分 run 是否已终态。调用方须额外排除终态 run
    （COMPLETED/error/...）——终态 run 里的 HITL 事件是历史已答记录，不当待确认。
    """
    if not isinstance(run, dict):
        return False
    events = run.get('events')
    if not isinstance(events, list):
        return False
    for evt in events:
        if not isinstance(evt, dict):
            continue
        event_name = evt.get('event') or evt.get('type') or ''
        if event_name == 'CustomEvent':
            event_name = evt.get('custom_event') or ''
        if event_name in ('RunPaused', 'StepExecutorPaused', 'RemoteAgentHITLRequest'):
            return True
    return False


# 终态 status：HITL 事件在终态 run 里是历史已答记录，不当待确认/暂停态。
_RUN_TERMINAL_STATUS = frozenset({
    'COMPLETED', 'COMPLETE', 'ERROR', 'FAILED', 'CANCELLED', 'CANCELED',
    'TERMINATED', 'DONE', 'STOPPED',
})


def _run_derived_paused(run: dict) -> bool:
    """run 是否应视为暂停待确认态（status==PAUSED 或 非终态且含 HITL 暂停事件）。

    真实 HITL 暂停 run 顶层 status 常为 RUNNING（父 run 编排等待）非 PAUSED，但 events 含
    RemoteAgentHITLRequest/RunPaused/StepExecutorPaused 时实质处于暂停态。终态 run（COMPLETED
    等）里的 HITL 事件是历史已答记录，不视为暂停。供 _run_to_round / extract_paused_hitl_questions。
    """
    if not isinstance(run, dict):
        return False
    status = (run.get('status') or '').strip().upper()
    if status == 'PAUSED':
        return True
    if status in _RUN_TERMINAL_STATUS:
        return False
    return _run_has_hitl_pause_event(run)


def extract_paused_hitl_questions(raw_runs: list) -> list:
    """从 **PAUSED 轮** 的 raw runs 提取当前悬而未决的 HITL 待确认问题（确定性识别）。

    进展播报的"进行中/待确认"段不能只靠 LLM 归纳——当对话有多轮、且 COMPLETED 轮内容较长时，
    LLM 常把 PAUSED 轮的 ask_user 提问忽略或误判为已完成。本函数确定性识别 PAUSED 轮的待确认
    问题，供 :func:`bots.moderator._build_progress_data` 在 LLM 归纳的 in_progress 为空时保底填充。

    只取 ``status == 'PAUSED'`` 的 run（COMPLETED 轮的 HITL 已答，不当待确认）。覆盖两种 HITL
    形态（与 :func:`_extract_run_events_text` 口径一致）：

      - 本地 ``ask_user``：``RunPaused`` / ``StepExecutorPaused`` 的
        ``tools``/``requirements``/``executor_requirements``.``tool_args.questions[]``
        （见 :func:`_extract_ask_user_questions`）。
      - 远程子 Agent：``RemoteAgentHITLRequest`` 的 ``output_review_requests[].message`` /
        ``user_feedback_schema.prompt``（见 :func:`_extract_hitl_request_text`）。

    Args:
        raw_runs: ``fetch_session_runs_raw`` 返回的 raw run dict 列表（任意顺序）。

    Returns:
        待确认问题文本列表（去重保序，每元素一个问题正文，选项型含"选项：A / B / …"）；
        无 PAUSED 轮或无待确认问题 → ``[]``。
    """
    if not isinstance(raw_runs, list):
        return []
    questions: list = []
    seen_keys: set = set()  # 按问题首行（body）去重，跨事件/跨 run 的同一问题只留一次
    for run in raw_runs:
        if not isinstance(run, dict):
            continue
        # 暂停态识别按事件存在性而非 status：真实 HITL 暂停 run 顶层 status 常为 RUNNING
        # （父 run 编排等待）非 PAUSED。终态 run（COMPLETED 等）的 HITL 事件是历史已答，跳过。
        if not _run_derived_paused(run):
            continue
        events = run.get('events')
        if not isinstance(events, list):
            continue
        for evt in events:
            if not isinstance(evt, dict):
                continue
            event_name = evt.get('event') or evt.get('type') or ''
            if event_name == 'CustomEvent':
                event_name = evt.get('custom_event') or ''
            if event_name in ('RunPaused', 'StepExecutorPaused'):
                qtext = _extract_ask_user_questions(evt)
            elif event_name == 'RemoteAgentHITLRequest':
                # content 常空；优先用专用提取（取 output_review_requests/ufs），content 非空时也并入
                qtext = _extract_hitl_request_text(evt)
                content_text = _extract_run_content(evt.get('content'))
                if content_text and content_text != 'null' and content_text not in qtext:
                    qtext = f'{content_text}\n{qtext}'.strip() if qtext else content_text
            else:
                continue
            if not qtext:
                continue
            # 一个事件可能含多个问题（空行分隔）；逐个去重，按首行（body）判同。
            for one_q in qtext.split('\n\n'):
                one_q = one_q.strip()
                if not one_q:
                    continue
                key = one_q.split('\n', 1)[0].strip()  # 首行 = 问题正文（不含选项行）
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                questions.append(one_q)
    return questions


# TODO: 位置待确认，后续考虑归入更合适的模块。
async def fetch_hitl_question_text(
    *, session_id: str, run_id: str,
    workflow_id: str = "", base_url: str = "",
    user_id: str = "", log_tag: str = "Agno-HIL",
) -> str:
    """GET 已暂停 run，返回可读的 HITL 待确认问题文本（问题正文 + 选项）。

    背景：SSE 暂停事件（``StepExecutorPaused``）通常只带 run_id/workflow_id，**不带**
    问题正文（step_requirements 常为空）——问题要靠 GET ``/workflows/{wf}/runs/{run_id}``
    取回（与前端 ``fetch-hil-requirements`` 同源）。用于把 Agent ``ask_user`` 的提问回显给
    用户，避免暂停进入人在环后"无交互、用户不知如何回复"。

    优先从权威 ``step_requirements`` 提取（``_extract_ask_user_questions`` 逐 step 抽
    ``tool_args.questions``），无果则回退按 run events 提取（覆盖远程子 Agent HITL）。

    失败 / 无待确认问题时返回 ``''``（调用方据此决定是否发兜底提示），不抛异常。
    """
    base_url = (base_url or getattr(settings, "AGNO_BASE_URL", "") or "").rstrip("/")
    workflow_id = workflow_id or getattr(settings, "AGNO_WORKFLOW_ID", "") or ""
    if not (base_url and workflow_id and run_id):
        return ""

    try:
        async with httpx.AsyncClient(timeout=5.0, headers=_build_headers()) as client:
            url = _append_session_id(
                f"{base_url}/workflows/{workflow_id}/runs/{run_id}", session_id)
            params = {"session_id": session_id}
            if user_id:
                params["user_id"] = user_id
            resp = await client.get(url, params=params)
            resp.raise_for_status()
            run_dict = resp.json() or {}
    except Exception as exc:
        logger.warning("[%s] fetch HITL question GET failed run=%s: %s",
                       log_tag, run_id, exc)
        return ""

    parts: list = []
    seen: set = set()

    def _add(text: str) -> None:
        for one in (text or "").split("\n\n"):
            one = one.strip()
            if not one:
                continue
            key = one.split("\n", 1)[0].strip()  # 首行=问题正文，跨来源去重
            if key not in seen:
                seen.add(key)
                parts.append(one)

    for step in (run_dict.get("step_requirements") or []):
        if isinstance(step, dict):
            _add(_extract_ask_user_questions(step))
    if not parts:  # step_requirements 空/无问题 → 回退按 events 提取
        for q in extract_paused_hitl_questions([run_dict]):
            _add(q)
    return "\n\n".join(parts)


def _run_to_round(run: dict) -> dict:
    """把单个 raw run dict 提取为 ``{user_input, agent_reply, status}`` 轮次（供喂 LLM 对话记录用）。

    纯函数、无状态。``run_input`` 三态防御：str 原样；dict 优先取 message/message_content/content，
    再兜底 ``json.dumps``。``agent_reply`` 取 **顶层 ``content`` + events 实质文本** 合并：

      - run 顶层 ``content`` 在 COMPLETED 时常为最终正文，但 RUNNING / HITL 暂停时为空；
        此时 agent 实质输出在 ``events`` 的 ``RunContent`` / ``RemoteAgentHITLRequest`` /
        ``StepCompleted`` 里（见 :func:`_extract_run_events_text`）。
      - 两者去重合并：顶层 content 常是 RunContent 聚合后的完整文本，若互为子串只留更完整者，
        避免文本翻倍；否则用空行分隔拼接。

    ``status`` 取 run 顶层 ``status``（COMPLETED/RUNNING/PAUSED 等），供下游进展总结标注
    "暂停待确认"轮次（``build_progress_steps`` 据此把 PAUSED 轮的 ask_user 问题归入待确认）。
    向后兼容：旧消费方只读 user_input/agent_reply，多出的 status 无害。

    连带影响（正向）：本函数被 :func:`fetch_session_runs_history` 复用，故 ``build_active_topic``
    （建群议题）、``_build_head_tail_fallback``（兜底议题）、``_fetch_rounds_until_stable``
    （内容稳定性 hash，只用 agent_reply）也会拿到更完整的 agent_reply。步骤进度结构化解析需
    raw run 的 events，用 :func:`fetch_session_runs_raw`（返回 raw dict，含 events/status 等全字段）。
    """
    if not isinstance(run, dict):
        return {'user_input': '', 'agent_reply': '', 'status': ''}
    run_input = run.get('run_input') or run.get('runInput') or ''
    if isinstance(run_input, str):
        user_input = run_input
    elif isinstance(run_input, dict):
        user_input = (run_input.get('message')
                      or run_input.get('message_content')
                      or run_input.get('content')
                      or '')
        if not isinstance(user_input, str):
            try:
                user_input = json.dumps(run_input, ensure_ascii=False)
            except Exception:
                user_input = str(run_input)
    else:
        try:
            user_input = json.dumps(run_input, ensure_ascii=False)
        except Exception:
            user_input = str(run_input)
    top = _extract_run_content(run.get('content'))
    events_text = _extract_run_events_text(run)
    if top and events_text:
        # 顶层 content 常是 RunContent 聚合后的完整文本，避免与 events 重复
        if top in events_text or events_text in top:
            agent_reply = top if len(top) >= len(events_text) else events_text
        else:
            agent_reply = f'{top}\n\n{events_text}'
    else:
        agent_reply = top or events_text
    status = (run.get('status') or '').strip() if isinstance(run.get('status'), str) else ''
    # 暂停态识别按事件存在性：真实 HITL 暂停 run 顶层 status 常为 RUNNING（父 run 编排等待）
    # 非 PAUSED，但 events 含 RemoteAgentHITLRequest/RunPaused/StepExecutorPaused 且 run 非终态时
    # 实质处于暂停待用户确认态。把派生 status 置 PAUSED（覆盖 RUNNING），让 build_progress_steps
    # 正确标"暂停待用户确认"+尾注（缺陷 3 修复）。终态 run 不改（HITL 事件是历史已答）。
    if status.upper() != 'PAUSED' and _run_derived_paused(run):
        status = 'PAUSED'
    return {'user_input': user_input, 'agent_reply': agent_reply, 'status': status}


def _fetch_session_runs_list(session_id: str, user_id: str = '') -> list:
    """回源 Agno 拉取 session 的 raw run 列表（按 ``created_at`` 倒序取前 N 条）。

    GET ``{AGNO_BASE_URL}/sessions/{session_id}/runs?type={AGNO_MODE[:-1]}``，带 ``session_id`` +
    ``user_id``（run owner，由调用方从 ``ChatSession.agno_user_id`` 取值传入）让 Agno 按 user 隔离
    返回该 session 的 run 列表。与 ``agent/views.py::runs`` 同源路径，但用服务端
    ``_build_headers()`` 鉴权，不依赖前端 cookie/token。

    返回 raw run dict 列表（保留 Agno 原生 ``run_input``/``content``/``events``/``status``/
    ``step_results``/``metrics``/``created_at`` 等全部字段），供 :func:`fetch_session_runs_history`
    （提取为 ``{user_input, agent_reply}`` 轮次喂 LLM）与 :func:`fetch_session_runs_raw`（结构化步骤
    解析遍历 events）共用，避免重复 fetch。

    无状态纯函数（C+ 可平移纪律）：状态读自 Agno REST，不依赖调用方闭包。调用方在守护线程内调，
    本函数同步阻塞（httpx.get），由调用方按需包 ``sync_to_async``。

    runs 响应为 ``list`` 时直接用；为 ``dict`` 时取其内 ``data``/``runs`` 列表字段（取不到当空列表）。
    ``user_id`` 缺失/不匹配致 Agno 返回空/403、HTTP 非 200、超时或网络异常 → 统一返回 ``[]``，
    SHALL NOT 抛异常中断调用方。
    """
    import httpx
    from aiplatform import settings as _settings

    n_rounds = getattr(_settings, 'MODERATOR_HISTORY_ROUNDS', 5) or 5
    base_url = (getattr(_settings, 'AGNO_BASE_URL', '') or '').rstrip('/')
    agno_mode = getattr(_settings, 'AGNO_MODE', 'workflows') or 'workflows'
    # AGNO_MODE 取值 'workflows'/'teams' → 去尾 s 得 'workflow'/'team'（与 views.py:200 同口径）
    type_param = agno_mode[:-1] if agno_mode.endswith('s') else agno_mode

    url = f"{base_url}/sessions/{session_id}/runs?type={type_param}"
    params = {'session_id': session_id}
    if user_id:
        params['user_id'] = user_id

    try:
        resp = httpx.get(url, params=params, headers=_build_headers(), timeout=10.0)
    except Exception as exc:
        logging.getLogger(__name__).warning(
            '[agno] fetch_session_runs_list GET 异常 session_id=%s err=%s',
            session_id, exc)
        return []
    if resp.status_code != 200:
        logging.getLogger(__name__).info(
            '[agno] fetch_session_runs_list 非 200 session_id=%s status=%s',
            session_id, resp.status_code)
        return []

    try:
        body = resp.json()
    except Exception:
        return []

    # 响应两态：list 直接用；dict 取 data/runs 列表字段
    if isinstance(body, list):
        runs = body
    elif isinstance(body, dict):
        runs = body.get('data') or body.get('runs') or []
        if isinstance(runs, dict):
            runs = runs.get('data') or runs.get('runs') or []
        if not isinstance(runs, list):
            runs = []
    else:
        runs = []

    # 按 run 级 created_at（ISO-8601 字符串）倒序取前 N 条
    def _sort_key(run):
        if isinstance(run, dict):
            ca = run.get('created_at') or run.get('createdAt') or ''
            if isinstance(ca, str):
                return ca
        return ''

    runs_sorted = sorted(runs, key=_sort_key, reverse=True)[:n_rounds]
    logging.getLogger(__name__).info(
        '[agno] fetch_session_runs_list session_id=%s user_id=%s runs=%d picked=%d',
        session_id, user_id or '(empty)', len(runs), len(runs_sorted))
    return runs_sorted


def fetch_session_runs_history(session_id: str, user_id: str = '') -> list:
    """回源 Agno 拉取 session 对话历史（后台/bot 语境，无前端 request）。

    复用 :func:`_fetch_session_runs_list`（GET ``/sessions/{sid}/runs?type=...`` + 服务端
    ``_build_headers()`` 鉴权），把 raw run 提取为 ``{user_input, agent_reply}`` 轮次喂 LLM。

    返回最近 ``MODERATOR_HISTORY_ROUNDS``（默认 5）轮 ``[{user_input, agent_reply}]``，按 run 级
    ``created_at``（ISO-8601 字符串）倒序取前 N 条：

      - ``user_input`` 取 run 的 ``run_input``（三态 str/dict 防御，非 str 时优先取
        message/message_content 关键字段，再兜底 ``json.dumps``）。
      - ``agent_reply`` 取 run 的 ``content``（用 ``_extract_run_content`` 三态防御）。

    ``user_id`` 缺失/不匹配致 Agno 返回空/403、HTTP 非 200、超时或网络异常 → 统一返回 ``[]``，
    SHALL NOT 抛异常中断调用方（由调用方走议题兜底链）。

    Note: 本函数只返回喂 LLM 对话记录所需的 ``{user_input, agent_reply}``；如需 raw run 全字段
    （含 ``events``/``status``，供步骤进度结构化解析），用 :func:`fetch_session_runs_raw`。
    """
    return [_run_to_round(r) for r in _fetch_session_runs_list(session_id, user_id)]


def fetch_session_runs_raw(session_id: str, user_id: str = '') -> list:
    """回源 Agno 拉取 session 的 raw run 列表（含 ``events``/``status`` 等全字段）。

    与 :func:`fetch_session_runs_history` 同源（共用 :func:`_fetch_session_runs_list`），但不做
    ``{user_input, agent_reply}`` 提取——返回 raw run dict 列表（保留 Agno 原生 ``events``/
    ``status``/``step_results``/``metrics`` 等字段），供 bots 群聊进展查询的步骤进度结构化解析
    遍历 ``events``（openspec bots-progress-command-and-unified-broadcast 策略 C 第 1 级：
    不以 ``step_results``/``metrics.steps`` 为判定依据——二者常空但 events 仍可能含 step_name）。

    返回按 ``created_at`` 倒序的前 N 条 raw run（``[0]`` 为最近一条）。HTTP 非 200 / 超时 / 异常
    → 返回 ``[]``，SHALL NOT 抛异常。
    """
    return _fetch_session_runs_list(session_id, user_id)


def fetch_latest_run_status(session_id: str, user_id: str = '') -> str:
    """回源 Agno 取该 session 最新 run 的 status（小写归一）。

    复用 ``fetch_session_runs_history`` 的 GET ``/sessions/{sid}/runs?type=...`` + ``_build_headers()``，
    只读 ``created_at`` 倒序第一条 run 的 ``status``/``run_status``。供群聊议题总结前轮询"run 是否
    已 settled"（终态或 paused）再回源历史，避免 agent 仍在生成时回源到不完整历史导致议题失真
    （OPT-1）。

    与 ``_preflight_check_run`` 的区别：后者需 ``workflow_id``+具体 ``run_id``（HITL resume 路径才有
    ``pause_run_id``）；非 HITL 主动拉群只有 ``session_id``+``agno_user_id``，``/sessions/{sid}/runs``
    列表对 HITL/非 HITL 都可用。

    返回值：
      - 读到 status → 小写归一字符串（如 ``'running'``/``'completed'``/``'paused'``）。
      - 无 run / 非 200 / 超时 / 异常 / 读不到 status → ``''``（调用方视为"未知，按 settled 放行"）。

    无状态纯函数，SHALL NOT 抛异常（调用方不期望被中断）。
    """
    import httpx
    from aiplatform import settings as _settings

    base_url = (getattr(_settings, 'AGNO_BASE_URL', '') or '').rstrip('/')
    agno_mode = getattr(_settings, 'AGNO_MODE', 'workflows') or 'workflows'
    type_param = agno_mode[:-1] if agno_mode.endswith('s') else agno_mode

    url = f"{base_url}/sessions/{session_id}/runs?type={type_param}"
    params = {'session_id': session_id}
    if user_id:
        params['user_id'] = user_id

    try:
        resp = httpx.get(url, params=params, headers=_build_headers(), timeout=10.0)
    except Exception as exc:
        logging.getLogger(__name__).warning(
            '[agno] fetch_latest_run_status GET 异常 session_id=%s err=%s', session_id, exc)
        return ''
    if resp.status_code != 200:
        logging.getLogger(__name__).info(
            '[agno] fetch_latest_run_status 非 200 session_id=%s status=%s',
            session_id, resp.status_code)
        return ''

    try:
        body = resp.json()
    except Exception:
        return ''

    # 响应两态：list 直接用；dict 取 data/runs 列表字段（同 fetch_session_runs_history）
    if isinstance(body, list):
        runs = body
    elif isinstance(body, dict):
        runs = body.get('data') or body.get('runs') or []
        if isinstance(runs, dict):
            runs = runs.get('data') or runs.get('runs') or []
        if not isinstance(runs, list):
            runs = []
    else:
        runs = []

    if not runs:
        return ''

    # 取 created_at 倒序第一条（最新 run）
    def _sort_key(run):
        if isinstance(run, dict):
            ca = run.get('created_at') or run.get('createdAt') or ''
            if isinstance(ca, str):
                return ca
        return ''

    latest = max(runs, key=_sort_key) if runs else None
    if not isinstance(latest, dict):
        return ''
    status = (latest.get('status') or latest.get('run_status') or '').strip().lower()
    logging.getLogger(__name__).info(
        '[agno] fetch_latest_run_status session_id=%s user_id=%s runs=%d status=%s',
        session_id, user_id or '(empty)', len(runs), status or '(empty)')
    # confirmation/output_review 型 HITL 暂停（RemoteAgentHITLRequest，远程子 Agent）的
    # 父 run 顶层 status 在整个暂停窗口常为 running（父 run 编排等待子 Agent 确认，非 PAUSED），
    # 但 events 已含 HITL 暂停事件、实质处于暂停态（见 _run_derived_paused）。此时历史不会再
    # 增长、议题应当场发出；若按 running 返回，_wait_for_session_settled 会把整轮确认窗口
    # （Agno 侧 10min 超时）当"仍在生成"一直推迟，直到超时 run 翻终态才发议题（实测：
    # RemoteAgentHITLRequest 后 614s 才 WorkflowCompleted）。顶层未定态且
    # derived-paused 时返回 paused，让调用方按 settled 放行。
    if status in ('running', 'pending', 'in_progress') and _run_derived_paused(latest):
        logging.getLogger(__name__).info(
            '[agno] fetch_latest_run_status derived-paused → settled as paused '
            'session_id=%s (top-level %s but events 含 HITL 暂停事件)',
            session_id, status)
        status = 'paused'
    return status


def _parse_run_status_response(body, pairs):
    """把主 agent 状态查询响应归一为 {(session_id, run_id): status_lower}。

    响应形态未完全约定：兼容 list[dict]、list[str]（按请求顺序）、
    {session_id: status} / {"sid:rid": status} 映射，以及包一层 data/results/items。
    无法归属的条目直接忽略，不抛异常。
    """
    pair_set = {(str(s), str(r)) for s, r in pairs}
    by_run = {r: (s, r) for s, r in pair_set}
    by_session = {}
    for s, r in pair_set:
        by_session.setdefault(s, (s, r))
    result = {}

    def _add(item):
        if isinstance(item, dict):
            status = item.get('status') or item.get('run_status') or item.get('runStatus')
            if status is None:
                return
            sid = str(item.get('session_id') or item.get('sessionId') or '')
            rid = str(item.get('run_id') or item.get('runId') or '')
        elif isinstance(item, str):
            status, sid, rid = item, '', ''
        else:
            return
        status = str(status).strip().lower()
        if not status:
            return
        if sid and rid:
            key = (sid, rid)
            if key in pair_set:
                result[key] = status
        elif rid and rid in by_run:
            result[by_run[rid]] = status
        elif sid and sid in by_session:
            result[by_session[sid]] = status

    if isinstance(body, dict):
        for key in ('data', 'results', 'items', 'statuses', 'runs'):
            if isinstance(body.get(key), list):
                body = body[key]
                break
        else:
            if any(k in body for k in ('status', 'run_status', 'runStatus')):
                _add(body)
            else:
                for key, value in body.items():
                    if not isinstance(value, str):
                        continue
                    sid, sep, rid = str(key).partition(':')
                    if sep:
                        _add({'session_id': sid, 'run_id': rid, 'status': value})
                    elif str(key) in by_run:
                        _add({'run_id': str(key), 'status': value})
                    else:
                        _add({'session_id': str(key), 'status': value})
            if not result and len(pairs) == 1:
                status = (body.get('status') or body.get('run_status')
                          or body.get('runStatus')) if isinstance(body, dict) else None
                if status:
                    result[(str(pairs[0][0]), str(pairs[0][1]))] = str(status).strip().lower()
            return result

    if isinstance(body, list):
        if all(isinstance(item, dict) for item in body):
            for item in body:
                _add(item)
        else:
            for (sid, rid), item in zip(pairs, body):
                status = str(item).strip().lower() if isinstance(item, str) else ''
                if status:
                    result[(str(sid), str(rid))] = status
    return result


def query_run_statuses(pairs, timeout: float = 10.0):
    """批量查询 run 状态：``POST {AGNO_BASE_URL}/sessions/query-status``。

    Args:
        pairs: ``[(session_id, run_id), ...]``。

    Returns:
        ``{(session_id, run_id): status_lower}``；请求失败/非 200 返回 ``None``
        （调用方据此不要降级成 N 次单查），成功但无数据返回 ``{}``。
    """
    import httpx
    from aiplatform import settings as _settings

    pairs = [(str(s), str(r)) for s, r in pairs if s and r]
    if not pairs:
        return {}
    base_url = (getattr(_settings, 'AGNO_BASE_URL', '') or '').rstrip('/')
    if not base_url:
        return None

    payload = [{'session_id': s, 'run_id': r} for s, r in pairs]
    try:
        resp = httpx.post(
            f'{base_url}/sessions/query-status', json=payload,
            headers=_build_headers(), timeout=timeout)
    except Exception as exc:
        logging.getLogger(__name__).warning(
            '[agno] query_run_statuses POST 异常 pairs=%d err=%s', len(pairs), exc)
        return None
    if resp.status_code != 200:
        logging.getLogger(__name__).info(
            '[agno] query_run_statuses 非 200 pairs=%d status=%s',
            len(pairs), resp.status_code)
        return None
    try:
        body = resp.json()
    except Exception:
        return {}
    return _parse_run_status_response(body, pairs)


async def drive_sse_to_channel_group(
    sse_iter: AsyncIterator[dict],
    channel_layer,
    group_name: str,
    log_tag: str = "sse-broadcast",
    on_first_progress=None,
    session_id: str = "",
    on_agent_text=None,
    on_new_pause=None,
    on_complete=None,
    on_run_id=None,
    on_error=None,
    on_event_processed=None,
    on_sub_run_terminal=None,
    broadcast: bool = True,
    interaction_context=None,
    registration_capability=None,
    pause_registrar=None,
) -> bool:
    """消费 async SSE iterator，每条事件通过 channel_layer.group_send 广播。

    特殊事件处理：
      - _hil_repaused → 广播 HILRequired 后终止（视为有进度）
      - _agno_error   → 广播 HILError 后触发 on_error 再终止
      - 异常          → 广播 HILError 后终止

    Args:
        sse_iter: agno SSE async generator
        channel_layer: Django channels layer instance
        group_name: 广播目标 channel group
        log_tag: 日志前缀
        on_first_progress: 可选异步回调，收到第一个非错误事件时触发（用于延迟确认通知）
        on_agent_text: 可选异步回调，内容类事件（RunContent/RunResponse/RunResponseContent，
            含 CustomEvent 解包）广播后触发，**按 Agno run 归属分流主/子 agent 内容**。签名
            ``on_agent_text(text, *, run_id, workflow_run_id, agent_id, agent_name,
            nested_depth, is_main)``——``is_main`` 主判据 ``nested_depth``（0=主 workflow 层、
            1=子 agent 执行层），缺失时正向信号兜底（带 agent_id→子、无 agent_id→主）。
            gate 对主+子内容事件都触发（不再丢弃子内容），由调用方按 ``is_main`` 路由到
            主 writer / per-agent 子 writer。默认 None，向后兼容（调用方不传则不触发）。
        on_new_pause: 可选异步回调，检测到 StepExecutorPaused/RemoteAgentHITLRequest 且
            ``save_hil_pause_context`` 已写入后触发，参数为 pause 上下文 dict
            （hitl_id/pause_run_id/workflow_id/step_requirements）。**SHALL NOT 终止流**——
            触发后继续 ``async for`` 消费（与 consumers.py 一致）。moderator 据此发下一轮问题。
        on_complete: 可选异步回调，WorkflowCompleted/WorkflowError 删缓存分支内触发，
            参数为事件 dict。moderator 据此发"任务完成"并置 done。
        on_run_id: 可选异步回调，SSE 流首次提取到 run_id（优先 workflow_run_id）时触发，
            参数为 run_id 字符串。spawn 路径据此回写 ChatSession.run_id，让排队门控下次
            能查到本轮新建的 run。默认 None，向后兼容。
        on_error: 可选异步回调，``_agno_error`` 事件（RunError/ResumeError/ReconnectError
            等非终态错误，如 Agno 调 LLM 400 tool_calls 残缺）广播 HILError 到 web 端后
            触发，参数为错误事件 dict（含 ``event`` 与 ``content``）。moderator 据此把错误
            文案转发到 IM 群并置 done，避免群友既看不到 agent 回复也看不到错误、最后被
            虚假"任务完成"糊弄。**SHALL 终止流**——触发后 return。默认 None，向后兼容。
        on_event_processed: 可选异步回调，**每条非早退事件**（Channels 广播 + ``on_run_id``/
            ``on_agent_text``/``on_complete``/``on_new_pause`` 等回调）处理完之后触发，参数为
            事件 dict。moderator 据此推进续答流断点 cursor（``last_event_index`` + ``card_state``
            快照）并刷新重连单群锁 TTL（活锁，防 sweep 对活跃流式群双消费）——见
            moderator-awaiting-reply-reconnect spec task 3.1。回调异常仅记日志不阻断流；
            回调体按自身 ``finalized`` 守卫，终态事件后本调用为 no-op（终态已 clear cursor）。
            默认 None，向后兼容（web 侧不传则不触发，drive_sse 行为不变）。
        on_sub_run_terminal: 可选异步回调，子 run（``nested_depth=1``）终态事件触发——
            ``RunCompleted``/``RunError``（普通 agent 子 run）或 ``WorkflowCompleted``/
            ``WorkflowError``（嵌套 workflow 子 run）。参数为 dict（``event``/``run_id``/
            ``workflow_run_id``/``agent_id``/``agent_name``/``nested_depth``/``content``/
            ``is_error``）。调用方据此按 ``run_id`` 归属 ``finalize``/``finalize_error`` 对应
            子 writer。现有 gate 无任何 ``RunCompleted`` 分支且 ``on_complete`` 被主层
            （``_is_main_layer``）门控，子 run 终态 MUST 经本回调显式送达，MUST NOT 借
            ``on_agent_text``/``on_complete`` 顺带。主层（nd=0）同事件不触发本回调，仍走原
            ``on_complete`` 终态守卫。默认 None，向后兼容。

        interaction_context: 可选的新仲裁协议上下文（普通群）。只是数据，
            **不授予登记能力**；其协议字段不能替代能力/持久证据。
        registration_capability: 可选进程内登记能力（提案 3 隔离环境签发）。
            首次 canonical 暂停登记必须提供；同一精确 run 已有持久
            interaction_v1 证据的执行延续可不传，由 store 按精确
            pcs+aid+run 恢复资格。无效/伪造能力失败关闭、不登记。

    Returns:
        bool: True 表示 SSE 流中有实际进度事件，False 表示流空或立即出错
    """
    async def _send(message: dict) -> None:
        if not broadcast or channel_layer is None:
            return
        try:
            await channel_layer.group_send(
                group_name, {"type": "send_data", "message": message})
        except Exception as exc:
            logger.debug(f"[{log_tag}] group_send 失败: group={group_name} err={exc}")

    progress_seen = False
    run_id_extracted = False
    # 主层文本累积（Part 3 判据）：on_agent_text 对 is_main=true 非空文本触发后累积，
    # 或 Part 3 喂 WorkflowCompleted.content 后追加。喂出判据 = "最终内容是否已被主卡覆盖"：
    # 主文本累积已以该 content 结尾（非委派 workflow，主 agent 自产最终 RunContent，content
    # 与已流式推送的最终回复一致）→ 已喂出 → 不重复喂；否则（委派/混合 workflow——主 agent
    # 无 RunContent，或只说旁白后委托子 agent、最终答案落 WorkflowCompleted.content）→ Part 3
    # 喂主卡防空窗。**不能用"是否见过任何主内容"置位**：主 agent 委托前一句简短旁白即触发
    # 置位，混合工作流的最终回复会从主卡静默消失（与"不截断"意图相悖）。
    _main_text_accum = ''

    async def _mark_progress() -> None:
        nonlocal progress_seen
        if not progress_seen:
            progress_seen = True
            if on_first_progress:
                try:
                    await on_first_progress()
                except Exception as cb_exc:
                    logger.warning(f"[{log_tag}] on_first_progress 回调异常: {cb_exc}")

    try:
        async for obj in sse_iter:
            # 事件级 dump（推理泄漏定位用）：MODERATOR_SSE_DUMP_EVENTS=true 时把每条原始
            # SSE 事件全字段打到日志，定位「reasoning 混进卡正文」到底落在哪个事件/哪个
            # 字段（RunContent.content 上游合并 vs 裸事件误判主卡）。默认关，仅诊断用。
            if str(getattr(settings, 'MODERATOR_SSE_DUMP_EVENTS', '')).strip().lower() in ('1', 'true', 'yes'):
                try:
                    logger.info('[%s] SSE-DUMP %s', log_tag,
                                json.dumps(obj, ensure_ascii=False, default=str)[:2000])
                except Exception as _dump_exc:
                    logger.warning('[%s] SSE-DUMP failed: %s', log_tag, _dump_exc)

            if obj.get("_hil_repaused"):
                await _mark_progress()
                await _send({
                    "event": "HILRequired",
                    "session_id": obj.get("session_id", ""),
                    "run_id": obj.get("run_id", ""),
                    "step_requirements": [],
                })
                logger.info(f"[{log_tag}] 再次暂停")
                return True

            if obj.get("_agno_error"):
                await _send({
                    "event": obj.get("event", "HILError"),
                    "content": obj.get("content", ""),
                    "session_id": session_id
                })
                # on_error：把 Agno 非终态错误（如调 LLM 400 tool_calls 残缺）透传给
                # moderator，让它转发错误文案到 IM 群并置 done。此前 _agno_error 仅广播
                # 到 web 端便 return，群友既看不到 agent 回复也看不到错误，后续还可能被
                # 兜底逻辑误发虚假"任务完成"。回调体内做状态前置校验防同流竞态。
                if on_error:
                    try:
                        await on_error(obj)
                    except Exception as cb_exc:
                        logger.warning(f"[{log_tag}] on_error 回调异常: {cb_exc}")
                return progress_seen

            await _mark_progress()
            await _send(obj)

            # ── 提取 run_id（首次出现） ──────────────────────────────────
            # 优先 workflow_run_id（workflow 级，reconnect/门控 GET 用这个），
            # 与 consumers.py::_consume_agno_stream 口径一致。提取后触发 on_run_id
            # 回调（spawn 路径据此回写 ChatSession.run_id，让排队门控下次能查到）。
            if not run_id_extracted and on_run_id:
                _rid = obj.get("workflow_run_id") or obj.get("run_id") or ""
                if _rid:
                    run_id_extracted = True
                    logger.info(f"[{log_tag}] 提取到 run_id={_rid} (来自 "
                                f"{'workflow_run_id' if obj.get('workflow_run_id') else 'run_id'})")
                    try:
                        await on_run_id(_rid)
                    except Exception as cb_exc:
                        logger.warning(f"[{log_tag}] on_run_id 回调异常: {cb_exc}")

            # ── run 身份与 is_main（主/子 agent 内容路由判据，fix-stream-card-run-separation）──
            # 从事件 obj 直接取 run_id/workflow_run_id/agent_id/agent_name/nested_depth。
            # 实测两种委派模式坐实判据：
            # - 嵌套 workflow 型子 run：子 agent 内容 nd=1，主 agent nd=0。
            # - 委派型子 agent（step executor 在主 workflow 层 loop_execute 直接委派单 agent）：
            #   其 RunContent/RunCompleted **全部 nd=0**，与主 agent 无差异——nd 判据对此型
            #   完全失效。唯一可靠区分信号 = agent_id：主恒为 'main-agent'，委派子 agent
            #   为真实名字。parent_run_id Agno 从不发射（不追）。
            _nd = obj.get('nested_depth')
            _run_id = obj.get('run_id') or ''
            _workflow_run_id = obj.get('workflow_run_id') or ''
            _agent_id = obj.get('agent_id') or obj.get('agentId') or ''
            _agent_name = obj.get('agent_name') or obj.get('agentName') or ''

            # is_main（内容路由判据）：
            #   is_main = not (nd==1 or (agent_id and agent_id != 'main-agent'))
            # - nd==1 → 嵌套型子 agent → is_main=False（子 RunResponse/RunResponseContent 等
            #   旧事件可能不带 agent_id，nd 是唯一信号）
            # - nd 非 1（含 0/缺失）但 agent_id 存在且 != 'main-agent' → 委派型子 agent → is_main=False
            # - 其余（无 agent_id，或 agent_id=='main-agent'）→ 主 → is_main=True
            # 旧判据 is_main=(_nd==0) 把委派型子内容（nd=0 但 agent_id!='main-agent'）误判为主
            # → 混进主卡（实测坐实）。nd 缺失且无 agent_id → 主（向后兼容不带该字段的事件/
            # Agno 版本，宁漏勿杀只对此无 agent_id 的边界生效）。
            _is_main = not (_nd == 1 or (bool(_agent_id) and _agent_id != 'main-agent'))

            # 会话终态判定（_is_main_layer，与内容路由分离）：主 workflow 层（0/缺失）vs 子
            # workflow（1）。子 workflow 的 WorkflowCompleted 是中间完成，不是会话终态——提前
            # 触发 on_complete 会让流式卡在主 agent 后续 RunContent（子 agent 完成后才汇总的
            # 最终回复）到达前定稿，并过早清 hitl_pause_ctx / 发 just_completed 进展
            # （extract_paused_hitl_questions 抽出已答历史问题渲染成"等待用户回答"）。
            # 实测坐实。终态守卫（WorkflowCompleted/on_complete）仅主层触发，与内容路由
            # （is_main）是两件事——nd 在时 _is_main_layer==_is_main，nd 缺失时终态事件仍按
            # _is_main_layer 守卫（终态事件实测恒带 nd，缺失分支极少触达）。
            _is_main_layer = (_nd is None or _nd == 0)

            # on_agent_text：内容类事件广播后提取文本片段触发（主+子都触发，带 is_main）。
            # 主层（is_main=true）→ 主 writer；子层（is_main=false）→ 调用方按 agent_id 取/建
            # 子 writer 路由。不再仅对主层触发、不再丢弃子内容——子 agent 独立流式卡。判据用
            # nested_depth（is_main），NOT run_id 冒号：主 workflow 的 loop_execute 委派 agent，
            # 其 RunContent run_id 形如 "direct:<uuid>:<workflow_run_id>"（含冒号）但
            # nested_depth=0 是主层（实测示例12）。旧冒号判据把这类主 agent 回复也过滤了。
            # 主层 WorkflowCompleted.content 不在此触发——由下方 Part 3 分支显式处理（避免双重
            # 喂 + is_complete_content 标记丢失：通用块会把 _main_content_seen 置位使 Part 3 被跳过，
            # 委派/非委派均会重复或错失）。
            _event_name_for_text = obj.get('event') or obj.get('type') or ''
            if on_agent_text and _event_name_for_text != 'WorkflowCompleted':
                try:
                    _text = _extract_agent_text(obj)
                    if _text:
                        await on_agent_text(
                            _text,
                            run_id=_run_id,
                            workflow_run_id=_workflow_run_id,
                            agent_id=_agent_id,
                            agent_name=_agent_name,
                            nested_depth=_nd,
                            is_main=_is_main,
                        )
                        if _is_main:
                            _main_text_accum += _text
                except Exception as cb_exc:
                    logger.warning(f"[{log_tag}] on_agent_text 回调异常: {cb_exc}", exc_info=True)

            # WorkflowCompleted → 标记关联的 context messages 为已消费（仅主 workflow 层：
            # 子 workflow 完成非会话终态，提前标记会让会话仍在跑时把 context messages 误置已消费）
            event_name = obj.get("event") or obj.get("type") or ""
            # session_id 优先取事件体；缺失时回退调用方传入的 session_id（终态事件
            # 可能不带 session_id，但调用方必然知道是哪个会话）。
            _session_id = obj.get("session_id") or session_id or ""
            _run_id = obj.get("run_id") or ""
            if (event_name == "WorkflowCompleted"
                    and _session_id and _is_main_layer):
                try:
                    await database_sync_to_async(
                        mark_context_messages_consumed
                        )(_session_id, _run_id)
                except Exception as exc:
                    logger.warning(f"[{log_tag}] 标记 context messages consumed 失败: {exc}")
                # 委派 workflow 主卡内容兜底（Part 3）：主 agent 无 nd=0 RunContent 时最终输出
                # 落在 WorkflowCompleted.content。在此提取并经 on_agent_text(is_main=true) 喂
                # 主 writer 防空窗。MUST 先于同事件 on_complete（调用方 _finish_reply 会定稿主卡，
                # 之后 push 打到已定稿卡 414）。喂出判据 = 主文本累积是否已含该 content（后缀
                # 等价）：非委派 workflow（主 agent 自产最终 RunContent）→ 累积已覆盖 → 不重复
                # 喂（主 writer 已由 RunContent 流式填充，仅作终态 finalize）；委派/混合 workflow
                # （主 agent 无 RunContent 或只旁白）→ 喂出防空窗——最终回复不因"见过主内容"被
                # 丢弃。workflow 最终输出=末位子 agent 输出时主卡/末位子卡可能重复，重复消解留
                # follow-up（不截断，事件层 run 分离本身即消解机制）。
                if on_agent_text:
                    _wc_text = _extract_agent_text(obj)
                    if _wc_text:
                        _wc_text_stripped = _wc_text.rstrip()
                        _already_fed = (
                            bool(_main_text_accum)
                            and _main_text_accum.rstrip().endswith(_wc_text_stripped)
                        )
                        if not _already_fed:
                            try:
                                await on_agent_text(
                                    _wc_text,
                                    run_id=_run_id,
                                    workflow_run_id=_workflow_run_id,
                                    agent_id=_agent_id,
                                    agent_name=_agent_name,
                                    nested_depth=_nd,
                                    is_main=True,
                                    is_complete_content=True,
                                )
                                _main_text_accum += _wc_text
                            except Exception as cb_exc:
                                logger.warning(
                                    f"[{log_tag}] on_agent_text(WorkflowCompleted content) 回调异常: "
                                    f"{cb_exc}", exc_info=True)
            # 终态事件 → 清除 HITL 暂停上下文缓存，防止后续读到已结束 run 的
            # stale run_id / step_requirements 而误触发 resume。
            # 仅清理确定终态：WorkflowCompleted（正常完成）/ WorkflowError（workflow
            # 级错误，不可恢复）。**不**含 RunError——RunError 可能在 HITL 暂停期间作为
            # 中途错误出现，run 仍可能存活可 resume；清掉会让后续 resume 因缺上下文 404。
            # 仅主 workflow 层（_is_main_layer）：子 workflow（nd=1）的 WorkflowCompleted
            # 是中间完成，提前清会让会话仍在跑时读到缺失上下文。
            # 用 clear_hil_pause_context（cache + DB last_activity.review 双清）而非只删
            # cache——task #45：Web 答案 resume 后 agent 终态若只删 cache、DB review 的
            # answered/step_requirements 残留，card_pending 门控会误判「还 pending」。
            if (event_name in ("WorkflowCompleted", "WorkflowError")
                    and _session_id and _is_main_layer):
                try:
                    from agent.utils.hil_pause import clear_hil_pause_context
                    await database_sync_to_async(clear_hil_pause_context)(_session_id)
                except Exception as exc:
                    logger.warning(f"[{log_tag}] 清除 hitl_pause_ctx 失败: {exc}")
                # on_complete：终态事件删缓存后触发（moderator 发"任务完成"并置 done）。
                # 不 return——本分支本就是终态，循环自然结束；回调做状态前置校验防同流竞态。
                if on_complete:
                    try:
                        await on_complete(obj)
                    except Exception as cb_exc:
                        logger.warning(f"[{log_tag}] on_complete 回调异常: {cb_exc}")
            # on_sub_run_terminal：子 run 终态事件触发，调用方按 run_id 归属 finalize/finalize_error
            # 对应子 writer。现有 gate 无任何 RunCompleted 分支、on_complete 被主层（_is_main_layer）
            # 门控，子 run 终态 MUST 经本回调显式送达（MUST NOT 借 on_agent_text/on_complete 顺带）。
            # 主层 WorkflowCompleted/WorkflowError（nd=0/缺失）不触发本回调，仍走原 on_complete 终态守卫。
            # 覆盖（2026-08-05 修正，兼顾嵌套型 + 委派型子 run）：
            # - RunCompleted/RunError：agent_id 存在且 != 'main-agent' 即子 run 终态（嵌套型 nd=1 +
            #   委派型 nd=0 loop_execute，后者旧 _nd==1 判据漏掉→子卡 finalize 靠 _finalize_sub_writers
            #   兜底延后到主轮结束）；agent_id=='main-agent'/无 → 主 agent 终态不触发。
            # - WorkflowCompleted/WorkflowError：仅 nd=1（嵌套 workflow 子 run）触发；nd=0/缺失是主
            #   workflow 终态（会话终态，走 on_complete）。
            _is_sub_run_terminal = (
                event_name in ("RunCompleted", "RunError")
                and bool(_agent_id) and _agent_id != 'main-agent'
            ) or (
                event_name in ("WorkflowCompleted", "WorkflowError") and _nd == 1
            )
            if on_sub_run_terminal and _is_sub_run_terminal:
                try:
                    await on_sub_run_terminal({
                        "event": event_name,
                        "run_id": _run_id,
                        "workflow_run_id": _workflow_run_id,
                        "agent_id": _agent_id,
                        "agent_name": _agent_name,
                        "nested_depth": _nd,
                        "content": obj.get("content") or "",
                        "is_error": event_name in ("RunError", "WorkflowError"),
                    })
                except Exception as cb_exc:
                    logger.warning(f"[{log_tag}] on_sub_run_terminal 回调异常: {cb_exc}")
            # 暂停事件 → 更新 HITL 暂停上下文缓存（含 step_requirements）。
            # continue-workflow 再暂停走本函数（而非 consumer 的 _consume_agno_stream），
            # 若不在此写缓存，notify_group_on_review 的 _resolve_pause_key 会读到上一轮
            # 旧 step_requirements → content_hash 不变 → 误判"已发过"→ 新问题发不出群。
            # 关键：必须把事件体的 step_requirements 一起写入，否则同 run 下 A/B 问题
            # 的 pause_key 都退化为 run_id，无法区分。
            _resolved_event_name = event_name
            if _resolved_event_name == "CustomEvent" and obj.get("custom_event"):
                _resolved_event_name = obj["custom_event"]
            if _session_id and _resolved_event_name in (
                    "StepExecutorPaused", "RemoteAgentHITLRequest"):
                _hitl_id = obj.get("hitl_id") or obj.get("hil_id") or ""
                # 优先 workflow_run_id（顶层 workflow run）而非 run_id：子 agent 远程 HITL
                # （RemoteAgentHITLRequest，A 分支）事件体的 run_id 是子 agent 内部 run，
                # GET 顶层 workflow runs 接口必 404，致 ensure_pause_step_requirements_loaded
                # 补全失败→卡片选项缺失。workflow_run_id 才是顶层 run（GET 200）。与 1582 行
                # 门控口径一致。B 分支（StepExecutorPaused 主 agent 本地）run_id==workflow_run_id
                # 无变化，向后兼容。实测坐实。
                _pause_run_id = obj.get("workflow_run_id") or obj.get("run_id") or ""
                _pause_wf_id = obj.get("workflow_id") or ""
                _pause_step_reqs = obj.get("step_requirements") or obj.get("stepRequirements") or []
                # confirmation_requests / output_review_requests：仅 RemoteAgentHITLRequest
                # （远程子 Agent）事件体直接携带（task_events.py:200-201）；StepExecutorPaused
                # （主 Agent 本地）事件体不直接带、由 Agno 侧聚合进 /activity review 顶层，
                # 该场景无 hitl_id 走退化 spawn、取不到不报错。两字段取不到视为空。
                _confirmation_reqs = obj.get("confirmation_requests") or obj.get("confirmationRequests") or []
                _output_review_reqs = obj.get("output_review_requests") or obj.get("outputReviewRequests") or []
                # user_feedback_schema / user_input_schema：子 agent 远程 HITL（A 分支，
                # RemoteAgentHITLRequest）事件体直接携带顶层 schema（选择题 options 在
                # user_feedback_schema、填空在 user_input_schema），而事件体不带
                # step_requirements，且暂停态 GET 顶层 workflow run 也不返回 step_requirements
                # （实测：GET 200 但顶层无 step_requirements 字段，
                # 只有 events）。渲染侧 A 分支读 review.user_feedback_schema（P3 顶层）取选项，
                # 故事件体到达时必须落盘，否则发空选项卡。StepExecutorPaused（主 agent 本地）
                # 事件体不直接带、由 Agno 聚合进 /activity review 顶层，取不到视为空。
                _user_feedback_schema = obj.get("user_feedback_schema") or obj.get("userFeedbackSchema") or []
                _user_input_schema = obj.get("user_input_schema") or obj.get("userInputSchema") or []
                if _hitl_id or _pause_run_id:
                    try:
                        # 提案 4：**唯一** canonical 暂停首次登记接点（普通群新协议）。
                        # 必须早于 save_hil_pause_context 与 on_new_pause；没有可信上下文
                        # （legacy/生产默认）不登记，其他快照入口也不得补登记。
                        if pause_registrar is not None and interaction_context is not None:
                            try:
                                # 提案 4：**唯一** canonical 暂停首次登记接点（普通群新协议）。
                                # 必须早于 save_hil_pause_context 与 on_new_pause；没有可信上下文
                                # （legacy/生产默认）不登记，其他快照入口也不得补登记。
                                # 登记实现由调用方以回调传入，
                                # 核心不 import canonical store。
                                _pause_branch = (
                                    'A' if _resolved_event_name
                                    == 'RemoteAgentHITLRequest' else 'B')
                                _pause_step_id = (
                                    obj.get('step_id')
                                    or obj.get('stepId') or '')
                                _pause_seq = obj.get('pause_seq') or 0
                                _question_payload = {
                                    'hitl_id': _hitl_id,
                                    'step_id': _pause_step_id,
                                    'step_requirements': _pause_step_reqs,
                                    'confirmation_requests': _confirmation_reqs,
                                    'output_review_requests': _output_review_reqs,
                                    'user_feedback_schema': _user_feedback_schema,
                                    'user_input_schema': _user_input_schema,
                                }
                                _registration = await database_sync_to_async(
                                    pause_registrar,
                                )(
                                    interaction_context=interaction_context,
                                    session_id=_session_id,
                                    branch=_pause_branch,
                                    hitl_id=_hitl_id,
                                    top_level_run_id=_pause_run_id,
                                    step_id=_pause_step_id,
                                    pause_seq=_pause_seq,
                                    question_payload=_question_payload,
                                    registration_capability=(
                                        registration_capability),
                                )
                                if not _registration.ok:
                                    logger.warning(
                                        '[%s] canonical 暂停未登记（后续发卡将失败关闭）'
                                        ' session=%s branch=%s run=%s reason=%s',
                                        log_tag, _session_id, _pause_branch,
                                        _pause_run_id, _registration.reason)
                            except Exception as _canon_exc:
                                logger.warning(
                                    '[%s] canonical 暂停登记异常（不阻断流）'
                                    ' session=%s err=%s', log_tag, _session_id,
                                    _canon_exc)
                        from agent.utils.hil_pause import (
                            save_hil_pause_context, clear_stale_hitl_questions)
                        from agent.utils.hitl_resume import _current_step_answered
                        # 第二轮+ HITL 回归修复：save 是 merge 语义（空值不覆盖），第二轮
                        # StepExecutorPaused 事件体不带 step_requirements，会残留第一轮已答
                        # step_requirements 致 _current_step_answered 短路（force_refresh 不 GET、
                        # _extract_hitl_questions 返回 []）。新一轮 pause 前定向清 stale 问题类
                        # 字段（保留 pause_user_id/pause_base_url 等，避免 GET run 404）。
                        # 触发条件（组合）：跨 hitl / 跨 run / 同 run 但旧 step 已答完。同 run
                        # 追加且旧 step 未答完不清（保留 merge 累积语义，由 force_refresh 重取）。
                        def _should_clear_stale_questions():
                            from django.core.cache import cache
                            from agent.models import ChatSession
                            existing = cache.get(f'hitl_pause_ctx:{_session_id}') or {}
                            existing_hitl_id = (existing.get('hitl_id') or '').strip()
                            existing_run_id = (existing.get('pause_run_id') or '').strip()
                            # 跨 hitl / 跨 run 新暂停
                            if (existing_hitl_id and _hitl_id
                                    and existing_hitl_id != _hitl_id):
                                return True
                            if (existing_run_id and _pause_run_id
                                    and existing_run_id != _pause_run_id):
                                return True
                            # tool 型 A 分支连续暂停（选择题→填空题）残留修复（现场 session
                            # 6313c052：ask_user 选项轮作答「需要修改」后，同 run 以 get_user_input
                            # 填空轮再暂停，两轮不同 hitl_id 却渲染进同一张卡）：本轮事件体自带问题
                            # schema（user_feedback_schema / user_input_schema 其一），说明是全新
                            # 一道题；而上一轮 A 分支作答经 async_hitl_resume_and_reconnect →
                            # drop_stale_hitl_id 只清了 hitl_id，问题类 schema 按 save 的 merge 语义
                            # （空值不覆盖）残留在 cache。此时跨 hitl 判据因 existing_hitl_id 已被清
                            # 而失效、同 run 又无 step_requirements（tool HITL 事件体不带），上面两条
                            # ＋下面「旧 step 已答完」三条全漏判，旧 schema 会与本轮 schema 混血进同
                            # 一张卡。本轮带 schema 且缓存残留任一问题类字段即清，紧随的 save 用本轮
                            # 权威 schema 写回、不留空窗。B 分支（StepExecutorPaused）事件体不带这两
                            # 个 schema，_user_feedback_schema/_user_input_schema 均空、不触发本条，
                            # 保住其 step_requirements 累积语义。
                            if (_user_feedback_schema or _user_input_schema) and any(
                                    existing.get(k) for k in (
                                        'user_feedback_schema', 'user_input_schema',
                                        'confirmation_requests', 'output_review_requests')):
                                return True
                            # 同 run 但旧 step 已答完（核心：ABC→ABCD 同 run 场景靠此区分）
                            merged_review = dict(existing)
                            if not merged_review.get('step_requirements'):
                                cs = ChatSession.objects.filter(
                                    session_id=_session_id).first()
                                la_review = ((cs.last_activity if cs else None) or {}).get('review') or {}
                                merged_review.update({k: v for k, v in la_review.items() if v})
                            if merged_review.get('step_requirements') and _current_step_answered(merged_review):
                                return True
                            return False
                        cleared_stale_questions = False
                        try:
                            if await database_sync_to_async(_should_clear_stale_questions)():
                                await database_sync_to_async(clear_stale_hitl_questions)(_session_id)
                                cleared_stale_questions = True
                                logger.info(
                                    '[%s] cleared stale hitl questions before save '
                                    'session=%s hitl_id=%s run_id=%s',
                                    log_tag, _session_id, _hitl_id, _pause_run_id)
                        except Exception as exc:
                            logger.warning(
                                f"[{log_tag}] stale questions clear check failed: {exc}")
                        await database_sync_to_async(save_hil_pause_context)(
                            _session_id,
                            hitl_id=_hitl_id,
                            pause_run_id=_pause_run_id,
                            pause_workflow_id=_pause_wf_id,
                            step_requirements=_pause_step_reqs or None,
                            confirmation_requests=_confirmation_reqs or None,
                            output_review_requests=_output_review_reqs or None,
                            user_feedback_schema=_user_feedback_schema or None,
                            user_input_schema=_user_input_schema or None,
                        )
                        # 状态转换补完整：clear stale → save route fields → reload
                        # current step_requirements。41236b0 只 clear 不补，第二轮
                        # StepExecutorPaused 事件体不带 step_requirements 致 merge 语义
                        # 空窗（旧问题已清、新问题没补），下游发卡拿到只有路由字段无问题
                        # 字段的中间状态渲染成 fallback。仅在「确实清过 stale + 事件体本
                        # 轮无 step_requirements + 有 pause_run_id」时补，首轮 pause 通常
                        # 不清 stale 故不额外 GET，不劣化首轮发卡延迟。补全发生在
                        # on_new_pause 之前，使后续消费点尽量读到完整 step_requirements。
                        if (cleared_stale_questions
                                and not _pause_step_reqs
                                and _pause_run_id):
                            try:
                                from agent.utils.hitl_requirements import (
                                    ensure_pause_step_requirements_loaded)
                                await database_sync_to_async(
                                    ensure_pause_step_requirements_loaded)(
                                    _session_id,
                                    force_refresh=True,
                                    skip_if_current_answered=True,
                                )
                            except Exception as exc:
                                logger.warning(
                                    f"[{log_tag}] post-save step_reqs reload failed: {exc}")
                    except Exception as exc:
                        logger.warning(
                            f"[{log_tag}] save_hil_pause_context failed: {exc}")
                    # on_new_pause：暂停上下文写入后触发（moderator 重读 hitl_pause_ctx
                    # 计算新 pause_key 发下一轮问题）。**SHALL NOT 终止流**——不 return，
                    # 继续 async for 消费（与 consumers.py 一致：遇暂停只 save 并继续消费，
                    # 仅 _agno_error 终止流）。SHALL NOT 解开 stream_continue 的 _hil_repaused
                    # 早退注释。回调体内做状态前置校验防同流竞态（on_new_pause 后又 on_complete）。
                    if on_new_pause:
                        try:
                            await on_new_pause({
                                'hitl_id': _hitl_id,
                                'pause_run_id': _pause_run_id,
                                'workflow_id': _pause_wf_id,
                                'step_requirements': _pause_step_reqs or [],
                                'confirmation_requests': _confirmation_reqs or [],
                                'output_review_requests': _output_review_reqs or [],
                            })
                        except Exception as cb_exc:
                            logger.warning(f"[{log_tag}] on_new_pause 回调异常: {cb_exc}")
            # on_event_processed：每条非早退事件处理完（广播 + on_run_id/on_agent_text/
            # on_complete/on_new_pause 等回调之后）触发（moderator-awaiting-reply-reconnect
            # spec task 3.1）。moderator 闭包内据此推进续答流断点 cursor + 刷新重连单群锁 TTL
            # （活锁，防 sweep 对活跃流式群双消费）。回调异常仅记日志不阻断流；回调体按 finalized
            # 守卫，终态事件后本调用为 no-op（终态已 clear cursor）。默认 None，向后兼容。
            if on_event_processed:
                try:
                    await on_event_processed(obj)
                except Exception as cb_exc:
                    logger.warning(f"[{log_tag}] on_event_processed 回调异常: {cb_exc}")
    except Exception as exc:
        logger.error(f"[{log_tag}] broadcast 异常: {exc}", exc_info=True)
        await _send({
            "event": "HILError",
            "content": f"{log_tag} 异常: {type(exc).__name__}: {exc}",
        })

    return progress_seen


# ---------------------------------------------------------------------------
# hitl_resume + SSE reconnect（共享异步函数）
# ---------------------------------------------------------------------------

def _cache_get_pause_run_id(session_id: str) -> str:
    """从 ``hitl_pause_ctx:{session_id}`` cache 读 ``pause_run_id``（strip）。

    供 :func:`async_hitl_resume_and_reconnect` 在 Agno ``/api/hitl/resume`` 响应不带
    run_id、调用方也未显式传 run_id 时做末级兜底。抽成模块级纯函数便于单测 patch，
    避免在 async 体内直接 patch ``django.core.cache`` 的繁琐。

    读失败 / cache 缺失 / 字段空 → 返回 ``''``，由调用方判空走安全网。
    """
    try:
        from django.core.cache import cache as _cache
        _ctx = _cache.get(f'hitl_pause_ctx:{session_id}') or {}
        return (_ctx.get('pause_run_id') or '').strip()
    except Exception as _exc:
        logger.warning(f"[Agno][HITL] cache 兜底读 pause_run_id 失败 "
                       f"(session_id={session_id}): {_exc}")
        return ''


class HitlResumeRunMismatch(RuntimeError):
    """严格 resume 的响应 run 与调用方精确 expected run 不一致。

    POST 已发出但无法证明落在目标 run 上：调用方 MUST 记录 unknown/失败关闭，
    **不得**用响应里的其他 run 接 SSE 或当作本次作答已受理。
    """


async def async_hitl_resume_and_reconnect(
    session_id: str,
    hitl_id: str,
    resume_body: dict = None,
    agent_url: str = None,
    user_id: str = None,
    run_id: str = None,
    expected_run_id: str = '',
    **kwargs,
) -> tuple[dict, AsyncIterator[dict]]:
    """hitl_resume POST + SSE reconnect 一体化函数。

    Args:
        session_id: 会话 ID
        hitl_id: HITL 暂停 ID
        resume_body: 透传给 agno hitl/resume 的请求体（不含 hitl_id，会自动注入）。
                     例如 {"user_inputs": [...], "confirmations": [...]} 等任意字段。
                     若为 None 则从 kwargs 中取 user_inputs/user_selections/confirmations
                     以保持向后兼容。
        agent_url: 可选，指定 agent/workflow URL
        user_id: resume 操作人标识，格式为 f"{group_name}_{user_email}"
        run_id: 可选，调用方已知的 pause_run_id。Agno ``/api/hitl/resume`` 响应**不返回
                run_id**（仅确认 resume 操作），本函数据此兜底接回 SSE 流（见下方 reconnect）。
        expected_run_id: **仅严格新协议 resume** 传。非空时响应若带 run_id 必须精确
                相等，否则抛 ``HitlResumeRunMismatch``（不把响应 run 当 caller run，
                也不用它接 SSE）；响应缺 run_id 时用 expected 接回。legacy 不传，
                行为逐字不变。
        **kwargs: 向后兼容旧调用方式（user_inputs, user_selections, confirmations 等）

    Returns:
        (response_json, sse_iterator)

    Raises:
        httpx.HTTPStatusError / httpx.HTTPError: POST 阶段异常
        HitlResumeRunMismatch: 严格 expected run 与响应 run 不一致
    """
    if not agent_url:
        base = settings.AGNO_BASE_URL.rstrip('/')
        workflow_id = getattr(settings, 'AGNO_WORKFLOW_ID', 'orchestrationworkflow')
        agent_url = f"{base}/workflows/{workflow_id}"

    # POST hitl/resume
    url = _append_session_id(
        f"{settings.AGNO_BASE_URL.rstrip('/')}/api/hitl/resume", session_id)

    # 构建请求体：优先使用 resume_body 透传，否则从 kwargs 组装（向后兼容）
    if resume_body is not None:
        body = {"hitl_id": hitl_id, **resume_body}
    else:
        body = {"hitl_id": hitl_id}
        for key in ("user_inputs", "user_selections", "confirmations", "output_reviews"):
            val = kwargs.get(key)
            if val is not None:
                body[key] = val
    
    # user_id 放在 headers 中，而不是 body 中，以避免 Agno workflows router 误判为非用户操作。
    # headers 必须无条件初始化：调用方（_async_moderator_resume）不传 user_id 时，
    # 旧代码此处 headers 未定义，httpx.AsyncClient(headers=headers) 抛 UnboundLocalError，
    # POST /api/hitl/resume 根本没发出 → confirmation 未解除 → 主 agent 10min 超时退出。
    # 无 user_id 时退回标准 _build_headers()（Ingress Host 路由等）。
    if user_id:
        headers = _build_headers({"X-User-ID": user_id})
        # body["user_id"] = user_id
    else:
        headers = _build_headers()

    logger.info(f"[Agno][HITL] POST {url} (session_id={session_id}, hitl_id={hitl_id})")

    async with httpx.AsyncClient(timeout=120.0, headers=headers) as client:
        resp = await client.post(url, params={"session_id": session_id}, json=body)
        resp.raise_for_status()

    response_json = resp.json()

    # 严格新协议：调用方精确 expected run 是唯一可接回的目标。响应若携带其他 run，
    # 不能覆盖 caller，更不能拿去接 SSE（否则会把别的 run 的事件写进本次作答）。
    expected = (expected_run_id or '').strip()
    _resp_run_id = (response_json.get('run_id')
                    or response_json.get('workflow_run_id') or '')
    if expected and _resp_run_id and str(_resp_run_id).strip() != expected:
        logger.error(
            '[Agno][HITL] resume 响应 run 与 expected 不一致，拒绝接回 '
            'session_id=%s hitl_id=%s expected=%s response=%s',
            session_id, hitl_id, expected, _resp_run_id)
        raise HitlResumeRunMismatch(
            f'resume response run {_resp_run_id!r} != expected {expected!r}')

    # 2026-09-23（docs/BUG修复/A分支作答后缓存hitl_id残留-同run下轮B分支HITL卡被
    # pause_key污染吞掉-20260923.md）：作答即消费——POST 2xx 后定向清掉 hitl_pause_ctx
    # 里该 hitl_id（expect 匹配才删，缓存属别的轮次时不越权代清）。save 是 merge 语义
    # （空值不覆盖）、此前无任何作答路径清它，残留会让同 run 下轮 B 分支暂停的
    # pause_key 继承旧值 → SETNX 去重命中 → 新卡被吞；群文本作答亦被误路由到已消费 id。
    # 放在 SSE reconnect 之前（早于下一轮暂停事件到达）；失败仅记日志，不阻断 resume。
    # 空 hitl_id 跳过：expect='' 是无条件删除语义，防误删缓存里别的活跃轮次。
    try:
        if hitl_id:
            from agent.utils.hil_pause import drop_stale_hitl_id
            await database_sync_to_async(drop_stale_hitl_id)(session_id, expect=hitl_id)
    except Exception as exc:
        logger.warning(f"[Agno][HITL] drop stale hitl_id failed "
                       f"(session_id={session_id}, hitl_id={hitl_id}): {exc}")


    # reconnect
    # Agno /api/hitl/resume 响应**不返回 run_id**（仅确认 resume 操作，实测 session
    # 49c45123/1eb71eed：HTTP 200 但 body 无 run_id）。run_id 在 resume 时本就已知
    # （pause_run_id），按「响应 → 入参 → hitl_pause_ctx cache」三级兜底，避免因响应
    # 缺 run_id 放弃接回 SSE 流 → drive_sse 空流 had_progress=False → 误报"回填结论
    # 未收到确认"+ 漏发 resume 后立即产生的第2次 HITL（on_new_pause 无机会触发）。
    resp_run_id = response_json.get("run_id") or response_json.get("workflow_run_id") or ""
    run_id_source = ""
    if expected:
        # 严格路径：响应缺 run 时用调用方精确 expected，绝不用 cache/其他 run。
        run_id = expected
        run_id_source = "expected"
    elif resp_run_id:
        run_id = resp_run_id
        run_id_source = "response"
    elif run_id:
        run_id_source = "caller"
    else:
        # 末级兜底：从 hitl_pause_ctx cache 读 pause_run_id（web/knowledge 路径未显式传
        # run_id 时由此覆盖；moderator 路径已显式传，通常不走至此）。
        _cached = _cache_get_pause_run_id(session_id)
        if _cached:
            run_id = _cached
            run_id_source = "cache"

    last_event_index = response_json.get("last_event_index")
    if last_event_index is not None:
        try:
            last_event_index = int(last_event_index)
        except (TypeError, ValueError):
            last_event_index = None

    if not run_id:
        # 三级兜底全无（罕见：既无响应 run_id、调用方未传、cache 也无 pause_run_id），
        # 保留原安全网：返回空 generator，交调用方 had_progress=False 兜底，不破坏现有语义。
        logger.warning(f"[Agno][HITL] 响应缺少 run_id 且兜底未取到，无法 reconnect "
                       f"(session_id={session_id}, hitl_id={hitl_id})")
        async def _empty():
            return
            yield  # noqa: make it async generator
        return response_json, _empty()

    if run_id_source != "response":
        logger.info(f"[Agno][HITL] run_id 由 {run_id_source} 兜底 reconnect "
                    f"(session_id={session_id}, hitl_id={hitl_id}, run_id={run_id})")

    sse_iter = stream_sse_resume(
        agent_url=agent_url,
        run_id=run_id,
        last_event_index=last_event_index,
        session_id=session_id,
        log_tag=f"HITL-Resume-{hitl_id[:12]}",
    )
    return response_json, sse_iter


# ---------------------------------------------------------------------------
# hitl_resume 调用（review_callback 触发 —— 同步版本，保持向后兼容）
# ---------------------------------------------------------------------------
def call_hitl_resume(kb_session_id: str, hitl_id: str,
                     user_inputs=None, user_selections=None) -> bool:
    """向 Agno 发送 hitl_resume 请求以恢复上游 KB session。

    参照 consumers.py ``_handle_hitl_resume`` 的实现，透传 hitl_id / user_inputs /
    user_selections 至 Agno ``POST {AGNO_BASE_URL}/api/hitl/resume?session_id=``。
    请求体对齐 Agno ``_HitlResumeBody``:
        {"hitl_id": ..., "user_inputs": ..., "user_selections": ...}

    Args:
        kb_session_id: 上游 KB workflow 的 session_id（作为 query param）
        hitl_id: HITL 暂停标识，格式为 "hitl_{kb_run_id}"
        user_inputs: 用户输入（可选，原样透传）
        user_selections: 用户选择（可选，原样透传）

    成功返回 True，失败返回 False（仅记录日志，不抛异常）。
    """
    import httpx
    from agent.utils.agno import _build_headers

    url = f"{settings.AGNO_BASE_URL.rstrip('/')}/api/hitl/resume"
    headers = _build_headers()
    body = {
        "hitl_id": hitl_id,
        "user_inputs": user_inputs,
        "user_selections": user_selections,
    }

    logger.info(
        f"[ReviewCallback] hitl_resume POST {url} "
        f"(session_id={kb_session_id}, hitl_id={hitl_id})"
    )

    try:
        resp = httpx.post(
            url,
            params={"session_id": kb_session_id},
            json=body,
            headers=headers,
            timeout=30,
        )
        if resp.status_code < 300:
            logger.info(
                f"[ReviewCallback] hitl_resume 成功: kb_session_id={kb_session_id}, "
                f"hitl_id={hitl_id}, status={resp.status_code}"
            )
            return True
        else:
            logger.warning(
                f"[ReviewCallback] hitl_resume 非 2xx: kb_session_id={kb_session_id}, "
                f"hitl_id={hitl_id}, status={resp.status_code}, body={resp.text[:200]}"
            )
            return False
    except Exception as exc:
        logger.warning(
            f"[ReviewCallback] hitl_resume 异常: kb_session_id={kb_session_id}, "
            f"hitl_id={hitl_id}, error={exc}"
        )
        return False
