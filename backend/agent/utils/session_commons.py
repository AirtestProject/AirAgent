"""
agent/utils/session_commons.py

可复用的 Agno 会话公共工具函数，供 views.py（BaseAgnoTriggerView）、
consumers.py（WebSocket 长连接转发）和 tasks.py（run_automated_task 等）共同调用。
"""
import asyncio
import json
import logging
import socket as _socket_mod
import httpx
from urllib.parse import urlparse as _urlparse

from django.conf import settings as _settings
from django.db.models import Q

from agent.consumers.base import TASK_GROUP_PREFIX
from agent.models import ConnectorEnabled, SessionContextMessage, ChatSession, SessionFunction
from agent.utils.common import sanitize_channel_group_name
from api.models import GroupSettings
from django.utils import timezone

logger = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════════════════════
# 公共函数：构建 Agno WebSocket 连接 URL
# ══════════════════════════════════════════════════════════════════════════════

def build_agno_ws_url(session_id: str = "") -> str:
    """构建任务启动的 Ingress WebSocket 地址，携带 session_id 保持亲和性。"""
    url = _settings.AGNO_WS_URL
    if session_id:
        url = f"{url}?session_id={session_id}"
    return url


# ══════════════════════════════════════════════════════════════════════════════
# 公共函数：构建 Agno SSE /runs URL
# ══════════════════════════════════════════════════════════════════════════════

def build_agno_runs_url(session_id: str = "") -> str:
    """构建 Agno SSE /runs 端点地址。

    使用 AGNO_BASE_URL + workflow_id 构造 /runs URL。
    附加 session_id 查询参数供 nginx upstream_hash_by 路由到同一 Pod。

    Args:
        session_id: 会话 ID，用于 nginx upstream_hash_by 路由

    Returns:
        完整的 HTTP /runs URL 字符串（含 session_id 查询参数）
    """
    workflow_id = get_agno_run_mode_id()
    base_url = getattr(_settings, 'AGNO_BASE_URL', '')
    url = f"{base_url.rstrip('/')}/workflows/{workflow_id}/runs"
    if session_id:
        url = f"{url}?session_id={session_id}"
    return url


# ---------------------------------------------------------------------------
# 1. get_agno_run_mode_id
# ---------------------------------------------------------------------------

def get_agno_run_mode_id() -> str:
    """根据 settings.AGNO_MODE 返回对应的 workflow/team ID。"""
    from django.conf import settings
    if settings.AGNO_MODE == 'workflow':
        return settings.AGNO_WORKFLOW_ID
    elif settings.AGNO_MODE == 'teams':
        return settings.AGNO_TEAM_ID
    return settings.AGNO_WORKFLOW_ID


# ---------------------------------------------------------------------------
# 2. parse_agno_message
# ---------------------------------------------------------------------------

def parse_agno_message(raw: str) -> dict | None:
    """解析 Agno WebSocket 消息，兼容纯 JSON 和 SSE（event:/data:）两种格式。"""
    # 优先尝试直接 JSON 解析
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        pass

    # SSE 格式解析
    event_type = None
    json_str = None
    for line in raw.splitlines():
        line = line.strip()
        if line.startswith('event: '):
            event_type = line[7:].strip()
        elif line.startswith('data: '):
            json_str = line[6:].strip()

    if not json_str or json_str == '[DONE]':
        return None
    try:
        obj = json.loads(json_str)
        if event_type and not obj.get('event') and not obj.get('type'):
            obj['event'] = event_type
        return obj
    except json.JSONDecodeError:
        return None


# ---------------------------------------------------------------------------
# 3. start_agno_task
# ---------------------------------------------------------------------------

def mark_dispatch_phase(dispatch_state: dict | None, phase: str) -> None:
    """记录本次启动请求走到了哪一步（可选探针，``dispatch_state=None`` 时无操作）。

    供可信 attempt 通道（6.2）区分「本地可证明未发出」
    与「可能已发出」：

    - ``attempted``：即将调用真正网络边界（请求可能已被写出）；
    - ``sent``：已拿到响应/连接建立后的发送确认（``sent`` 蕴含 ``attempted``）。

    未置 ``attempted`` 即失败 ⇒ 构建/连接前失败，可证明零外发。本函数**不**记录任何
    请求内容或凭证，只标记阶段；默认 ``None`` 时既有调用行为零变化。
    """
    if dispatch_state is None:
        return
    try:
        dispatch_state[phase] = True
    except Exception:  # noqa: BLE001 - 探针失败不得影响发送
        pass


async def start_agno_task(agno_msg: dict,
                          *, dispatch_state: dict | None = None
                          ) -> tuple[bool, dict | str]:
    """
    启动 Agno 任务。根据 settings.AGNO_WORKFLOW_USE_SSE 决定走 SSE 还是 WebSocket。

    Args:
        dispatch_state: 可选的派发阶段探针（见 :func:`mark_dispatch_phase`）。

    Returns:
        (True, event_dict)   — 任务成功启动
        (False, error_str)   — 启动失败或超时
    """
    use_sse = getattr(_settings, 'AGNO_WORKFLOW_USE_SSE', True)
    if use_sse:
        return await start_agno_task_sse(
            agno_msg, dispatch_state=dispatch_state)
    return await _start_agno_task_ws(
        agno_msg, dispatch_state=dispatch_state)


# 流式转发模式下识别的 Agno 终止事件（也可被外部调用方复用）
SSE_TERMINAL_EVENTS = {
}


def _build_agno_sse_request(agno_msg: dict) -> tuple[str, dict, "object"]:
    """构建 Agno `/workflows/{id}/runs` SSE 请求的 url / payload / httpx 配置。

    给 ``start_agno_task_sse``（等启动确认）和 ``iter_agno_sse_events``（全程转发）共享。

    payload 字段构建复用 ``agent.utils.agno.build_sse_payload``，已实现：
      - 标量透传：``message``, ``session_id``, ``user_id``, ``model``
      - ``session_state`` JSON 序列化为 form 字段（承载 ``real_user_id`` 等
        真实用户身份；详见 ``agno/os/routers/workflows/router.py``，注意是
        ``session_state`` 而非 ``session_data``）

    本函数额外补齐 workflow 场景独有的：
      - ``background=true``（让 Agno 端任务后台运行，客户端断连不中止）
      - 由 ``workflow_id`` / ``session_id`` 拼装的 runs_url
      - httpx Timeout（来自 ``settings.AGNO_SSE_TIMEOUT``）
    """
    import httpx
    from agent.utils.agno import build_sse_payload

    session_id = agno_msg.get('session_id', '')
    runs_url = build_agno_runs_url(session_id)

    payload = build_sse_payload(agno_msg)
    payload["background"] = "true"

    # 传递 workflow_id（如果 agno_msg 中指定了）
    workflow_id = agno_msg.get("workflow_id")
    if workflow_id:
        base_url = getattr(_settings, 'AGNO_BASE_URL', '')
        runs_url = f"{base_url.rstrip('/')}/workflows/{workflow_id}/runs"
        if session_id:
            runs_url = f"{runs_url}?session_id={session_id}"

    timeout = httpx.Timeout(
        getattr(_settings, 'AGNO_SSE_TIMEOUT', 600.0),
        connect=30.0,
    )
    return runs_url, payload, timeout


def _build_agno_sse_headers() -> dict:
    """构建 Agno SSE 请求的 client header（主要处理集群内部 Host header）。"""
    _host_header = getattr(_settings, 'AGNO_HOST_HEADER', '') or ''
    return {"Host": _host_header} if _host_header else {}


def mark_session_failed(session_id: str) -> None:
    """启动失败 → 会话置 failed。ORM 单条 update，供流式/非流式共用。"""
    if not session_id:
        return
    updated = ChatSession.objects.filter(session_id=session_id).update(status='failed')
    logger.info('[SessionCommons] mark session failed session_id=%s, updated=%s',
                session_id, updated)


async def iter_agno_sse_events(agno_msg: dict,
                               *, dispatch_state: dict | None = None):
    """打开 Agno `/workflows/{id}/runs` SSE 流并逐个 yield 解析后的事件字典，
    直到遇到 `SSE_TERMINAL_EVENTS` 中任一事件或底层流自然结束。

    供需要「全程转发 Agno 流」的调用方使用（例如 view 层把 Agno SSE 转发给前端）。

    约定：
      - HTTP 非 200 → yield 一条 `{"event": "RunError", "content": "HTTP {status}: ..."}` 后结束
      - httpx 异常     → yield 一条 `{"event": "RunError", "content": "HTTP 请求异常: ..."}` 后结束
      - 遇到 `SSE_TERMINAL_EVENTS` 中任一事件 → yield 该事件后结束
      - 原始事件字典包含 Agno 返回的所有字段（event、type、content、run_id 等）

    ``dispatch_state``：可选的派发阶段探针（见 :func:`mark_dispatch_phase`）。
    由于本函数是异步生成器，第一次 ``__anext__`` 才真正发起 POST；调用方可据探针
    是否置 ``attempted`` 证明「从未进入网络边界」。
    """
    import httpx
    from asgiref.sync import sync_to_async

    runs_url, payload, timeout = _build_agno_sse_request(agno_msg)
    _client_headers = _build_agno_sse_headers()
    logger.info('[SessionCommons] iter_agno_sse_events: POST %s', runs_url)

    session_id = agno_msg.get('session_id', '')
    started = False
    try:
        async with httpx.AsyncClient(timeout=timeout, headers=_client_headers) as client:
            mark_dispatch_phase(dispatch_state, 'attempted')
            async with client.stream(
                "POST", runs_url, data=payload,
                headers={"Accept": "text/event-stream"},
            ) as resp:
                mark_dispatch_phase(dispatch_state, 'sent')
                if resp.status_code != 200:
                    err_text = ""
                    async for chunk in resp.aiter_text():
                        err_text += chunk
                        if len(err_text) > 500:
                            break
                    error_msg = f"HTTP {resp.status_code}: {err_text[:500]}"
                    logger.error('[SessionCommons] iter_agno_sse_events failed: %s', error_msg)
                    # 启动失败（非 200）→ 会话置 failed
                    await sync_to_async(mark_session_failed)(session_id)
                    yield {"event": "RunError", "content": error_msg}
                    return

                buffer = ""
                async for chunk in resp.aiter_text():
                    buffer += chunk
                    while "\n\n" in buffer:
                        block, buffer = buffer.split("\n\n", 1)
                        if not block.strip():
                            continue
                        obj = parse_agno_message(block)
                        if not obj:
                            continue
                        event = obj.get('event') or obj.get('type') or ''
                        started = True  # 已开始转发事件（任务已在 Agno 后台运行）
                        yield obj
                        if event in SSE_TERMINAL_EVENTS:
                            return

    except Exception as exc:
        logger.error('[SessionCommons] iter_agno_sse_events error: %s', exc)
        # 仅启动前异常（尚未 yield 任何事件）算启动失败；中途断连交 webhook 兜底
        if not started:
            await sync_to_async(mark_session_failed)(session_id)
        yield {"event": "RunError", "content": f"HTTP 请求异常: {exc}"}


async def start_agno_task_sse(agno_msg: dict,
                              *, dispatch_state: dict | None = None
                              ) -> tuple[bool, dict | str]:
    """
    通过 HTTP POST + SSE 启动 Agno workflow，等待 WorkflowStarted 事件。

    使用 /workflows/{id}/runs 端点，background=true, stream=true。
    只需读取 SSE 流的第一个 WorkflowStarted 事件即可确认启动成功。

    Args:
        dispatch_state: 可选的派发阶段探针（见 :func:`mark_dispatch_phase`）。

    Returns:
        (True, event_dict)   — 任务成功启动（含 run_id）
        (False, error_str)   — 启动失败或超时

    备注：如果调用方需要全程转发 Agno SSE 流（而不是只等待启动），请改用
    `iter_agno_sse_events(agno_msg)`，该函数返回异步生成器逐个 yield 事件字典。
    """
    import httpx

    runs_url, payload, timeout = _build_agno_sse_request(agno_msg)
    _client_headers = _build_agno_sse_headers()
    logger.info('[SessionCommons] SSE start: POST %s', runs_url)

    try:
        async with httpx.AsyncClient(timeout=timeout, headers=_client_headers) as client:
            mark_dispatch_phase(dispatch_state, 'attempted')
            async with client.stream(
                "POST", runs_url, data=payload,
                headers={"Accept": "text/event-stream"},
            ) as resp:
                mark_dispatch_phase(dispatch_state, 'sent')
                if resp.status_code != 200:
                    err_text = ""
                    async for chunk in resp.aiter_text():
                        err_text += chunk
                        if len(err_text) > 500:
                            break
                    error_msg = f"HTTP {resp.status_code}: {err_text[:500]}"
                    logger.error('[SessionCommons] SSE start failed: %s', error_msg)
                    return False, error_msg

                # 读取 SSE 流直到收到 WorkflowStarted
                buffer = ""
                import time as _time
                _start = _time.time()
                async for chunk in resp.aiter_text():
                    if _time.time() - _start > 30:
                        return False, 'Timeout waiting for WorkflowStarted'
                    buffer += chunk
                    while "\n\n" in buffer:
                        block, buffer = buffer.split("\n\n", 1)
                        if not block.strip():
                            continue
                        obj = parse_agno_message(block)
                        if not obj:
                            continue
                        event = obj.get('event') or obj.get('type') or ''
                        logger.info('[SessionCommons] SSE event: %s', event)
                        if event == 'WorkflowStarted':
                            return True, obj
                        if event in {'WorkflowError', 'RunError'}:
                            return False, obj.get('content') or obj.get('message') or 'WorkflowError'

                return False, 'SSE stream ended without WorkflowStarted'

    except httpx.TimeoutException as exc:
        logger.error('[SessionCommons] SSE timeout: %s', exc)
        return False, f'Timeout: {exc}'
    except Exception as exc:
        logger.error('[SessionCommons] SSE connect failed: %s', exc)
        return False, f'Failed to connect Agno: {exc}'


async def _start_agno_task_ws(agno_msg: dict,
                              *, dispatch_state: dict | None = None
                              ) -> tuple[bool, dict | str]:
    """
    通过 WebSocket 连接 Agno，发送启动指令，等待 WorkflowStarted 确认。
    （原 start_agno_task 逻辑，保留作为 fallback）

    Args:
        dispatch_state: 可选的派发阶段探针（见 :func:`mark_dispatch_phase`）。

    Returns:
        (True, event_dict)   — 任务成功启动
        (False, error_str)   — 启动失败或超时
    """
    import websockets

    session_id = agno_msg.get('session_id', '')
    agno_ws_url = build_agno_ws_url(session_id)
    logger.info('[SessionCommons] connecting Agno WS: %s', agno_ws_url)

    try:
        async with websockets.connect(
            agno_ws_url,
            open_timeout=10,
            ping_interval=20,
            ping_timeout=20,
        ) as ws:
            # 等待握手
            try:
                hello_raw = await asyncio.wait_for(ws.recv(), timeout=10)
                hello = parse_agno_message(hello_raw) or {}
                logger.info('[SessionCommons] Agno handshake: %s', hello.get('event'))
            except asyncio.TimeoutError:
                logger.warning('[SessionCommons] Agno handshake timeout, proceeding anyway')

            # 发送启动指令
            mark_dispatch_phase(dispatch_state, 'attempted')
            await ws.send(json.dumps(agno_msg, ensure_ascii=False))
            mark_dispatch_phase(dispatch_state, 'sent')
            logger.info('[SessionCommons] sent start-workflow to Agno')

            # 等待 WorkflowStarted（30 秒超时）
            while True:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=30)
                    obj = parse_agno_message(raw)
                    if not obj:
                        continue
                    event = obj.get('event') or obj.get('type') or ''
                    logger.info('[SessionCommons] Agno event: %s', event)
                    if event == 'WorkflowStarted':
                        return True, obj
                    if event in {'WorkflowError', 'RunError'}:
                        return False, obj.get('content') or obj.get('message') or 'WorkflowError'
                except asyncio.TimeoutError:
                    return False, 'Timeout waiting for WorkflowStarted'
                except websockets.exceptions.ConnectionClosed as exc:
                    return False, f'WS closed: {exc}'

    except Exception as exc:
        logger.error('[SessionCommons] Agno WS connect failed: %s', exc)
        return False, f'Failed to connect Agno: {exc}'


# ---------------------------------------------------------------------------
# 3.5. Agno user_id / session_state 拼装（"会话锚点 + 真实用户透传"模型）
#
# 设计要点：
#   - ``ChatSession.agno_user_id`` 是会话发往 Agno 的 user_id 唯一锚点，
#     在 ChatSession 创建时按 ``f"{group_name}_{owner_email}"`` 计算并持久化；
#   - 后续所有发 Agno 的入口 MUST 通过 session_id 反查该字段，
#     不再现场拼装、不随 scope 切换变化；
#   - 真实用户身份通过 ``session_state.real_user_id`` 透传给 Agno，
#     用于审计与下游消费方还原"本轮发起人"。``session_state`` 是 Agno workflows
#     router 在 form / WS message / request.state 中实际消费的字段名（不是
#     ``session_data``）。
#
# 参见 OpenSpec 变更 ``project-scope-shared-user-id``。
# ---------------------------------------------------------------------------


def build_agno_user_id_for_new_session(group_name: str, email: str) -> str:
    """计算新建 ChatSession 时要写入的 ``agno_user_id``。

    规则：``f"{group_name}_{email or 'anonymous'}"``。不区分 scope，
    始终按"创建人"计算——这是会话级别的锚点，决定了它在 Agno 端 session 隔离
    维度下的"户主"。

    调用方 MUST 在 ``ChatSession.objects.create(...)`` 时显式传入返回值，
    避免空字符串落库。
    """
    safe_group = group_name or ''
    safe_email = (email or '').strip() or 'anonymous'
    return f'{safe_group}_{safe_email}'


def get_agno_user_id_for_session(
    session_id: str,
    *,
    fallback_group: str = '',
    fallback_email: str = '',
) -> str:
    """通过 session_id 反查 ``ChatSession.agno_user_id``。

    返回顺序：
      1. ChatSession 存在且 ``agno_user_id`` 非空 → 直接返回；
      2. ChatSession 存在但 ``agno_user_id`` 为空（历史数据未 backfill）→
         按 ``f"{group.name}_{user.email or user.username}"`` 实时计算并
         ``save(update_fields=['agno_user_id'])`` 写回，实现自愈式 backfill；
      3. ChatSession 不存在（首次创建前的预拼装场景）→
         返回 ``build_agno_user_id_for_new_session(fallback_group, fallback_email)``。

    本函数为同步实现；异步上下文请用 ``database_sync_to_async`` 包装或直接复用
    现有 ``_get_chat_session`` 反查 + 自行调用。
    """
    from agent.models import ChatSession  # 延迟 import 防 app loading 顺序问题

    if not session_id:
        return build_agno_user_id_for_new_session(fallback_group, fallback_email)

    try:
        cs = ChatSession.objects.select_related('user', 'group').get(
            session_id=session_id)
    except ChatSession.DoesNotExist:
        return build_agno_user_id_for_new_session(fallback_group, fallback_email)
    except ChatSession.MultipleObjectsReturned:
        # 历史上 session_id 非唯一（manual 与 celery 同 group 下偶有同 uuid 重撞），
        # 取最新一条作为 source of truth。
        cs = ChatSession.objects.select_related('user', 'group').filter(
            session_id=session_id).order_by('-id').first()
        if cs is None:
            return build_agno_user_id_for_new_session(fallback_group, fallback_email)

    if cs.agno_user_id:
        return cs.agno_user_id

    # 自愈：与主路径（build_agno_user_id_for_new_session）保持完全同口径，
    # 按 (group.name, user.email or user.username) 计算并写回。
    group_name = cs.group.name if cs.group_id else (fallback_group or '')
    if cs.user_id:
        email = (cs.user.email or cs.user.username or '').strip() or 'anonymous'
    else:
        email = (fallback_email or 'anonymous').strip() or 'anonymous'
    new_value = build_agno_user_id_for_new_session(group_name, email)

    cs.agno_user_id = new_value
    try:
        cs.save(update_fields=['agno_user_id'])
        logger.info(
            '[SessionCommons] self-heal agno_user_id: session_id=%s -> %s',
            session_id, new_value,
        )
    except Exception as exc:
        # 自愈写回失败不能影响主流程；下次访问还会再尝试一次
        logger.warning(
            '[SessionCommons] self-heal agno_user_id write back failed: '
            'session_id=%s, error=%s', session_id, exc,
        )
    return new_value


def build_agno_session_state(
    group_name: str,
    email: str,
    user_name: str = '',
    extra: dict | None = None,
    session_id: str = '',
    session_data_overrides: dict | None = None,
) -> dict:
    """构造 Agno ``session_state`` 增量字典。

    至少包含 ``real_user_id = f"{group_name}_{email or 'anonymous'}"``，
    用于在多人协作场景下让 Agno 端读到本轮真实发起人。``real_user_id`` /
    ``user_name`` 恒由服务端**后写覆盖**（先铺 ``extra`` 再 ``update`` 身份键）——
    extra 不能伪造本轮身份（代码为准；曾有一版 docstring 写反，已修正）。
    ``extra`` 的**其它**键原样透传。

    ``user_name`` 由调用方自行查询后传入（兼容 sync/async 场景）。
    为空时 fallback 为 'anonymous'。

    ``session_id`` 非空时，内部查询 ChatSession 并调用 ``get_session_data``
    将完整的 session data 透传到 ``session_state.session_data``，方便主 agent
    直接获取 session data 而无需再走 HTTP 接口。

    注意字段名为 ``session_state`` 而非 ``session_data``——这是 Agno
    workflows router 在 ``request.state`` / form / WS message 中实际消费的
    参数名（见 ``agno/os/routers/workflows/router.py``）。
    """
    safe_group = group_name or ''
    safe_email = (email or '').strip() or 'anonymous'
    safe_user_name = user_name.strip() if user_name else 'anonymous'
    sd = extra.copy() if extra else {}
    sd.update({
        'real_user_id': f'{safe_group}_{safe_email}',
        'user_name': safe_user_name,
    })

    # 查询已启用的连接器配置
    qs_filter = Q(scope='project', group__name=safe_group, is_active=True)
    if safe_email != 'anonymous':
        qs_filter |= Q(scope='private', user__email=safe_email, is_active=True)
    connector_map = {}
    for c in ConnectorEnabled.objects.filter(qs_filter).select_related('category'):
        name = c.category.name
        if name not in connector_map:
            connector_map[name] = {'name': name, 'description': c.category.description}
        connector_map[name][f'{c.scope}_metadata'] = {**c.category.metadata, **c.metadata}
    connectors = list(connector_map.values())
    if connectors:
        sd['connectors'] = connectors

    # 查询 Group 配置的超时时间
    group_settings = GroupSettings.objects.filter(group__name=safe_group).first()
    if group_settings:
        sd['session_timeout'] = group_settings.agent_timeout
        
    # 原方案使用 websocket 不使用SSE时，不支持 session_state 透传，session data 使用
    # http 接口获取，但现在主 agent 已经支持 session_state 透传，所以加上
    # session_data 透传，方便主 agent 获取 session data
    sd['session_data'] = {}
    if session_id:
        try:
            session = ChatSession.objects.filter(
                session_id=session_id).first()
            if session:
                from agent.utils.session_view_helper import get_session_data
                sd['session_data'] = get_session_data(session_id, '', session)
        except Exception as exc:
            logger.warning(
                '[SessionCommons] build_agno_session_state: failed to get session_data for session_id=%s: %s',
                session_id, exc
            )
    if session_data_overrides:
        # 严格执行配置通道（§4.3）：员工/资源/模型必须与
        # 实际出站对象同源，不允许 get_session_data 再次聚合或历史回落改值。
        sd['session_data'].update(dict(session_data_overrides))
    # if extra:
    #     sd.update(extra)
    # print(f"[SessionCommons] build_agno_session_state: {sd}")
    return sd


def timeout_stale_session(session) -> None:
    """将超时的 ChatSession 收尾：cancel Agno run；review 状态额外更新卡片 + 发超时卡片。

    调用方负责把 status 置为 timeout。本函数只做副作用（cancel run / 发卡），
    任何异常仅 log，不抛，避免影响批量处理。
    """
    if session.status != 'review':
        return
    
    from agent.models import DigitalWorker, SessionFunction
    from agent.utils.agno import cancel_run, _append_session_id

    sid = session.session_id or ''
    sf = (SessionFunction.objects
          .filter(session_id=sid)
          .exclude(run_id__isnull=True)
          .exclude(run_id='')
          .order_by('-created_at')
          .first())
    run_id = (sf.run_id or '').strip() if sf else ''

    if run_id:
        try:
            if session.agent and session.agent != _settings.AGNO_WORKFLOW_ID:
                dw = DigitalWorker.objects.filter(name=session.agent, is_active=True).first()
            else:
                dw = None
            if dw and dw.agent_url:
                cancel_url = f"{dw.agent_url.rstrip('/')}/runs/{run_id}/cancel"
            else:
                rid = _settings.AGNO_TEAM_ID if _settings.AGNO_MODE == 'teams' else _settings.AGNO_WORKFLOW_ID
                cancel_url = f"{_settings.AGNO_BASE_URL}/{_settings.AGNO_MODE}/{rid}/runs/{run_id}/cancel"
            asyncio.run(cancel_run(_append_session_id(cancel_url, sid), log_tag='TimeoutStale-Cancel'))
        except Exception as exc:
            logger.warning('[timeout_stale_session] cancel run failed session=%s: %s', sid, exc)

        # 暂时不需要处理 review 状态的卡片，因为主 agent 会上报 reason='hitl timeout',
        # 在 activity 中已自动处理。超时卡片同步属于 IM 域的 E5 生命周期，
        # 核心不再直接调用卡片实现。


# ---------------------------------------------------------------------------
# 4. save_session_function
# ---------------------------------------------------------------------------

def save_session_function(
    session_id: str,
    run_id: str,
    *,
    skills_ids: list = None,
    skills_file_urls: list = None,
    bm_docsets: list = None,
    files: list = None,
    digital_workers: list = None,
    expert_team_snapshot: dict = None,
    post_hook: dict = None,
    created_by=None,
) -> int | None:
    """
    创建 SessionFunction 数据库记录（同步）。

    每一轮对话都创建一条记录，无论集合参数是否为空——这样可以通过 created_by
    在多人协作的项目会话中还原“每一轮的发起人”。

    Returns: 新建记录的 id（整数）。
    """
    from agent.models import SessionFunction

    skills_ids = skills_ids or []
    skills_file_urls = skills_file_urls or []
    bm_docsets = bm_docsets or []
    files = files or []
    digital_workers = digital_workers or []
    post_hook = post_hook or {}

    create_kwargs = dict(
        session_id=session_id,
        run_id=run_id or '',
        skills_ids=skills_ids,
        skills_file_urls=skills_file_urls,
        bm_docsets=bm_docsets,
        files=files,
        digital_workers=digital_workers,
        expert_team_snapshot=expert_team_snapshot or [],
        post_hook=post_hook,
    )
    if created_by is not None:
        create_kwargs['created_by'] = created_by

    sf = SessionFunction.objects.create(**create_kwargs)
    logger.info(
        '[SessionCommons] created SessionFunction id=%s, session_id=%s, run_id=%s',
        sf.id, session_id, run_id,
    )
    return sf.id


# ---------------------------------------------------------------------------
# 5. update_session_function_run_id
# ---------------------------------------------------------------------------

def update_session_function_run_id(function_id: int, run_id: str) -> None:
    """精确回填指定 SessionFunction 的 run_id 字段。"""
    from agent.models import SessionFunction

    updated = SessionFunction.objects.filter(id=function_id).update(run_id=run_id)
    logger.info(
        '[SessionCommons] updated %d SessionFunction run_id=%s, id=%s',
        updated, run_id, function_id,
    )

# ══════════════════════════════════════════════════════════════════════════════
# ChatSession WebSocket 推送公共函数
# ══════════════════════════════════════════════════════════════════════════════

def _send_to_single_user(user_id: str, message: dict) -> None:
    """通过 channel_layer 将消息推送到指定 group 的 WebSocket channel。
    推送失败仅记录 warning 日志，不抛出异常。
    """
    from asgiref.sync import async_to_sync
    from channels.layers import get_channel_layer

    try:
        consumer_group_name = f"multi_agent_single_user_{user_id}"
        channel_layer = get_channel_layer()
        async_to_sync(channel_layer.group_send)(
            consumer_group_name,
            {
                "type": "send_data",
                "message": message,
            }
        )
    except Exception as exc:
        logger.warning(f"[WS][Push] 推送事件失败: group={user_id}, error={exc}")

# ══════════════════════════════════════════════════════════════════════════════
# ChatSession WebSocket 推送公共函数
# ══════════════════════════════════════════════════════════════════════════════

def _send_to_group(consumer_group_name: str, message: dict) -> None:
    """通过 channel_layer 将消息推送到指定 group 的 WebSocket channel。

    推送失败仅记录 warning 日志，不抛出异常。
    """
    from asgiref.sync import async_to_sync
    from channels.layers import get_channel_layer

    try: 
        channel_layer = get_channel_layer()
        async_to_sync(channel_layer.group_send)(
            consumer_group_name,
            {
                "type": "send_data",
                "message": message,
            }
        )
    except Exception as exc:
        logger.warning(f"[WS][Push] 推送事件失败: group={consumer_group_name}, error={exc}")


def _all_task_group_name(group_name: str) -> str:
    """构造「所有任务」页专用的广播 channel group 名。

    独立于项目组级别的 ``qa_agent_tasks_{group}``（后者还承载其它消息，用户始终
    在其中，不可退出）。「所有任务」页专门订阅本组，「我的任务」页则退出本组、
    改订 per-person 组，从而不再收到不相关任务。

    与 ChatSessionConsumer / TaskDashboardConsumer 的 group_add 口径必须一致
    （都经过 ``sanitize_channel_group_name``）。
    """
    return sanitize_channel_group_name(f"{TASK_GROUP_PREFIX}_{group_name}_all")


def _person_task_group_name(group_name: str, username: str) -> str:
    """构造"我的任务"页专用的 per-person channel group 名。

    与 ChatSessionConsumer 里 group_add 的口径必须完全一致（都经过
    ``sanitize_channel_group_name``），否则 join / send 命中不到同一个 group。
    """
    return sanitize_channel_group_name(
        f"{TASK_GROUP_PREFIX}_{group_name}_person_{username}")


def _push_task_event(
    group_name: str,
    message: dict,
    related_person=None,
    owner_username: str = '',
    scope: str = 'project',
) -> None:
    """把任务看板事件同时推给「所有任务」页和「我的任务」页两类订阅者。

    - 广播组 ``qa_agent_tasks_{group}_all``：所有任务页订阅，收全量；
    - per-person 组 ``qa_agent_tasks_{group}_person_{username}``：我的任务页订阅，
      只收与自己相关的任务。

    注意：不再直接发到项目组级别的 ``qa_agent_tasks_{group}``——那个组承载其它
    消息、用户始终驻留，若往那里发任务事件，我的任务页无法退订。

    "相关"口径与 ``ChatSessionFilter.filter_related_me`` 保持一致：
    ``related_person`` 非空 → 取该列表（username 或 last_name）；为空 → 回退到
    创建人 ``owner_username``。
    """
    if scope == 'project':
        # 「所有任务」页专用广播组
        _send_to_group(_all_task_group_name(group_name), message)
    else:
        _send_to_single_user(owner_username, message)

    # per-person 组（我的任务页）
    names = related_person if related_person else (
        [owner_username] if owner_username else [])
    seen = set()
    for name in names:
        if not name or name in seen:
            continue
        seen.add(name)
        _send_to_group(_person_task_group_name(group_name, name), message)


def push_new_task_started(
    session_id: str,
    group_name: str,
    title: str,
    status: str,
    trigger: str,
    trigger_source: str,
    scope: str,
    user_display_name: str,
    created_at,
    last_activity=None,
    related_person=None,
    owner_username: str = '',
) -> None:
    """推送 NewTaskStarted 事件到指定 group 的 WebSocket channel。"""
    message = {
        'event': 'NewTaskStarted',
        'session_id': session_id,
        'title': title,
        'status': status,
        'trigger': trigger,
        'trigger_source': trigger_source,
        'scope': scope,
        'user_display_name': user_display_name,
        'created_at': created_at.isoformat() if hasattr(created_at, 'isoformat') else created_at,
        'last_activity': last_activity,
    }
    _push_task_event(group_name, message, related_person, owner_username)


def push_session_updated(
    session_id: str,
    group_name: str,
    status: str = None,
    end_at=None,
    last_activity=None,
    related_person=None,
    owner_username: str = '',
    scope: str = 'project'
) -> None:
    """推送 SessionUpdated 事件到指定 group 的 WebSocket channel。

    status / end_at / last_activity 按需包含。
    """
    message = {
        'event': 'SessionUpdated',
        'session_id': session_id,
    }
    if status is not None:
        message['status'] = status
        message['end_at'] = end_at.isoformat() if hasattr(end_at, 'isoformat') else end_at
    if last_activity is not None:
        message['last_activity'] = last_activity
    _push_task_event(group_name, message, related_person, owner_username, scope)


def push_task_removed(
    session_id: str,
    group_name: str,
    related_person=None,
    owner_username: str = '',
) -> None:
    """推送 TaskRemoved 事件到指定 group 的 WebSocket channel。"""
    message = {
        'event': 'TaskRemoved',
        'session_id': session_id,
    }
    _push_task_event(group_name, message, related_person, owner_username)


def push_task_info(
    consumer_group_name: str,
    session_id: str,
    run_id: str,
    stream: str,
    group_name: str,
    status: int,
    video_url: str = None,
    replay: bool = False,
    label: str = '',
    metadata: dict = None,
) -> None:
    """推送 TaskInfo 事件到指定 group 的 WebSocket channel。

    根据 TaskInfo.status 自动决定 mode：
    - status in (0, 1)  → mode=start  (Running / Analyzing)
    - status in (2, 3)  → mode=stop   (Completed / Failed)，info 中携带 video_url

    参数：
        session_id:  ChatSession.session_id
        run_id:      TaskInfo.run_id
        group_name:  ChatSession.group.name；为空则不推送
        status:      TaskInfo.status，其它值不推送
        video_url:   仅 status in (2, 3) 时使用，传入未签名的原始 URL，
                     函数内部会调用 resolve_access_url 生成带签名的访问地址
        replay:      标识此次推送是否为补发（runs 接口在用户重连/刷新时使用）
    """
    if not group_name or not run_id:
        return

    info = {
        "run_id": run_id,
        "session_id": session_id,
        "stream": stream,
        "status": status,
        "label": label,
        "metadata": metadata or {},
    }

    if status in (0, 1):
        mode = "start"
    elif status in (2, 3):
        mode = "stop"
        # 延迟导入避免循环依赖
        from api.storage.common import resolve_access_url
        info["video_url"] = resolve_access_url(video_url) if video_url else None
    else:
        return

    message = {
        "event": "TaskInfo",
        "mode": mode,
        "info": info,
    }
    if replay:
        message["replay"] = True
    # consumer_group_name = f"multi_agent_{group_name}"
    _send_to_group(consumer_group_name, message)


def mark_context_messages_consumed(session_id: str, run_id: str) -> int:
    """将指定 session_id + run_id 下 pending 的 context messages 标记为已消费。

    返回更新条数。同时推送 WebSocket 事件。
    """

    now = timezone.now()
    qs = SessionContextMessage.objects.filter(
        session_id=session_id,
        run_id=run_id,
        status=SessionContextMessage.STATUS_PENDING,
        deleted=False,
    )
    ids = list(qs.values_list('id', flat=True))
    if not ids:
        return 0
    updated = qs.update(status=SessionContextMessage.STATUS_CONSUMED, consumed_at=now)
    logger.info(
        f'[ContextMessage] marked {updated} messages consumed '
        f'(session_id={session_id}, run_id={run_id})')
    # WebSocket push
    chat_session = ChatSession.objects.filter(session_id=session_id, deleted=False).first()
    if chat_session:
        consumer_group_name = f"multi_agent_{chat_session.group.name}"
        _send_to_group(consumer_group_name, {
            'event': 'ContextMessageConsumed',
            'session_id': session_id,
            'run_id': run_id,
            'consumed_by': 'workflow_completed',
            'consumed_ids': ids,
            'consumed_at': now.isoformat(),
        })
    return updated


def extract_agent_names(last_activity: dict, group_name: str = '') -> set:
    """从 last_activity 提取 agent name 集合，去除 {group_name}- 前缀，过滤无意义名称。"""
    ignore = {'主Agent'}
    names = set()
    for a in (last_activity.get('agents') or []) + (last_activity.get('running_agents') or []):
        if isinstance(a, dict) and a.get('name'):
            name = a['name']
            if '-' in name:
                name = name.split('-', 1)[1]
            if name not in ignore:
                names.add(name)
    return names


def get_session_im_group_info(session) -> dict | None:
    """返回 session 当前关联 IM 讨论群的精简快照，无关联群时返回 None。

    选取规则与 IM 接入层的群详情视图一致：
    ``status`` in (active, done) 中按 ``-created_at`` 取最新一条。仅返回
    群号、群名、状态三字段，供 ChatSessionSerializer
    与 ChatSessionViewSet.runs 在 session 面向接口的返回里直接带出群号，
    避免前端再发一次群详情请求。

    注意：列表场景由调用方先调用 E4 的 ``batch_session_groups`` 一次性取映射，
    本函数作为单对象/回退路径使用，否则会 N+1。

    查询实现由 E4（``SLOT_DISPLAY``）提供；未注册返回 None。
    """
    from agent import extensions
    from agent.extensions import SLOT_DISPLAY
    provider = extensions.get(SLOT_DISPLAY)
    if provider is None:
        return None
    sid = (getattr(session, 'session_id', '') or '').strip()
    if not sid:
        return None
    try:
        mapping = provider.batch_session_groups(session_ids=[sid])
    except Exception:
        return None
    return mapping.get(sid)


class AgnoForkConflictError(Exception):
    """源 session 存在未完成 HITL，Agno 返回 409"""


def _fetch_new_session_run_ids(new_session_id: str, agno_user_id: str) -> list[str]:
    """拉取新 session 的 run 列表，按 created_at 升序，返回 run_id 列表。"""
    from agent.utils.agno import _fetch_session_runs_list

    runs = _fetch_session_runs_list(new_session_id, user_id=agno_user_id)
    # _fetch_session_runs_list 默认倒序，这里改为升序（最早的 run 在前）
    def _sort_key(r):
        if isinstance(r, dict):
            return r.get('created_at') or r.get('createdAt') or ''
        return ''
    runs_asc = sorted(runs, key=_sort_key)
    return [r['run_id'] for r in runs_asc if isinstance(r, dict) and r.get('run_id')]


def fork_session(source_session_id: str, user) -> ChatSession:
    """
    Fork 一个已有 WorkflowSession：
    1. 调 Agno POST /workflows/{workflow_id}/sessions/{source_session_id}/fork
       - 409 → 抛 AgnoForkConflictError
    2. 用 Agno 返回的新 session_id 深拷贝本地 ChatSession
    3. 拉取新 session 的 run 列表，按 created_at 升序与源 SessionFunction 按序对应
    4. bulk_create SessionFunction，run_id 取新 runs 对应位置的值

    :raises django.http.Http404: 源 session 不存在
    :raises AgnoForkConflictError: Agno 返回 409（未完成 HITL）
    """
    from django.http import Http404
    from agent.utils.agno import _build_headers

    try:
        src = ChatSession.objects.get(session_id=source_session_id, deleted=False)
    except ChatSession.DoesNotExist:
        raise Http404(f"Session {source_session_id} not found")

    base_url = (getattr(_settings, 'AGNO_BASE_URL', '') or '').rstrip('/')
    workflow_id = getattr(_settings, 'AGNO_WORKFLOW_ID', '')
    agno_url = f"{base_url}/workflows/{workflow_id}/sessions/{source_session_id}/fork"
    resp = httpx.post(agno_url, headers=_build_headers(), timeout=30.0)
    if resp.status_code == 409:
        raise AgnoForkConflictError(resp.text)
    resp.raise_for_status()

    new_session_id = resp.json()['session_id']

    new_session = ChatSession(
        user=user,
        group=src.group,
        session_id=new_session_id,
        run_id=src.run_id,
        agno_user_id=src.agno_user_id,
        first_message=src.first_message,
        title=src.title,
        agent=src.agent,
        task_type=src.task_type,
        session_type=src.session_type,
        trigger=src.trigger,
        model=src.model,
        scope=src.scope,
        shared_usernames=list(src.shared_usernames),
        status='',
        last_activity={},
        agent_names=list(src.agent_names),
        status_ts=src.status_ts,
        trigger_source=src.trigger_source,
        related_person=list(src.related_person),
        notifier=list(src.notifier),
        end_at=src.end_at,
        last_notified_review_ts=src.last_notified_review_ts,
        redmine_issue_id=src.redmine_issue_id,
        forked_from_session_id=source_session_id,
    )
    new_session.save()

    src_funcs = list(SessionFunction.objects.filter(session_id=source_session_id).order_by('id'))
    if src_funcs:
        new_run_ids = _fetch_new_session_run_ids(new_session_id, src.agno_user_id)
        SessionFunction.objects.bulk_create([
            SessionFunction(
                session_id=new_session_id,
                run_id=new_run_ids[i] if i < len(new_run_ids) else None,
                skills_ids=list(f.skills_ids or []),
                skills_file_urls=list(f.skills_file_urls or []),
                bm_docsets=list(f.bm_docsets or []),
                files=list(f.files or []),
                digital_workers=list(f.digital_workers or []),
                created_by=user,
            )
            for i, f in enumerate(src_funcs)
        ])

    return new_session
