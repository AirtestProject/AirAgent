import uuid
import logging
from dataclasses import dataclass, field, asdict, fields
from typing import Optional

from asgiref.sync import sync_to_async
from django.contrib.auth.models import User
from django.core.cache import cache
from django.db import close_old_connections, transaction

from agent.models import ChatSession, DocsetEnabled, SkillEnabled, DigitalWorker
from agent.utils import session_commons
from agent.utils.expert_team import (
    ExpertTeamError, normalize_team_ids, resolve_expert_teams,
)
from agent.utils.task_notify_config import finalize_api_notify_config
from aiplatform import settings
from api.models import Group
from api.platforms.skills import _process_skills

logger = logging.getLogger(__name__)

STATE_KEY_MEMORY = '_memory'


class _AttemptRegistrationFailed(Exception):
    """本地短事务内 attempt 登记被拒绝：必须整体回滚且零外发。"""


class _StrictPrepareFailed(Exception):
    """严格准备阶段的确定性失败（如会话组不匹配）：回滚本地事务，零外发。"""


@dataclass
class L3Config:
    redmine_id: str = ''
    redmine_url: str = ''
    redmine_title: str = ''
    group_name: str = ''
    stage: str = ''
    pipeline_name: str = ''
    agent_name: list = field(default_factory=list)
    trigger_type: str = ''
    trigger_event: str = ''
    trigger_source_ref: str = ''
    session_id: str = ''


_INT4_MIN, _INT4_MAX = -2 ** 31, 2 ** 31 - 1


def normalize_redmine_issue_id(value):
    """ChatSession.redmine_issue_id 是 int4 列，落库前兜底：非数字/超范围 → None。

    红单号已出现 10~11 位（如 71549296261），直接写会 integer out of range 让触发 500。
    宁可会话上不存，也不能炸；原始单号仍随 l3_config 上报到 L3 表（CharField）。
    """
    try:
        n = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    return n if _INT4_MIN <= n <= _INT4_MAX else None


@dataclass
class TriggerParams:
    group_name: str
    message: str
    user: User
    skills_id: list = field(default_factory=list)
    bm_docsets: list = field(default_factory=list)
    files: list = field(default_factory=list)
    digital_workers: list = field(default_factory=list)
    # 专家团 team_id 列表（可选，可多个）：三个入口统一由 ``_prepare`` 解析/校验。
    # 严格（冻结执行配置）通道忽略本字段，保持既有严格语义。
    expert_team_ids: list = field(default_factory=list)
    task_type: str = ''
    title: str = ''
    session_id: str = ''
    workflow_id: str = ''
    model: str = ''
    source: str = 'api'
    trigger: str = 'api'
    scope: str = ChatSession.SCOPE_PROJECT
    related_person: list = field(default_factory=list)
    notifier: list = field(default_factory=list)
    # API 内联生效提醒配置（已由 normalize_notify_payload 归一化），
    # 结构 {mode,events,targets,timeout_minutes}；写入 ChatSession.notify_config。
    notify_config: dict = field(default_factory=dict)
    session_state_extra: dict = field(default_factory=dict)
    # **服务端持有**的记忆提供信封：由可信启动路径
    # （IM 入站）在**进程内**设置，**绝不**从请求体 / extra 解析——普通 HTTP 客户端
    # 因此无法伪造可信记忆身份。非空时以保留键 `_memory` 注入 session_state。
    memory_envelope: dict = field(default_factory=dict)
    redmine_issue_id: Optional[int] = None
    redmine_url: str = ''
    file_urls: list = field(default_factory=list)
    request: object = None  # optional HttpRequest, needed for skill processing
    l3_config: dict = field(default_factory=dict)
    post_hook: dict = field(default_factory=dict)
    # 冻结执行配置（§4.3）：**只由可信内部调用**在进程内
    # 设置（``_trusted_execution_config``），绝不从请求体/extra 解析。非空时走严格
    # 通道：组/员工/资源/模型全部使用冻结值，不做公共默认回落。
    execution_config: object = None
    # 实际输入 attempt 的登记/发送权 spec（§4.3 / §6.1 / §6.2）：同样只由可信内部
    # 调用在进程内设置（``_trusted_execution_attempt_spec``）。默认必须为 **None**
    # （不是 `{}`）：两个发送入口按「presence」判定——只要 spec 非 None，就表示
    # 调用方要求走 attempt 生命周期通道。非 None 时严格准备事务先登记 attempt，
    # 再由发起点一次性 CAS 领取发送权（6.2）；claim 失败零外发。None 时既有行为不变。
    execution_attempt_spec: object = None

    def __post_init__(self):
        # 有一些项目上报的不是redmine单号，超范围，先置空。
        raw = self.redmine_issue_id
        self.redmine_issue_id = normalize_redmine_issue_id(raw)
        if raw not in (None, '') and self.redmine_issue_id is None:
            logger.warning(
                '[AgnoService] redmine_issue_id=%s 非数字或超出 int4 范围，'
                '不写入 ChatSession', raw)


def merge_session_state_extra(params) -> dict:
    """`TriggerParams` → 发往 Agno 的 `session_state` 增量字典。

    顺序是**载重的**，别调换：

    1. `trigger` / `trigger_source` 先写、调用方 extra **后展开**——即 extra 里的同名
       键**可以覆盖**这两个触发标记。这是既有行为（自动化任务 / webhook 依赖它，
       `agent/test_memory_provisioning_state.py::test_trigger_keys_keep_their_existing_merge_order`
       固化现状）；本批不收紧也不宣称服务端拥有它们。身份键 `real_user_id` /
       `user_name` 的保护在 `build_agno_session_state`（服务端后写覆盖）。
    2. **保留键 `_memory` 最后写**，且只认 `params.memory_envelope`（服务端在进程内
       持有的可信信封）。这样即便调用方 extra 里混进同名键，也被服务端值盖掉——
       `GenericAgnoTriggerView` 另有一道「从 POST 剥离保留键」的前置门，两道都在才
       叫「不认任何外部自报」。
    """
    extra = {
        "trigger": params.trigger,
        "trigger_source": params.source,
        **params.session_state_extra,
    }
    if params.memory_envelope:
        extra[STATE_KEY_MEMORY] = dict(params.memory_envelope)
    else:
        # 服务端没有信封 ⇒ 该键必须**不在**最终 state 里（不是空 dict、不是 None）。
        extra.pop(STATE_KEY_MEMORY, None)
    return extra


@dataclass
class TriggerResult:
    success: bool
    session_id: str = ''
    run_id: str = ''
    error: str = ''
    # 参数类失败标记（目前仅专家团解析/校验失败置 'invalid_params'），
    # 供 view 层映射 400；其余内部错误仍是 500。
    error_code: str = ''
    uploaded_files_count: int = 0
    skills_processed_count: int = 0
    digital_workers_count: int = 0
    agno_msg: dict = field(default_factory=dict)
    session_function_id: Optional[int] = None
    # 6.1：严格 attempt 通道已登记但尚未 claim 的本地占用；默认路径恒为 None。
    execution_attempt: object = None
    # 6.2：已一次性 CAS 领取的发送权上下文（``PreparedForSend``）。stream 路径由
    # view/消费方交给 ``stream_with_send_claim`` 使用；默认路径恒为 None。
    execution_send: object = None


@dataclass
class _PrepResult:
    """Internal: holds state after preparation, before agno task start."""
    session_id: str
    agno_msg: dict
    session_function_id: Optional[int]
    all_files: list
    skill_file_urls: list
    digital_workers_list: list
    # 6.1：严格通道登记成功的本地 attempt（prepared/unclaimed）；默认 None。
    execution_attempt: object = None


async def trigger_agno_task(params: TriggerParams) -> TriggerResult:
    """Trigger an Agno task. Decoupled from HTTP layer."""
    prep = await _prepare(params)
    if isinstance(prep, TriggerResult):
        return prep

    # 6.2：真正网络调用前必须持本次成功 CAS 的一次性发送权。claim 失败 ⇒ 零外发、
    # 不重试；既有冲突用 holds_slot 继续阻塞由 attempt 收敛/撤销命令处理。
    send_ctx = await _claim_for_send(prep.execution_attempt)
    if send_ctx is not None and not send_ctx.ok:
        logger.error(
            '[AgnoService] 发送权 claim 失败，零外发 session=%s reason=%s',
            prep.session_id, send_ctx.reason)
        return TriggerResult(
            success=False,
            session_id=prep.session_id,
            error=f'execution send claim rejected: {send_ctx.reason}')

    dispatch_state: dict = {}
    try:
        success, result = await session_commons.start_agno_task(
            prep.agno_msg, dispatch_state=dispatch_state)
    except Exception as exc:  # noqa: BLE001 - 是否已外发不可证明 ⇒ 保守保槽
        logger.error(
            '[AgnoService] 启动 Agno 抛异常 session=%s err=%s',
            prep.session_id, exc, exc_info=True)
        await _finalize_dispatch_failure(
            send_ctx, dispatch_state, phase='dispatch_exception')
        raise

    if success:
        run_id = (result.get("run_id", "") if isinstance(result, dict) else "")
        if prep.session_function_id and run_id:
            try:
                await sync_to_async(
                    session_commons.update_session_function_run_id)(
                    prep.session_function_id, run_id)
            except Exception as e:
                logger.warning(f"[AgnoService] update run_id failed: {e}")

        # 只有本次 claim 对应的可信顶层 WorkflowStarted 才可绑定；绑定拒绝/异常都
        # 保守保留占用且绝不重发启动请求。
        if send_ctx is not None:
            top_run_id = _trusted_top_level_run_id(result, prep.agno_msg)
            if top_run_id:
                bind = await sync_to_async(
                    _bind_top_level_run)(send_ctx, top_run_id)
                if not bind.ok:
                    logger.error(
                        '[AgnoService] 顶层 run 绑定拒绝，保留占用不重发 '
                        'session=%s run=%s reason=%s',
                        prep.session_id, top_run_id, bind.reason)
            else:
                logger.error(
                    '[AgnoService] 启动成功但无可信顶层 run 证据，标记 unknown '
                    '并保留占用 session=%s', prep.session_id)
                await sync_to_async(_mark_unknown)(
                    send_ctx, evidence_ref='no_top_level_run')

        await _maybe_report_l3(params, prep.session_id, prep.digital_workers_list)

        return TriggerResult(
            success=True,
            session_id=prep.session_id,
            run_id=run_id,
            uploaded_files_count=len(prep.all_files),
            skills_processed_count=len(prep.skill_file_urls),
            digital_workers_count=len(prep.digital_workers_list),
            agno_msg=prep.agno_msg,
            session_function_id=prep.session_function_id,
        )

    # 启动失败：普通 False/超时/非 200 均不足以证明「未受理」⇒ 默认 unknown 保槽，
    # 不沿旧逻辑按失败释放占用，也不把会话无条件标 failed（run 可能已在跑）。
    if send_ctx is not None:
        await _finalize_dispatch_failure(
            send_ctx, dispatch_state, phase='dispatch_not_confirmed')
        return TriggerResult(
            success=False,
            session_id=prep.session_id,
            error=f"Failed to start Agno task: {result}")

    try:
        await sync_to_async(session_commons.mark_session_failed)(prep.session_id)
    except Exception as e:
        logger.warning(f"[AgnoService] mark session failed error: {e}")
    return TriggerResult(
        success=False,
        session_id=prep.session_id,
        error=f"Failed to start Agno task: {result}",
    )


async def prepare_agno_task(params: TriggerParams) -> TriggerResult:
    """Prepare everything but don't start agno task.

    Used by view layer for stream mode where view manages SSE connection.
    Returns TriggerResult with agno_msg and session_function_id populated.
    """
    prep = await _prepare(params)
    if isinstance(prep, TriggerResult):
        return prep

    # 6.2：stream 路径在真正打开 SSE 前就必须持发送权。这里先做一次性 CAS claim，
    # 把发送权上下文交给消费方（``execution_send``），由 ``stream_with_send_claim``
    # 在打开网络流前校验、按顶层证据绑定 run 或保留 unknown。claim 失败 ⇒ 不开流。
    send_ctx = await _claim_for_send(prep.execution_attempt)
    if send_ctx is not None and not send_ctx.ok:
        logger.error(
            '[AgnoService] prepare/stream 发送权 claim 失败，零外发 session=%s '
            'reason=%s', prep.session_id, send_ctx.reason)
        return TriggerResult(
            success=False,
            session_id=prep.session_id,
            error=f'execution send claim rejected: {send_ctx.reason}')

    return TriggerResult(
        success=True,
        session_id=prep.session_id,
        agno_msg=prep.agno_msg,
        session_function_id=prep.session_function_id,
        uploaded_files_count=len(prep.all_files),
        skills_processed_count=len(prep.skill_file_urls),
        digital_workers_count=len(prep.digital_workers_list),
        execution_send=send_ctx,
    )


async def report_l3_after_prepare(params: TriggerParams, session_id: str):
    """Stream 模式下 prepare 成功后调用，上报 L3（与 trigger_agno_task 内部逻辑一致）。"""
    await _maybe_report_l3(params, session_id, params.digital_workers)


# ---------------------------------------------------------------------------
# 实际出站：一次性发送权 claim / 顶层 run 绑定 / unknown 保留（6.2）
# ---------------------------------------------------------------------------

# 可信顶层 run 证据只认 workflow 级启动事件；``nested_depth`` 非 0 即嵌套子
# workflow（真实事件实测带 ``nested_depth: 0``），不得拿子 run 猜顶层绑定。
_TOP_LEVEL_START_EVENTS = {'WorkflowStarted'}


def _trusted_top_level_run_id(event, agno_msg: dict) -> str:
    """从启动事件取**可信顶层** run_id；任何身份不符/子 run 迹象一律返回空串。

    调用方拿到空串 MUST NOT 绑定、MUST NOT 用会话最新 run 或任意子 run 兜底。
    """
    if not isinstance(event, dict):
        return ''
    kind = str(event.get('event') or event.get('type') or '')
    if kind not in _TOP_LEVEL_START_EVENTS:
        return ''
    run_id = str(event.get('run_id') or '').strip()
    if not run_id:
        return ''
    depth = event.get('nested_depth')
    if isinstance(depth, bool) or (depth is not None and depth != 0):
        return ''
    expected_sid = str((agno_msg or {}).get('session_id') or '').strip()
    event_sid = str(event.get('session_id') or '').strip()
    if expected_sid and event_sid and event_sid != expected_sid:
        return ''
    return run_id


def _e6():
    """取 E6（可信执行配置/attempt）实现；未注册返回 None（核心形态）。"""
    from agent import extensions
    return extensions.get(extensions.SLOT_EXECUTION_CONFIG)


def _claim_prepared_attempt_sync(attempt):
    """E6：独立短事务内 CAS 领取一次性发送权。未注册时失败关闭。"""
    provider = _e6()
    if provider is None:
        raise RuntimeError('execution extension unavailable')
    return provider.claim(attempt)


async def _claim_for_send(attempt):
    """``None``（默认公共路径）恒返回 ``None``；否则 CAS 领取发送权。"""
    if attempt is None:
        return None
    return await sync_to_async(_claim_prepared_attempt_sync)(attempt)


def _verify_send_claim_sync(prepared) -> tuple:
    """E6：发送点复核，仍是本次 claim 才允许打开网络。"""
    provider = _e6()
    if provider is None:
        return False, 'extension_unavailable'
    return provider.verify_claim(prepared)


def _bind_top_level_run(prepared, run_id: str):
    provider = _e6()
    return None if provider is None else provider.bind_top_level_run(prepared, run_id)


def _mark_unknown(prepared, *, evidence_ref: str = ''):
    provider = _e6()
    return None if provider is None else provider.mark_unknown(
        prepared, evidence_ref=evidence_ref)


def _mark_not_sent(prepared, *, evidence_ref: str = ''):
    provider = _e6()
    return None if provider is None else provider.mark_not_sent(
        prepared, evidence_ref=evidence_ref)


async def _finalize_dispatch_failure(send_ctx, dispatch_state, *, phase: str):
    """派发失败收敛：仅「可证明未进入网络边界」才释放，否则保留 unknown。"""
    if send_ctx is None:
        return
    attempted = bool((dispatch_state or {}).get('attempted'))
    if attempted:
        await sync_to_async(_mark_unknown)(send_ctx, evidence_ref=phase)
    else:
        await sync_to_async(_mark_not_sent)(send_ctx, evidence_ref=phase)


async def _finalize_stream_unbound(send_ctx, dispatch_state, *, phase: str):
    """流结束仍未绑定顶层 run：保留 unknown 或（可证明未发时）收敛 failed。"""
    if send_ctx is None:
        return
    try:
        await _finalize_dispatch_failure(send_ctx, dispatch_state, phase=phase)
    except Exception as exc:  # noqa: BLE001 - 收敛失败不再抛出，占用保持
        logger.error(
            '[AgnoService] 流结束 attempt 收敛失败，保留占用 session=%s err=%s',
            getattr(getattr(send_ctx, 'attempt', None),
                    'agent_session_id', ''), exc)


async def stream_with_send_claim(agno_msg: dict, execution_send=None):
    """``iter_agno_sse_events`` 的发送权包装：所有 prepare-stream 真正消费点共用。

    - ``execution_send is None``：默认公共路径，行为与原生成器完全一致；
    - 非 None：打开网络前复核本次 claim 仍被持有，首个可信顶层 ``WorkflowStarted``
      绑定 run；流结束/异常/客户端断开且仍未绑定时，按派发阶段探针保留 unknown
      （可能已发出）或收敛 failed（可证明未进入网络），**绝不重发**启动请求。

    调用方须保证同一 ``execution_send`` 仅交给一个消费者。发送前复核会拒绝
    绑定/收敛后的旧上下文，但不能阻止绑定/收敛前的并发重复消费。
    """
    if execution_send is None:
        async for obj in session_commons.iter_agno_sse_events(agno_msg):
            yield obj
        return

    ok, reason = await sync_to_async(_verify_send_claim_sync)(execution_send)
    if not ok:
        logger.error(
            '[AgnoService] 流发送前复核失败，零外发 session=%s reason=%s',
            agno_msg.get('session_id', ''), reason)
        yield {'event': 'RunError',
               'content': f'execution send claim rejected: {reason}'}
        return

    dispatch_state: dict = {}
    bound = False
    agen = session_commons.iter_agno_sse_events(
        agno_msg, dispatch_state=dispatch_state)
    try:
        async for obj in agen:
            if not bound:
                top_run_id = _trusted_top_level_run_id(obj, agno_msg)
                if top_run_id:
                    try:
                        result = await sync_to_async(_bind_top_level_run)(
                            execution_send, top_run_id)
                        bound = bool(result.ok)
                    except Exception as exc:  # noqa: BLE001 - 保守留占用
                        logger.error(
                            '[AgnoService] 顶层 run 绑定异常，保留占用不重发 '
                            'session=%s run=%s err=%s',
                            agno_msg.get('session_id', ''), top_run_id, exc)
                        bound = False
                    if not bound:
                        logger.error(
                            '[AgnoService] 顶层 run 绑定拒绝，保留占用不重发 '
                            'session=%s run=%s', agno_msg.get('session_id', ''),
                            top_run_id)
            yield obj
    except GeneratorExit:
        # 客户端断开：启动 POST 可能已发出 ⇒ 未绑定时保留 unknown，不重发。
        if not bound:
            await _finalize_stream_unbound(
                execution_send, dispatch_state, phase='stream_client_closed')
        raise
    except Exception as exc:
        logger.error('[AgnoService] 流消费异常 session=%s err=%s',
                     agno_msg.get('session_id', ''), exc)
        if not bound:
            await _finalize_stream_unbound(
                execution_send, dispatch_state, phase='stream_error')
        raise
    finally:
        aclose = getattr(agen, 'aclose', None)
        if aclose is not None:
            try:
                await aclose()
            except Exception:  # noqa: BLE001 - 关闭底层流失败不影响收敛
                pass

    if not bound:
        await _finalize_stream_unbound(
            execution_send, dispatch_state, phase='stream_ended')


# ---------------------------------------------------------------------------
# L3 invocation auto-report (shared by trigger / prepare paths)
# ---------------------------------------------------------------------------

async def _maybe_report_l3(params: TriggerParams, session_id: str,
                           digital_worker_names: list):
    """触发成功后，若 l3_config.stage 存在则上报一条 L3InvocationRecord。"""
    l3 = params.l3_config
    if not l3 or not l3.get('stage'):
        return
    try:
        await sync_to_async(_do_report_l3)(l3, params, session_id, digital_worker_names)
    except Exception as exc:
        logger.warning('[AgnoService] L3 report failed session=%s: %s', session_id, exc)


def _do_report_l3(l3: dict, params, session_id, digital_worker_names):
    from evaluate.services.l3_judgment import report_l3_invocation
    from agent.utils.redmine_capture import extract_redmine_urls

    redmine_id = l3.get('redmine_id', '')
    if not redmine_id:
        redmine_id = str(params.redmine_issue_id or '')
    if not redmine_id:
        url = l3.get('redmine_url', '') or params.redmine_url
        parsed = extract_redmine_urls(url)
        if parsed:
            redmine_id = parsed[0]['issue_id']
        else:
            last = (url or '').rstrip('/').rsplit('/', 1)[-1]
            redmine_id = last if last.isdigit() else ''

    agent_name = list(l3.get('agent_name') or [])
    if not agent_name and digital_worker_names:
        for item in digital_worker_names:
            if isinstance(item, dict):
                agent_name.append(item.get('name', ''))
            else:
                agent_name.append(str(item))

    trigger_type = l3.get('trigger_type', '') or (
        'manual' if params.trigger == 'manual' else 'auto')

    # 显式处理的键之外，其余 l3 键作为 extra 透传给 report（支持任意 L3InvocationRecord 字段）
    handled = {'redmine_id', 'redmine_url', 'redmine_title', 'group_name', 'stage',
               'pipeline_name', 'session_id', 'trigger_type', 'trigger_event',
               'trigger_source_ref', 'agent_name'}
    extra = {k: v for k, v in l3.items() if k not in handled}

    report_l3_invocation(
        redmine_id=redmine_id,
        group_name=l3.get('group_name', '') or params.group_name,
        stage=l3.get('stage', ''),
        redmine_url=l3.get('redmine_url', '') or params.redmine_url,
        redmine_title=l3.get('redmine_title', ''),
        pipeline_name=l3.get('pipeline_name', ''),
        session_id=session_id,
        trigger_type=trigger_type,
        trigger_event=l3.get('trigger_event', '') or params.task_type,
        trigger_source_ref=l3.get('trigger_source_ref', '') or l3.get('redmine_id', ''),
        agent_name=agent_name,
        reported_by=params.user if params.user.is_authenticated else None,
        **extra,
    )


def _l3_config_from_dict(l3: dict) -> L3Config:
    """从原始 dict 中提取 L3Config 已知字段，忽略多余键，用于 session_state。"""
    field_names = {f.name for f in fields(L3Config)}
    return L3Config(**{k: v for k, v in l3.items() if k in field_names})


# ---------------------------------------------------------------------------
# Shared preparation logic
# ---------------------------------------------------------------------------

async def _prepare(params: TriggerParams):
    """Shared prep: validation, session, skills, agno_msg.

    Returns _PrepResult on success or TriggerResult on error.
    """
    # Celery 经 asyncio.run 进入异步，sync_to_async 在 executor 线程执行 ORM；
    # 该线程的 thread-local DB 连接可能已被 PG 关闭，需显式清理让 Django 重建。
    await sync_to_async(close_old_connections)()

    group_name = params.group_name.strip().lower()
    message = params.message.strip()

    if not group_name or not message:
        return TriggerResult(success=False, error="group_name and message are required")
    if (params.execution_attempt_spec is not None
            and params.execution_config is None):
        return TriggerResult(
            success=False,
            error='execution attempt rejected: missing_execution_config')

    try:
        group = await sync_to_async(Group.objects.get)(name=group_name)
    except Group.DoesNotExist:
        return TriggerResult(success=False, error=f"Group '{group_name}' not found")

    # 严格配置通道（§4.3）：冻结值必须通过启动前重验，
    # 失败整条拒绝；默认公共 trigger（``execution_config is None``）行为零变化。
    strict_config = params.execution_config
    _prepared_config = None
    if strict_config is not None:
        # 校验与冻结资源抽取属 IM 域（E6）；未注册即有配置 ⇒ 失败关闭，不回落公共链。
        _e6_provider = _e6()
        if _e6_provider is None:
            return TriggerResult(
                success=False,
                error='execution config rejected: unsupported')
        _prepared_config = await sync_to_async(_e6_provider.prepare)(
            config=strict_config, requester_user=params.user,
            group_name=group_name)
        if not _prepared_config.ok:
            logger.warning('[AgnoService] strict config rejected: %s',
                           _prepared_config.reason)
            return TriggerResult(
                success=False,
                error=f"execution config rejected: {_prepared_config.reason}")
        if (_prepared_config.group_name or '').lower() != group_name:
            return TriggerResult(
                success=False,
                error='execution config group mismatch')

    if strict_config is not None:
        skills_id = list(_prepared_config.skills_id)
        bm_docsets = list(_prepared_config.bm_docsets)
    else:
        # Merge group default skills
        default_skill_ids = await sync_to_async(list)(
            SkillEnabled.objects.filter(
                group=group, default_mount=True
            ).values_list('skill_id', flat=True)
        )
        skills_id = list(set(params.skills_id) | {s for s in default_skill_ids if s})

        # Merge group default docsets
        bm_docsets = list(params.bm_docsets)
        default_docset_rows = await sync_to_async(list)(
            DocsetEnabled.objects.filter(
                group=group, default_mount=True
            ).values('docset_id', 'name', 'description', 'env', 'hierarchical_labels')
        )
        existing_docset_ids = {d.get('docset_id', '') for d in bm_docsets}
        for row in default_docset_rows:
            did = row['docset_id']
            if did and did not in existing_docset_ids:
                bm_docsets.append({
                    'docset_id': did,
                    'name': row.get('name', ''),
                    'description': row.get('description', ''),
                    'env': row.get('env', 'office'),
                    'hierarchical_labels': row.get('hierarchical_labels', []),
                    'default_mount': True,
                })

    # Process skills
    skill_file_urls = []
    if skills_id and params.request:
        skill_file_urls = await _process_skills(
            params.request, skills_id, group_name=group_name)

    # Resolve digital workers
    digital_workers_list = []
    expert_teams_payload = []
    if strict_config is not None:
        # 严格名单逐项核验：不静默少收未知/停用员工
        names = strict_config.worker_names
        if names:
            try:
                digital_workers_list = await _resolve_digital_workers_strict(
                    names)
            except LookupError as exc:
                logger.warning('[AgnoService] strict workers rejected: %s', exc)
                return TriggerResult(
                    success=False,
                    error=f"execution config rejected: {exc}")
    else:
        # 专家团解析/校验（失败整体拒绝，不静默降级为无团队执行）；
        # 成员因数字员工被删除而为空时不失败，按「零团队成员」继续。
        # 团队成员**不拆进 digital_workers**，团队载荷经
        # session_state.session_data.expert_teams 下发（与 digital_workers 同处），
        # 避免拆散团队语义；同请求的显式 digital_workers 照常原样生效。
        if normalize_team_ids(params.expert_team_ids):
            try:
                expert_teams_payload = await sync_to_async(resolve_expert_teams)(
                    params.expert_team_ids, params.user)
            except ExpertTeamError as exc:
                logger.warning('[AgnoService] expert team rejected: %s', exc)
                return TriggerResult(
                    success=False, error=str(exc), error_code=exc.code)
        if params.digital_workers:
            digital_workers_list = await _resolve_digital_workers(
                params.digital_workers)

    all_files = params.files + params.file_urls
    user_email = params.user.email if params.user.is_authenticated else 'anonymous'
    if strict_config is not None:
        model = _prepared_config.model
        params.model = model
    else:
        model = params.model or settings.DEFAULT_LLM_MODEL

    # 6.1：可信 attempt 通道在最终员工/资源回落后、真正网络调用前登记实际输入，
    # 并让会话/SessionFunction/Redmine/attempt 同处一个本地短事务。默认路径不变。
    if params.execution_attempt_spec is not None:
        return await _prepare_strict_attempt(
            params=params, group=group, group_name=group_name, message=message,
            model=model, strict_config=strict_config, skills_id=skills_id,
            skill_file_urls=skill_file_urls, bm_docsets=bm_docsets,
            digital_workers_list=digital_workers_list, all_files=all_files,
            user_email=user_email)

    # Session creation or reuse
    session_id = params.session_id
    chat_session = None
    session_function_id = None

    try:
        if not session_id:
            session_id = str(uuid.uuid4())
            agno_user_id = session_commons.build_agno_user_id_for_new_session(
                group_name, user_email)
            chat_session = await _create_chat_session(
                params, group, session_id, message, agno_user_id)
            if params.title:
                try:
                    cache.set(f"chat_session_title_locked:{session_id}", 1, 12 * 60 * 60)
                except Exception as e:
                    logger.warning(f"[AgnoService] title lock cache write failed: {e}")
        else:
            chat_session, err = await _validate_existing_session(session_id, group_name)
            if err:
                return TriggerResult(success=False, error=err)
            chat_session = await _update_chat_session(params, group, chat_session)

        session_function_id = await sync_to_async(session_commons.save_session_function)(
            session_id=session_id,
            run_id='',
            skills_ids=skills_id,
            skills_file_urls=skill_file_urls,
            bm_docsets=bm_docsets,
            files=all_files,
            digital_workers=digital_workers_list,
            expert_team_snapshot=expert_teams_payload,
            post_hook=params.post_hook,
            created_by=(params.user if params.user.is_authenticated else None),
        )
    except Exception as e:
        logger.warning(f"[AgnoService] Session creation failed: {e}")
        return TriggerResult(success=False, error=f"Internal server error: {str(e)}")

    # Redmine ticket capture
    await _capture_redmine(chat_session, session_id, message, params.redmine_url)

    # Build agno_user_id
    agno_user_id = await sync_to_async(
        session_commons.get_agno_user_id_for_session)(
            session_id,
            fallback_group=group_name,
            fallback_email=user_email,
        )

    # 严格通道：session_data 的员工/资源/模型与出站请求同源，不再由 get_session_data
    # 二次聚合或历史回落改值；其余字段（knowledge/access_token 等）保留既有装配。
    strict_session_data = None
    if strict_config is not None:
        strict_session_data = {
            'session_id': session_id,
            'skills': skill_file_urls,
            'bm_docsets': bm_docsets,
            'attachments': all_files,
            'digital_workers': digital_workers_list,
            'model': model,
        }
    # trigger_source 复用 source 入参（即 ChatSession.trigger_source 同源值，
    # IM 接入场景为群会话 ID），经 session_state 透传给 Agno 主 Agent。
    session_state_extra = merge_session_state_extra(params)
    l3 = dict(params.l3_config or {})
    # if not l3 and params.redmine_url:
    #     l3 = {
    #         'redmine_id': str(params.redmine_issue_id or ''),
    #         'redmine_url': params.redmine_url,
    #     }
    if l3 and (l3.get('redmine_id') or l3.get('redmine_url')):
        # 补一个 l3_config 中 redmine_url 的填充
        if l3.get('redmine_url') and not params.redmine_url:
            await _capture_redmine(chat_session, session_id, message, l3['redmine_url'])

        if not l3.get('group_name'):
            l3['group_name'] = params.group_name
        if not l3.get('redmine_url'):
            l3['redmine_url'] = params.redmine_url
        if not l3.get('session_id'):
            l3['session_id'] = session_id
        if not l3.get('trigger_type'):
            l3['trigger_type'] = 'manual' if params.trigger == 'manual' else 'auto'
        if not l3.get('trigger_event'):
            l3['trigger_event'] = params.task_type or params.trigger
        if not l3.get('trigger_source_ref'):
            l3['trigger_source_ref'] = l3.get('redmine_id', '')
        params.l3_config = l3  # 保留原 dict（含额外字段）供 report 落库使用
        # session_state 仅使用 L3Config 的已知字段
        session_state_extra['l3_config'] = asdict(_l3_config_from_dict(l3))
    agno_msg = {
        "action": "start-workflow",
        "workflow_id": params.workflow_id or session_commons.get_agno_run_mode_id(),
        "message": message,
        "session_id": session_id,
        "model": model,
        "user_id": agno_user_id,
        "session_state": await sync_to_async(
            session_commons.build_agno_session_state)(
            group_name, user_email,
            user_name=params.user.last_name if params.user.is_authenticated else '',
            extra=session_state_extra,
            session_id=session_id,
            session_data_overrides=strict_session_data),
    }
    return _PrepResult(
        session_id=session_id,
        agno_msg=agno_msg,
        session_function_id=session_function_id,
        all_files=all_files,
        skill_file_urls=skill_file_urls,
        digital_workers_list=digital_workers_list,
    )


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

@sync_to_async
def _resolve_digital_workers(worker_names: list) -> list:
    if not worker_names:
        return []
    names = [str(n).strip() for n in worker_names if n]
    if not names:
        return []
    workers = DigitalWorker.objects.filter(name__in=names, is_active=True)
    result = []
    for w in workers:
        result.append({
            "name": w.name,
            "agent_url": w.agent_url,
            "description": w.description,
            "display_name": w.display_name,
        })
    logger.info(f"[AgnoService] Resolved {len(result)}/{len(names)} digital workers")
    return result


@sync_to_async
def _resolve_digital_workers_strict(worker_names: list) -> list:
    """严格员工解析：按冻结名单重排、逐项核验，任何缺项/停用整体失败。

    与公共 ``_resolve_digital_workers`` 的静默少收不同：后者用于既有默认路径的
    兼容行为，本函数只服务可信冻结配置（不借用历史对象/public 兜底）。返回项除
    出站必需字段外，还补齐 ``get_session_data`` 同口径的元数据：

    - ``group_name``：所属项目组名；``group`` 外键可空 ⇒ 无组时为空串；
    - ``visibility``：``global`` ⇒ ``['public']``；否则 scope 组名列表 +
      scope 用户名的邮箱形态（``username2email``），与编排侧消费口径一致。
    """
    from agent.utils.common import username2email

    names = [str(n).strip() for n in (worker_names or []) if str(n or '').strip()]
    if not names:
        raise LookupError('empty worker list')
    rows = {w.name: w for w in DigitalWorker.objects.filter(
        name__in=names).select_related('group')}
    result = []
    for name in names:
        w = rows.get(name)
        if w is None:
            raise LookupError(f'missing worker:{name}')
        if not w.is_active:
            raise LookupError(f'inactive worker:{name}')
        if w.visibility == 'global':
            visibility = ['public']
        else:
            visibility = list(w.scope_group_names or [])
            visibility.extend(
                username2email(u) for u in (w.scope_usernames or []))
        result.append({
            "name": w.name,
            "agent_url": w.agent_url,
            "description": w.description,
            "display_name": w.display_name,
            "group_name": w.group.name if w.group_id else '',
            "visibility": visibility,
        })
    logger.info("[AgnoService] Strict resolved %d digital workers", len(result))
    return result


def _create_chat_session_sync(params: TriggerParams, group: Group,
                              session_id: str, message: str,
                              agno_user_id: str) -> ChatSession:
    user = params.user if params.user.is_authenticated else User.objects.get(id=1)
    notify_config = params.notify_config or {}
    if notify_config:
        # follow_global 用组全局配置回填；task_creator/related_person 解析为 IM 用户
        finalize_api_notify_config(notify_config, group, user)
        # API 内联无关联任务，task_id 置 0、task_type 标记 api，供流水幂等键使用
        notify_config.setdefault('task_type', 'api')
        notify_config.setdefault('task_id', 0)
        notify_config.setdefault('config_source', 'task')
    chat_session = ChatSession.objects.create(
        user=user,
        group=group,
        session_id=session_id,
        agno_user_id=agno_user_id,
        first_message=message,
        title=params.title or (message[:20] if message else ''),
        trigger=params.trigger,
        task_type=params.task_type,
        model=params.model or settings.DEFAULT_LLM_MODEL,
        scope=params.scope,
        trigger_source=params.source,
        status='running',
        redmine_issue_id=params.redmine_issue_id,
        related_person=params.related_person or [],
        notifier=params.notifier or [],
        notify_config=notify_config,
    )
    logger.info(f"[AgnoService] Created ChatSession id={chat_session.id}, session_id={session_id}")
    return chat_session


def ensure_preallocated_chat_session(*, session_id: str, pcs_id: int,
                                     group_name: str, user, message: str,
                                     source: str = '',
                                     trigger: str = 'im_chat',
                                     scope: str = '') -> bool:
    """为派发侧**预分配**的 ``session_id`` 补建 Agent 侧 ``ChatSession``。

    冻结派发（选组/倒计时/交接）在发送前由 IM 接入层预分配
    ``agent_session_id`` 并建锚、回填 pcs，但 ``ChatSession`` 行原本只由首次 trigger
    创建；trigger 带着该 ID 走「复用会话」校验时会误判 ``not found``，run 永不启动。

    只有**同一 pcs 的持久锚**证明该 ID 由本平台预分配时才补建；其他来源返回
    ``False``，调用方按原失败关闭流程处理。已存在则直接返回 ``True``（幂等）。
    """
    sid = (session_id or '').strip()
    try:
        pcs_pk = int(pcs_id)
    except (TypeError, ValueError):
        return False
    if not sid or pcs_pk <= 0:
        return False
    try:
        _e6_provider = _e6()
        if _e6_provider is None or not _e6_provider.anchor_proves_preallocation(
                session_id=sid, pcs_id=pcs_pk):
            logger.warning(
                '[AgnoService] 预分配会话补建拒绝（无同 pcs 锚）sid=%s pcs=%s',
                sid, pcs_pk)
            return False
        if ChatSession.objects.filter(session_id=sid).exists():
            return True
        group = Group.objects.get(name=(group_name or '').strip().lower())
    except Exception as exc:  # noqa: BLE001 - 校验失败按不可补建处理
        logger.warning('[AgnoService] 预分配会话补建前置校验失败 sid=%s err=%s',
                       sid, exc)
        return False
    try:
        params = TriggerParams(
            group_name=group_name,
            message=message,
            user=user,
            source=source or '',
            trigger=trigger or 'im_chat',
            scope=scope or ChatSession.SCOPE_PROJECT,
        )
        email = (user.email
                 if getattr(user, 'is_authenticated', False) else 'anonymous')
        agno_user_id = session_commons.build_agno_user_id_for_new_session(
            group.name, email)
        _create_chat_session_sync(params, group, sid, message, agno_user_id)
        return True
    except Exception as exc:  # noqa: BLE001 - 创建失败不改原失败关闭路径
        logger.error('[AgnoService] 预分配会话补建失败 sid=%s err=%s',
                     sid, exc, exc_info=True)
        return False


def _validate_existing_session_sync(session_id: str, group_name: str) -> tuple:
    """复用会话的组硬校验：通过返回 ``(chat_session, "")``，否则 ``(None, err)``。

    取行口径与 ``repository.get_active_run`` / ``agent_api.session_group_name``
    一致（``session_id`` 非唯一约束，``order_by('-id').first()`` 取最新一条）：
    此前用 ``.get``，多行时抛 ``MultipleObjectsReturned`` 落进上层 except 转成
    「Internal server error」触发失败（与组名无关、同组也炸），组漂移沿用旧组
    的修复对该场景绕不开；统一「最新行胜出」后三处闭环。
    """
    chat_session = (ChatSession.objects.select_related('group')
                    .filter(session_id=session_id)
                    .order_by('-id').first())
    if chat_session is None:
        return None, f"session_id '{session_id}' not found"
    if chat_session.group.name.lower() != (group_name or "").lower():
        return None, "session_id does not belong to the given group_name"
    return chat_session, ""


def _update_chat_session_sync(params: TriggerParams, group: Group,
                              chat_session) -> ChatSession:
    """复用已有 session 时，更新本次请求携带的可变配置字段。"""
    user = params.user if params.user.is_authenticated else chat_session.user
    update_fields = []

    if params.model:
        chat_session.model = params.model
        update_fields.append('model')

    if params.notifier:
        chat_session.notifier = params.notifier
        update_fields.append('notifier')

    if params.notify_config:
        notify_config = params.notify_config
        finalize_api_notify_config(notify_config, group, user)
        notify_config.setdefault('task_type', 'api')
        notify_config.setdefault('task_id', 0)
        notify_config.setdefault('config_source', 'task')
        chat_session.notify_config = notify_config
        update_fields.append('notify_config')

    if params.related_person:
        chat_session.related_person = params.related_person
        update_fields.append('related_person')

    if params.redmine_issue_id is not None:
        chat_session.redmine_issue_id = params.redmine_issue_id
        update_fields.append('redmine_issue_id')

    if update_fields:
        chat_session.save(update_fields=update_fields)
        logger.info(f"[AgnoService] Updated ChatSession id={chat_session.id}, "
                    f"session_id={chat_session.session_id}, fields={update_fields}")
    return chat_session


# 默认路径保持原有 async 调用口径；严格 attempt 通道在同一个同步事务里直接调
# ``*_sync`` 核心，避免多次 ``sync_to_async`` 各自提交。
_create_chat_session = sync_to_async(_create_chat_session_sync)
_validate_existing_session = sync_to_async(_validate_existing_session_sync)
_update_chat_session = sync_to_async(_update_chat_session_sync)


def _capture_redmine_sync(chat_session, session_id: str, message: str,
                          redmine_url: str = '', *,
                          defer_enqueue: bool = False):
    """Redmine 关联捕获（同步核心）。

    ``defer_enqueue=True`` 时只注册 ``transaction.on_commit`` 回调，供严格
    attempt 通道把关联写入与 enrich 入队分开：本地事务回滚 ⇒ 零入队。
    """
    if not message and not redmine_url:
        return
    try:
        from agent.utils.redmine_capture import (
            capture_ticket_for_session,
            capture_implicit_tickets_for_session,
            capture_user_issue_id_for_session,
            extract_redmine_urls,
        )
        from agent.tasks import enrich_session_redmine_ticket

        if chat_session is None and session_id:
            chat_session = ChatSession.objects.filter(
                session_id=session_id, deleted=False).first()
        if chat_session is None:
            return

        def _dispatch(ticket_id):
            # best-effort：提交后派发失败不得冒泡阻断 Agno 发送；ticket 行仍在
            # （pending）供后续排查/补派，调用方也不会误报 run 已启动。
            try:
                enrich_session_redmine_ticket.delay(ticket_id)
            except Exception as exc:  # noqa: BLE001 - 派发失败安全捕获
                logger.warning(
                    '[AgnoService] Redmine enrichment 派发失败 ticket=%s: %s',
                    ticket_id, exc)

        def _enqueue(ticket_id):
            if defer_enqueue:
                transaction.on_commit(lambda tid=ticket_id: _dispatch(tid))
            else:
                _dispatch(ticket_id)

        # 显式 redmine_url 优先：与消息文本 URL 捕获同路径（幂等，会话已有 ticket 则跳过）。
        # 成功建立关联后直接返回，避免后续 user/message 捕获同单号再建重复记录。
        if redmine_url:
            created, ticket_id = capture_ticket_for_session(
                chat_session, redmine_url)
            if created and ticket_id:
                _enqueue(ticket_id)
                return

        user_created, user_ticket_id = capture_user_issue_id_for_session(
            chat_session)
        if user_created and user_ticket_id:
            _enqueue(user_ticket_id)

        created, ticket_id = capture_ticket_for_session(chat_session, message)
        if created and ticket_id:
            _enqueue(ticket_id)

        user_issue_ids = (
            [str(chat_session.redmine_issue_id)]
            if chat_session.redmine_issue_id else [])
        url_issue_ids = [u['issue_id'] for u in extract_redmine_urls(message)]
        url_issue_ids += [u['issue_id'] for u in extract_redmine_urls(redmine_url or '')]
        exclude_ids = list(set(user_issue_ids + url_issue_ids))
        implicit_ids = capture_implicit_tickets_for_session(
            chat_session, message, exclude_ids)
        if implicit_ids:
            for tid in implicit_ids:
                _enqueue(tid)
    except Exception as exc:
        logger.warning(f"[AgnoService] Redmine capture failed session_id={session_id}: {exc}")


async def _capture_redmine(chat_session, session_id: str, message: str,
                           redmine_url: str = ''):
    await sync_to_async(_capture_redmine_sync)(
        chat_session, session_id, message, redmine_url,
        defer_enqueue=False)


def _persist_strict_local_and_attempt(
        *, params: TriggerParams, group: Group, group_name: str,
        session_id: str, message: str, user_email: str,
        skills_id: list, skill_file_urls: list, bm_docsets: list,
        digital_workers_list: list, all_files: list,
        execution_input: dict, spec: dict, config_id: str,
        requester_email: str, owner_email: str,
        l3_redmine_url: str = '') -> tuple:
    """6.1：同一本地短事务提交会话/SessionFunction/Redmine/attempt。

    - 任何登记拒绝或存储异常都抛出 ⇒ 调用方整体回滚、零外发；
    - Redmine 关联写入用 savepoint 隔离为 best-effort；enrichment 经
      ``transaction.on_commit`` 只在提交后入队，回滚即零入队；
    - 标题锁是非事务副作用，同样提交后才写。
    """
    try:
        with transaction.atomic():
            if not params.session_id:
                agno_user_id = (
                    session_commons.build_agno_user_id_for_new_session(
                        group_name, user_email))
                chat_session = _create_chat_session_sync(
                    params, group, session_id, message, agno_user_id)
                if params.title:
                    key = f'chat_session_title_locked:{session_id}'
                    transaction.on_commit(
                        lambda: cache.set(key, 1, 12 * 60 * 60), robust=True)
            else:
                chat_session, err = _validate_existing_session_sync(
                    session_id, group_name)
                if err:
                    raise _StrictPrepareFailed(err)
                chat_session = _update_chat_session_sync(
                    params, group, chat_session)
                agno_user_id = session_commons.get_agno_user_id_for_session(
                    session_id, fallback_group=group_name,
                    fallback_email=user_email)

            session_function_id = session_commons.save_session_function(
                session_id=session_id,
                run_id='',
                skills_ids=skills_id,
                skills_file_urls=skill_file_urls,
                bm_docsets=bm_docsets,
                files=all_files,
                digital_workers=digital_workers_list,
                post_hook=params.post_hook,
                created_by=(params.user if params.user.is_authenticated
                            else None),
            )

            # URL 为空仍捕获正文/用户单号；savepoint 隔离 best-effort 失败。
            try:
                with transaction.atomic():
                    _capture_redmine_sync(
                        chat_session, session_id, message,
                        params.redmine_url or l3_redmine_url,
                        defer_enqueue=True)
            except Exception as exc:  # noqa: BLE001 - best-effort
                logger.warning(
                    '[AgnoService] strict redmine capture failed: %s', exc)

            _e6_provider = _e6()
            if _e6_provider is None:
                raise _AttemptRegistrationFailed('execution extension unavailable')
            result = _e6_provider.prepare_attempt(
                pcs_id=int(spec['pcs_id']),
                execution_input=execution_input,
                requester_email=requester_email or '',
                owner_email=owner_email or '',
                trigger_source_type=(
                    spec.get('trigger_source_type') or 'direct_inbound'),
                trigger_source_ref=spec.get('trigger_source_ref') or '',
                config_id=config_id or '',
                chat_session_pk=chat_session.pk,
                agent_session_id=session_id,
            )
            if not result.ok:
                raise _AttemptRegistrationFailed(result.reason)
            return session_function_id, agno_user_id, result.attempt
    except (_AttemptRegistrationFailed, _StrictPrepareFailed):
        raise
    except Exception as exc:  # noqa: BLE001 - 登记失败整体回滚、禁止外发
        logger.error('[AgnoService] strict attempt registration failed: %s',
                     exc, exc_info=True)
        raise _AttemptRegistrationFailed(f'storage_error:{exc}') from exc


async def _prepare_strict_attempt(
        *, params: TriggerParams, group: Group, group_name: str, message: str,
        model: str, strict_config, skills_id: list,
        skill_file_urls: list, bm_docsets: list,
        digital_workers_list: list, all_files: list,
        user_email: str):
    """6.1 严格通道：先完成最终资源/员工回落，再同一事务登记实际输入。"""
    if strict_config is None:
        return TriggerResult(
            success=False,
            error='execution attempt rejected: missing_execution_config')
    spec = params.execution_attempt_spec
    if not isinstance(spec, dict):
        return TriggerResult(
            success=False, error='execution attempt rejected: invalid_spec')
    raw_pcs_id = spec.get('pcs_id')
    if isinstance(raw_pcs_id, bool):
        return TriggerResult(
            success=False, error='execution attempt rejected: invalid_spec')
    try:
        pcs_id = int(raw_pcs_id)
    except (TypeError, ValueError):
        return TriggerResult(
            success=False, error='execution attempt rejected: invalid_spec')
    if pcs_id <= 0:
        return TriggerResult(
            success=False, error='execution attempt rejected: invalid_spec')

    session_id = params.session_id or str(uuid.uuid4())
    _e6_provider = _e6()
    if _e6_provider is None:
        return TriggerResult(
            success=False, error='execution config rejected: unsupported')
    execution_input = _e6_provider.build_execution_input(
        config=strict_config, session_id=session_id, message=message,
        attachments=all_files)

    # 严格通道的会话 model 与出站 agno_msg/session_data 同源（6.1）。
    model = model or params.model or settings.DEFAULT_LLM_MODEL
    params.model = model

    session_state_extra = merge_session_state_extra(params)
    l3 = dict(params.l3_config or {})
    l3_redmine_url = ''
    if l3 and (l3.get('redmine_id') or l3.get('redmine_url')):
        if l3.get('redmine_url') and not params.redmine_url:
            l3_redmine_url = l3['redmine_url']
        if not l3.get('group_name'):
            l3['group_name'] = params.group_name
        if not l3.get('redmine_url'):
            l3['redmine_url'] = params.redmine_url
        if not l3.get('session_id'):
            l3['session_id'] = session_id
        if not l3.get('trigger_type'):
            l3['trigger_type'] = (
                'manual' if params.trigger == 'manual' else 'auto')
        if not l3.get('trigger_event'):
            l3['trigger_event'] = params.task_type or params.trigger
        if not l3.get('trigger_source_ref'):
            l3['trigger_source_ref'] = l3.get('redmine_id', '')
        params.l3_config = l3
        session_state_extra['l3_config'] = asdict(_l3_config_from_dict(l3))

    strict_session_data = {
        'session_id': session_id,
        'skills': skill_file_urls,
        'bm_docsets': bm_docsets,
        'attachments': all_files,
        'digital_workers': digital_workers_list,
        'model': model,
    }
    try:
        session_function_id, agno_user_id, attempt = await sync_to_async(
            _persist_strict_local_and_attempt)(
            params=params, group=group, group_name=group_name,
            session_id=session_id, message=message, user_email=user_email,
            skills_id=skills_id,
            skill_file_urls=skill_file_urls,
            bm_docsets=bm_docsets,
            digital_workers_list=digital_workers_list,
            all_files=all_files,
            execution_input=execution_input, spec=spec,
            config_id=strict_config.config_id or '',
            requester_email=strict_config.requester_email or '',
            owner_email=strict_config.owner_email or '',
            l3_redmine_url=l3_redmine_url)
    except _AttemptRegistrationFailed as exc:
        logger.warning(
            '[AgnoService] strict attempt registration rejected: %s', exc)
        return TriggerResult(
            success=False, error=f'execution attempt rejected: {exc}')
    except _StrictPrepareFailed as exc:
        return TriggerResult(success=False, error=str(exc))

    agno_msg = {
        "action": "start-workflow",
        "workflow_id": params.workflow_id or session_commons.get_agno_run_mode_id(),
        "message": message,
        "session_id": session_id,
        "model": model,
        "user_id": agno_user_id,
        "session_state": await sync_to_async(
            session_commons.build_agno_session_state)(
            group_name, user_email,
            user_name=params.user.last_name if params.user.is_authenticated else '',
            extra=session_state_extra,
            session_id=session_id,
            session_data_overrides=strict_session_data),
    }
    return _PrepResult(
        session_id=session_id,
        agno_msg=agno_msg,
        session_function_id=session_function_id,
        all_files=all_files,
        skill_file_urls=skill_file_urls,
        digital_workers_list=digital_workers_list,
        execution_attempt=attempt,
    )
