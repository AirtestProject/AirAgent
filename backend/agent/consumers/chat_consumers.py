from agent.consumers.base import TASK_GROUP_PREFIX, WORKER_GROUP_PREFIX, BaseGroupConsumer
import json
import asyncio
import time
import uuid
import logging
from channels.db import database_sync_to_async
import httpx
# 不要删除，DNS 劫持
from agent.serializers import SessionContextMessageSerializer
from agent.utils import session_commons
from agent.utils.common import sanitize_channel_group_name
from agent.utils.expert_team import (
    ExpertTeamError, normalize_team_ids, resolve_expert_teams,
)
from agent.utils.session_commons import fork_session as _fork_session, AgnoForkConflictError

from django.contrib.auth.models import User
from django.http import Http404
from django.utils import timezone

from aiplatform import settings
from agent.models import ChatSession, SessionContextMessage, TaskLog, TaskInfo, SessionFunction, DigitalWorker, SessionDigitalWorker
from agent.utils.s3_client import build_group_prefix, build_prefix, ensure_directory_exists
from agent.utils.hil_pause import save_hil_pause_context
from agent.utils.agno import (
    SSE_TERMINAL_EVENTS, TERMINAL_EVENTS, ERROR_EVENTS,
    infer_agent_type, http_to_ws_url, is_main_agent_pause, parse_agent_url_for_ws,
    stream_sse, stream_ws, stream_sse_resume,
    cancel_run as agno_cancel_run,
    wait_for_paused_run, stream_continue, stream_checkpoint_continue,
    _append_session_id, _build_headers,
    async_hitl_resume_and_reconnect,
    HitlResumeRunMismatch,
    drive_sse_to_channel_group,
)
from api.models import Group, UserSettings
from api.platforms.skills import _process_skills
from api.storage.common import resolve_access_url

logger = logging.getLogger(__name__)

# ── Orchestration HIL session-level broadcast ────────────────────────────────
# 编排 agent (workflow_id == settings.AGNO_WORKFLOW_ID) 在 HITL 暂停 / 恢复阶段
# 通过 channel layer group 在同一 session 的多个 consumer 间广播事件。
# Group 命名遵循 ChatSessionConsumer.GROUP_PREFIX 的约定。
HIL_GROUP_PREFIX = "multi_agent_hitl"


def _web_answer_reject_content(claim: dict) -> str:
    """网页 claim 前置拒绝 → 对外错误文案（不泄露内部原因/权限细节）。"""
    reason = (claim.get('reason') or '').strip()
    state = (claim.get('state') or '').strip()
    if state:
        if state == 'unknown':
            return '该问题上次提交结果待核实，请刷新后查看'
        if state == 'duplicate':
            return '该问题此前已受理，请勿重复提交'
        return '该问题已被作答或正在提交中'
    if reason in (
            'unauthenticated_user', 'forbidden_session',
            'session_not_found', 'session_ambiguous',
            'session_group_mismatch', 'session_mismatch'):
        return '无权作答该会话或会话不可用'
    if reason in (
            'unsupported_question_payload', 'invalid_answer_payload',
            'unsupported_pause_branch'):
        return '答案与当前提问不匹配或暂不支持网页作答'
    return '提交状态不可用，请稍后重试'


class WebSocketRequestAdapter:
    """WebSocket scope 到 Django request 对象的适配器，用于复用需要 request 对象的函数"""
    def __init__(self, scope):
        self.scope = scope
        self.user = scope.get("user")
        self._cookies = {}
        
        # 从 scope headers 中提取 cookies
        headers_dict = dict(scope.get("headers", []))
        for key, value in headers_dict.items():
            if key == b'cookie':
                cookie_str = value.decode('utf-8') if isinstance(value, bytes) else value
                for cookie in cookie_str.split(';'):
                    if '=' in cookie:
                        k, v = cookie.strip().split('=', 1)
                        self._cookies[k] = v
    
    @property
    def COOKIES(self):
        """模拟 request.COOKIES"""
        return self._cookies
    
    def __getattr__(self, name):
        """未定义的属性抛出 AttributeError，保证 hasattr() 行为正确"""
        raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")


class ChatSessionConsumer(BaseGroupConsumer):
    GROUP_PREFIX = 'multi_agent'

    async def connect(self):
        self._agno_tasks: set[asyncio.Task] = set()
        # 编排 agent HIL 阶段加入的 channel layer groups（disconnect 时清理）
        self._joined_hil_groups: set[str] = set()
        # knowledge-review session 加入的 channel layer groups（disconnect 时清理）
        self._joined_session_groups: set[str] = set()
        # TestAgent session 加入的 channel layer groups（disconnect 时清理）
        self._joined_testagent_groups: set[str] = set()
        # 管理员角色 group（disconnect 时清理）
        self._admin_group: str | None = None
        
        # 初始化连接消息统计      
        self._init_user_from_scope()
        self.task_group_name = f"{TASK_GROUP_PREFIX}_{self.group_name_from_url}"
        # 「所有任务」页专用广播组（独立于项目组级别 task_group_name，可安全退订）。
        self.all_task_group = sanitize_channel_group_name(
            f"{TASK_GROUP_PREFIX}_{self.group_name_from_url}_all")
        # 「我的任务」页专用 per-person group，口径与 session_commons._push_task_event 一致。
        # related_person 可能存 username 也可能存 last_name，两种身份各建一个组，去重。
        _person_keys = {k for k in (self.username, self.user_display_name) if k}
        self.person_task_groups = [
            sanitize_channel_group_name(
                f"{TASK_GROUP_PREFIX}_{self.group_name_from_url}_person_{k}")
            for k in _person_keys
        ]
        # 任务看板订阅模式：'all'=所有任务页（all_task_group）；'mine'=我的任务页（per-person 组）
        self.task_view_mode = 'all'
        self.all_users_group = f"{WORKER_GROUP_PREFIX}"
        self.single_user_group = f"{self.GROUP_PREFIX}_single_user_{self.user_id}"
        
         # 权限
        if not await self.validity():
            # logger.warning(f"[WS][Connect] 权限验证失败，关闭连接 - user_id={self.user_id}, group={self.group_name_from_url}")
            await self.close()
            return
        
        await self.channel_layer.group_add(self.task_group_name, self.channel_name)
        await self.channel_layer.group_add(self.all_task_group, self.channel_name)
        await self.channel_layer.group_add(self.all_users_group, self.channel_name)
        await self.channel_layer.group_add(self.single_user_group, self.channel_name)
        
        # # 根据最高角色加入对应 group（系统管理员 > 二级部门管理员 > 项目管理员/成员）
        # self._admin_group = await self._get_role_group_name()
        # await self.channel_layer.group_add(self._admin_group, self.channel_name)
        # logger.info(f"[WS][Connect] 加入角色 group: {self._admin_group} - user_id={self.user_id}")

        # S3 目录初始化与连接解耦：后台执行，未配置/不可用均不影响 WebSocket 建立
        # 持有强引用，避免任务在事件循环中提前被 GC
        self._s3_init_task = asyncio.create_task(self.ensure_s3_path())

        logger.info(f"[WS][Connect] WebSocket 连接成功 - user_id={self.user_id}, group={self.group_name_from_url}")
        await self.accept()

    async def receive(self, text_data=None, bytes_data=None):
        # 只处理文本消息（JSON），文件通过 URLs 传递
        if text_data is None:
            logger.warning(f"[WS][Receive] 收到无效消息格式 - user_id={self.user_id}")
            await self.send(json.dumps({"event": "error", "content": "无效的消息格式"}, ensure_ascii=False))
            return
            
        logger.info('receive data')
        try:
            data = json.loads(text_data)
        except (json.JSONDecodeError, TypeError) as exc:
            logger.warning(f"[WS][Receive] JSON 解析失败 - user_id={self.user_id}, error={exc}, data={text_data[:200]}")
            await self.send(json.dumps({"event": "error", "content": "无效的 JSON 格式"}, ensure_ascii=False))
            return

        action = data.get("action")
        logger.info(f'[WS] receive action={action}')

        if action in ("start-workflow", "reconnect"):
            # reconnect 时若为 knowledge-review session，自动加入 review channel group
            if action == "reconnect":
                await self._try_join_session_group(data.get("session_id"))
                # 动态上下文也需要重新推送
                await self._push_context_messages(data)
                await self._push_hitl_state_if_paused(data)
            task = asyncio.create_task(self._forward_to_agno(data))
            self._agno_tasks.add(task)
            # 任务完成后自动从集合中移除，避免内存泄漏
            task.add_done_callback(self._agno_tasks.discard)
        elif action == "continue-workflow":
            # continue 内部创建 detached task（不随 disconnect 取消）
            # 外层 task 仅做参数校验 + 启动，快速完成
            task = asyncio.create_task(self._handle_continue_workflow(data))
            self._agno_tasks.add(task)
            task.add_done_callback(self._agno_tasks.discard)
        elif action == "fetch-hil-requirements":
            task = asyncio.create_task(self._handle_fetch_hil_requirements(data))
            self._agno_tasks.add(task)
            task.add_done_callback(self._agno_tasks.discard)
        elif action == "hitl-resume":
            task = asyncio.create_task(self._handle_hitl_resume(data))
            self._agno_tasks.add(task)
            task.add_done_callback(self._agno_tasks.discard)
        elif action == "get-task-log":
            await self._handle_get_task_log(data)
        elif action == "cancel":
            # cancel 操作直接执行，不需要创建后台任务
            await self._cancel_run(data)
        elif action == "continue-from-checkpoint":
            task = asyncio.create_task(self._handle_continue_from_checkpoint(data))
            self._agno_tasks.add(task)
            task.add_done_callback(self._agno_tasks.discard)
        elif action == "get-test-agent-executions":
            await self._handle_get_test_agent_executions(data)
        elif action == "get-test-agent-execution-detail":
            await self._handle_get_test_agent_execution(data)
        elif action == "fork_session":
            await self._handle_fork_session(data)
        elif action == "subscribe-tasks":
            await self._handle_subscribe_tasks(data)
        elif action == "join-session-group":
            await self._try_join_session_group(data.get("session_id"))
        else:
            logger.warning(f"[WS][Receive] 收到未知的 action - user_id={self.user_id}, action={action}")
            await self.send(json.dumps(
                {"event": "error", "content": f"未知的 action: {action}"},
                ensure_ascii=False
            ))

    async def _handle_subscribe_tasks(self, data: dict):
        """切换任务看板订阅模式。

        mode='all'  → 加入「所有任务」广播组 all_task_group（收全量）；
        mode='mine' → 退出 all_task_group，加入 per-person 组（只收与自己相关）；
        mode='none' → 退出 all_task_group + 所有 per-person 组（离开任务页，停收任务事件）。

        始终不动项目组级别的 task_group_name（承载其它消息，用户须常驻）。
        """
        mode = (data.get('mode') or 'all').strip().lower()
        if mode not in ('all', 'mine', 'none'):
            await self.send(json.dumps(
                {"event": "error", "content": f"未知的 subscribe mode: {mode}"},
                ensure_ascii=False))
            return

        if mode == 'mine':
            await self.channel_layer.group_discard(self.all_task_group, self.channel_name)
            for g in self.person_task_groups:
                await self.channel_layer.group_add(g, self.channel_name)
        elif mode == 'none':
            await self.channel_layer.group_discard(self.all_task_group, self.channel_name)
            for g in self.person_task_groups:
                await self.channel_layer.group_discard(g, self.channel_name)
        else:
            for g in self.person_task_groups:
                await self.channel_layer.group_discard(g, self.channel_name)
            await self.channel_layer.group_add(self.all_task_group, self.channel_name)
        self.task_view_mode = mode
        logger.info(f"[WS][SubscribeTasks] user_id={self.user_id} mode={mode}")
        await self.send(json.dumps(
            {"event": "TaskSubscribed", "mode": mode}, ensure_ascii=False))

    @database_sync_to_async
    def get_user(self):
        """获取当前连接的用户对象"""
        try:
            return User.objects.get(id=self.user_id)
        except User.DoesNotExist:
            return None
    
    @database_sync_to_async
    def _fetch_task_logs_and_results(self, session_id: str, run_id: str) -> tuple[list[dict], list[dict]]:
        base_qs = TaskLog.objects.all()
        if session_id:
            base_qs = base_qs.filter(session_id=session_id)
        if run_id:
            base_qs = base_qs.filter(run_id=run_id)

        top5_run_ids: list[str] = []
        if not session_id and not run_id:
            # 获取项目组对应的 session_id 列表
            # session_ids = ChatSession.objects.filter(
            #     group__name=self.group_name_from_url, deleted=False
            #     ).values_list("session_id", flat=True)
            # logger.info(f"[TaskLog] 获取最新5个 run_id 的日志")
            # # 先按日志新旧倒序扫描，做“去重但保序”，只取最新 5 个 run_id
            # run_id_iter = base_qs.filter(
            #     session_id__in=session_ids).order_by("-id").values_list("run_id", flat=True)
            run_id_iter = base_qs.order_by("-id").values_list("run_id", flat=True)
            for rid in run_id_iter:
                if rid and rid not in top5_run_ids:
                    top5_run_ids.append(rid)
                    if len(top5_run_ids) >= 5:
                        break
            logs_qs = base_qs.filter(run_id__in=top5_run_ids).order_by("id")
        else:
            # 有 session_id 或 run_id 过滤时，直接返回过滤后的日志
            if run_id:
                top5_run_ids = [run_id]
            logs_qs = base_qs.order_by("id")
        # qs = qs.order_by("created_at")
        # 按 run_id 分组
        grouped_logs = {}
        # print(f"[TaskLog] top5_run_ids: {top5_run_ids}")
        for rid in top5_run_ids:
            # print(f"[TaskLog] rid: {rid}")
            if rid not in grouped_logs:
                grouped_logs[rid] = []
        # print(f"[TaskLog] grouped_logs: {grouped_logs}")
        for item in logs_qs:
            if item.run_id not in grouped_logs:
                grouped_logs[item.run_id] = []
            grouped_logs[item.run_id].append({"content": item.content, "timestamp": item.timestamp,
                                              "metadata": item.metadata})
        logs = []
        for key, value in grouped_logs.items():
            logs.append({"run_id": key, "logs": value})
        logs.reverse()

        # 使用 TaskLog 的 run_id 获取 TaskInfo 结果
        task_info_qs = TaskInfo.objects.filter(status__in=[2, 3])
        if session_id:
            task_info_qs = task_info_qs.filter(session_id=session_id)
        if run_id:
            task_info_qs = task_info_qs.filter(run_id=run_id)

        run_ids_from_logs = [item["run_id"] for item in logs]
        target_run_ids = run_ids_from_logs or top5_run_ids
        if target_run_ids:
            task_info_qs = task_info_qs.filter(run_id__in=target_run_ids)

        results = []
        for item in task_info_qs.order_by("id"):
            results.append({
                "session_id": item.session_id,
                "run_id": item.run_id,
                "results": item.results,
                "video_url": resolve_access_url(item.video_url), 
            })
        results.reverse()
        # print(f"[TaskLog] results: {results}")
        return logs, results

    async def _handle_get_task_log(self, msg: dict):
        session_id = (msg.get("session_id") or "").strip()
        run_id = (msg.get("run_id") or "").strip()

        # if not session_id or not run_id:
        #     await self.send(json.dumps(
        #         {"event": "error", "content": "缺少必要参数: session_id 或 run_id"},
        #         ensure_ascii=False
        #     ))
        #     return

        # 订阅：把当前连接加入 (session_id, run_id) 对应的 group
        # self.tasklog_group_name = f"{self.GROUP_PREFIX}_tasklog_{self.group_name_from_url}"
        # await self.channel_layer.group_add(self.tasklog_group_name, self.channel_name)

        # 立即推送历史日志
        logs, results = await self._fetch_task_logs_and_results(session_id=session_id, run_id=run_id)
        await self.send(json.dumps(
            {
                "event": "TaskLog",
                "mode": "all",
                "logs": logs,
            },
            ensure_ascii=False
        ))
        await self.send(json.dumps(
            {
                "event": "TaskLogResult",
                "results": results,
            },
            ensure_ascii=False
        ))
        
    @database_sync_to_async
    def ensure_s3_path(self):
        # 未接入对象存储时直接跳过：不占线程池、不打告警
        if not getattr(settings, 'S3_ENDPOINT', ''):
            return
        try:
            prefix = build_prefix(
                group_name=self.group_name_from_url,
                username=self.user_email.split('@')[0])
            ensure_directory_exists(prefix)

            # 项目路径
            prefix = build_group_prefix(self.group_name_from_url)
            ensure_directory_exists(prefix)
        except Exception as exc:
            logger.warning(
                f"[WS][S3] 初始化目录失败，已忽略 - group={self.group_name_from_url}, "
                f"user={self.username}, err={type(exc).__name__}: {exc}"
            )

    # ─────────────────────────────────────────────────────────────────────────
    # TestAgent Execution 查询
    # ─────────────────────────────────────────────────────────────────────────
    TESTAGENT_GROUP_PREFIX = "multi_agent_testagent"

    @database_sync_to_async
    def _fetch_test_agent_executions(self, session_id: str):
        from agent.models import TestAgentExecution
        from agent.serializers import TestAgentExecutionListSerializer
        qs = TestAgentExecution.objects.filter(
            session_id=session_id, group__name=self.group_name_from_url)
        return TestAgentExecutionListSerializer(qs, many=True).data

    @database_sync_to_async
    def _fetch_test_agent_execution_detail(self, execution_id: int):
        from agent.models import TestAgentExecution
        from agent.serializers import TestAgentExecutionDetailSerializer
        try:
            return TestAgentExecutionDetailSerializer(
                TestAgentExecution.objects.get(
                    id=execution_id, group__name=self.group_name_from_url)).data
        except TestAgentExecution.DoesNotExist:
            return None

    async def _handle_get_test_agent_executions(self, msg: dict):
        session_id = (msg.get("session_id") or "").strip()
        if not session_id:
            await self.send(json.dumps({"event": "error", "content": "缺少必要参数: session_id"}, ensure_ascii=False))
            return
        group_name = f"{self.TESTAGENT_GROUP_PREFIX}_{session_id}"
        await self.channel_layer.group_add(group_name, self.channel_name)
        self._joined_testagent_groups.add(group_name)
        data = await self._fetch_test_agent_executions(session_id)
        await self.send(json.dumps({"event": "TestAgentExecutionList", "session_id": session_id, "results": data}, ensure_ascii=False))

    async def _handle_get_test_agent_execution(self, msg: dict):
        execution_id = msg.get("id")
        if not execution_id:
            await self.send(json.dumps({"event": "error", "content": "缺少必要参数: id"}, ensure_ascii=False))
            return
        data = await self._fetch_test_agent_execution_detail(int(execution_id))
        if data is None:
            await self.send(json.dumps({"event": "error", "content": f"TestAgentExecution id={execution_id} not found"}, ensure_ascii=False))
            return
        session_id = data.get('session_id', '')
        if session_id:
            group_name = f"{self.TESTAGENT_GROUP_PREFIX}_{session_id}"
            await self.channel_layer.group_add(group_name, self.channel_name)
            self._joined_testagent_groups.add(group_name)
        await self.send(json.dumps({"event": "TestAgentExecutionDetail", "data": data}, ensure_ascii=False))

    async def _handle_fork_session(self, msg: dict):
        session_id = (msg.get('session_id') or '').strip()
        if not session_id:
            await self.send(json.dumps({"event": "error", "content": "缺少必要参数: session_id"}, ensure_ascii=False))
            return
        try:
            user = await self.get_user()
            new_session = await database_sync_to_async(_fork_session)(session_id, user)
        except Http404:
            await self.send(json.dumps({"event": "error", "session_id": session_id, "content": f"session {session_id} 不存在"}, ensure_ascii=False))
            return
        except AgnoForkConflictError:
            await self.send(json.dumps({"event": "error", "session_id": session_id, "content": "源会话存在未完成的 HITL，无法 fork"}, ensure_ascii=False))
            return
        except Exception as e:
            logger.exception(f"[fork_session] failed session_id={session_id}")
            await self.send(json.dumps({"event": "error", "session_id": session_id, "content": f"fork 失败: {e}"}, ensure_ascii=False))
            return
        await self.send(json.dumps({
            "event": "session_forked",
            "session_id": new_session.session_id,
            "forked_from_session_id": new_session.forked_from_session_id,
        }, ensure_ascii=False))

    
    # ─────────────────────────────────────────────────────────────────────────
    # DB 辅助
    # ─────────────────────────────────────────────────────────────────────────
    @database_sync_to_async
    def _create_chat_session(self, group_name: str, first_message: str, session_id: str = None,
                             task_type: str = None, model: str = '',
                             agent: str = None,
                             session_type: str = 'workflow',
                             scope='private') -> ChatSession:
        """新建 ChatSession，如果未提供 session_id 则生成 UUID

        注意：skills_ids、skills_file_urls、bm_docsets 不再写入 ChatSession，
        统一由 SessionFunction 存储（见 _save_session_function）。
        model 字段存储在 ChatSession 上，记录用户选用的 LLM 模型。
        agent 字段：单 worker 为 worker name，多 worker / 无 worker 为
        ``settings.AGNO_WORKFLOW_ID``（即 ``'orchestrationworkflow'``）。
        默认值 ``None`` 表示调用方未指定，此时回退到 ``settings.AGNO_WORKFLOW_ID``，
        与 ``_default_agent_info`` 返回的 ``agent_name`` 保持一致。
        session_type 字段：基于 agent_url 路径推断（agent/team/workflow）。
        """
        group = Group.objects.get(name=group_name)
        if not session_id:
            session_id = str(uuid.uuid4())
        if not agent:
            agent = settings.AGNO_WORKFLOW_ID
        # 锚定 agno_user_id：会话级别的发往 Agno user_id，与 scope 解耦。
        # 见 OpenSpec 变更 project-scope-shared-user-id。
        agno_user_id = session_commons.build_agno_user_id_for_new_session(
            group_name, self.user_email)
        return ChatSession.objects.create(
            user_id=self.user_id,
            group=group,
            session_id=session_id,
            agno_user_id=agno_user_id,
            first_message=first_message,
            title=first_message[:20] if first_message else '',
            task_type=task_type or '',
            model=model or '',
            agent=agent,
            session_type=session_type,
            status='running',
            scope=scope,
        )

    @database_sync_to_async
    def _get_chat_session(self, session_id: str) -> ChatSession:
        """获取 ChatSession"""
        try:
            return ChatSession.objects.get(session_id=session_id)
        except ChatSession.DoesNotExist:
            raise Http404(f"Session {session_id} not found")
            
    async def _try_join_session_group(self, session_id: str = None):
        """reconnect 时若 自动加入 session channel group。"""
        if not session_id:
            return
        try:
            group_name = f"{self.GROUP_PREFIX}_session_{session_id}"
            await self.channel_layer.group_add(group_name, self.channel_name)
            self._joined_session_groups.add(group_name)
            logger.info(f"[WS] 加入 session group: {group_name}")
        except Exception as exc:
            logger.debug(f"[WS] 加入 session group 跳过: session_id={session_id}, error={exc}")

    @database_sync_to_async
    def _fetch_context_messages(self, session_id: str, run_id: str) -> list[dict]:
        """获取指定 session/run 的未删除 context messages。"""
        qs = SessionContextMessage.objects.filter(
            session_id=session_id, run_id=run_id,
            deleted=False, status=SessionContextMessage.STATUS_PENDING
        ).order_by('-id')
        data = SessionContextMessageSerializer(qs, many=True).data
        return data

    async def _push_context_messages(self, msg: dict):
        """reconnect 时推送当前 session 的 context messages 给前端。"""
        session_id = (msg.get("session_id") or "").split(":")[0]
        run_id = (msg.get("run_id") or "").strip()
        if not session_id:
            return
        try:
            messages = await self._fetch_context_messages(session_id, run_id)
            if messages:
                await self.send(json.dumps({
                    "event": "ContextMessageList",
                    "session_id": session_id,
                    'run_id': run_id,
                    "messages": messages,
                }, ensure_ascii=False))
        except Exception as exc:
            logger.warning(f"[WS][ContextMessage] 推送失败: session_id={session_id}, error={exc}")

    @database_sync_to_async
    def _get_hitl_pause_ctx_from_cache(self, session_id: str) -> dict:
        """从 Redis cache 读取 HITL 暂停上下文。"""
        from django.core.cache import cache
        return cache.get(f'hitl_pause_ctx:{session_id}') or {}

    async def _push_hitl_state_if_paused(self, msg: dict):
        """reconnect 时，若 session 当前处于 HITL 暂停状态，主动推送 HILRequired 给客户端。

        参考 ``bots.handlers.hitl_resume.resolve_resume_path`` 的读取模式，从 Redis cache 读取已持久化的
        HITL 暂停上下文。避免依赖 Agno /resume SSE 端点重放 StepExecutorPaused 事件
        （paused 状态下 Agno event buffer 可能已清空）。
        """
        session_id = (msg.get("session_id") or "").split(":")[0]
        if not session_id:
            logger.info("[Agno][HIL] push_hitl skip: session_id 为空")
            return

        try:
            hitl_ctx = await self._get_hitl_pause_ctx_from_cache(session_id)
        except Exception as exc:
            logger.warning("[Agno][HIL] push_hitl skip: 读缓存失败 session=%s: %s", session_id, exc)
            return

        if not hitl_ctx:
            logger.info("[Agno][HIL] push_hitl skip: 缓存为空 session=%s（重启后未恢复或首次暂停尚未落缓存）", session_id)
            return

        step_requirements = hitl_ctx.get("step_requirements") or []
        if not step_requirements:
            logger.info(
                "[Agno][HIL] push_hitl skip: 缓存存在但缺 step_requirements session=%s keys=%s "
                "（可能 SSE-detector 只写了 pause_run_id，尚未经过 fetch 补全）",
                session_id, sorted(hitl_ctx.keys()),
            )
            return

        run_id = hitl_ctx.get("pause_run_id") or ""
        workflow_id = hitl_ctx.get("pause_workflow_id") or ""

        await self.send(json.dumps({
            "event": "HILRequired",
            "run_id": run_id,
            "session_id": session_id,
            "step_requirements": step_requirements,
            "hitl_id": hitl_ctx.get("hitl_id") or "",
            "agno_workflow_id": workflow_id,
            "agno_user_id": hitl_ctx.get("pause_user_id") or "",
        }, ensure_ascii=False))

        # 加入 HIL channel group，确保后续 continue-workflow 广播能到达此连接
        hil_group = f"{HIL_GROUP_PREFIX}_{session_id}"
        if hil_group not in self._joined_hil_groups:
            try:
                await self.channel_layer.group_add(hil_group, self.channel_name)
                self._joined_hil_groups.add(hil_group)
            except Exception as exc:
                logger.error(f"[Agno][HIL] push_hitl group_add 失败: {exc}")

        logger.info(
            "[Agno][HIL] reconnect 主动推送 HILRequired session=%s run=%s hitl_id=%r step_reqs=%d",
            session_id, run_id, hitl_ctx.get("hitl_id"), len(step_requirements),
        )

    @database_sync_to_async
    def _resolve_agno_user_id(self, session_id: str) -> str:
        """反查 ``ChatSession.agno_user_id`` 作为发往 Agno 的 user_id 锚点。

        见 ``session_commons.get_agno_user_id_for_session`` 的兜底/自愈语义。
        当 session_id 为空或 ChatSession 不存在时，回退到当前连接用户。
        """
        return session_commons.get_agno_user_id_for_session(
            session_id,
            fallback_group=self.group_name_from_url,
            fallback_email=self.user_email,
        )

    async def _resolve_pause_user_id(self, session_id: str) -> str:
        """读取 HITL 暂停上下文中的 ``pause_user_id``（Agno 端 run owner）。

        ``pause_user_id`` 由 ``_handle_fetch_hil_requirements`` 从 Agno GET 响应的
        ``run_dict.user_id`` 提取并写入 Redis cache / last_activity.review，是 run
        owner 的权威来源。run owner 可能与会话创建者不同（如 Agno 端强制归属到
        固定用户），此时用创建者的 ``agno_user_id`` 调 continue 会 404。

        优先读 cache（不被 /activity 覆盖），回退 last_activity.review。两者都无
        返回空串，由调用方 fallback 到 ``_resolve_agno_user_id``。
        """
        if not session_id:
            return ''
        from django.core.cache import cache
        try:
            hitl_ctx = await database_sync_to_async(cache.get)(
                f'hitl_pause_ctx:{session_id}') or {}
        except Exception:
            hitl_ctx = {}
        pause_user_id = (hitl_ctx.get('pause_user_id') or '').strip()
        if pause_user_id:
            return pause_user_id
        # 回退 last_activity.review（可能被 /activity 覆盖，但 cache 未命中时值得一试）
        return await self._read_review_pause_user_id(session_id)

    @database_sync_to_async
    def _read_review_pause_user_id(self, session_id: str) -> str:
        """从 last_activity.review 读取 pause_user_id（cache 未命中时的回退）。"""
        try:
            cs = ChatSession.objects.filter(
                session_id=session_id).values('last_activity').first()
            if cs:
                review = (cs.get('last_activity') or {}).get('review') or {}
                return (review.get('pause_user_id') or '').strip()
        except Exception:
            pass
        return ''

    @database_sync_to_async
    def _update_chat_session_model(self, session: ChatSession, model: str):
        """更新 ChatSession 的 model 字段"""
        session.model = model
        session.save(update_fields=['model', 'updated_at'])

    @database_sync_to_async
    def _save_session_function(self, session_id: str, run_id: str, 
                               skills_ids: list = None, 
                               skills_file_urls: list = None,
                               bm_docsets: list = None,
                               files: list = None,
                               digital_workers: list = None,
                               expert_team_snapshot: dict = None,
                               post_hook: dict = None) -> SessionFunction:
        """将本轮对话保存为一条 SessionFunction。

        变更（project-scope-shared-user-id）：每一轮对话都创建一条记录，无论
        skills/docsets/files/digital_workers 是否为空。created_by 写入本轮发起人，
        以便在多人协作的项目会话中按 created_by 还原“每一轮的发起者”。
        """
        if not session_id:
            return None
        # files 格式兼容，将 type 字段替换为 file_type
        if files and isinstance(files, list):
            for f in files:
                if isinstance(f, dict) and "type" in f and "file_type" not in f:
                    f["file_type"] = f.pop("type")
                    
        session_function = SessionFunction.objects.create(
            session_id=session_id,
            run_id=run_id or '',
            skills_ids=skills_ids or [],
            skills_file_urls=skills_file_urls or [],
            bm_docsets=bm_docsets or [],
            files=files or [],
            digital_workers=digital_workers or [],
            expert_team_snapshot=expert_team_snapshot or [],
            post_hook=post_hook or {},
            created_by_id=self.user_id,
        )
        logger.info(f"[Agno][WS] 已保存 SessionFunction: id={session_function.id}, "
                    f"session_id={session_id}, run_id={run_id}, "
                    f"created_by_id={self.user_id}")

        # 创建/更新 SessionDigitalWorker 记录（用于最近召唤排序）
        if digital_workers:
            worker_names = [w.get('name') for w in digital_workers if isinstance(w, dict) and w.get('name')]
            if worker_names:
                existing_workers = DigitalWorker.objects.filter(name__in=worker_names, is_active=True)
                for worker in existing_workers:
                    obj, created = SessionDigitalWorker.objects.get_or_create(
                        digital_worker=worker,
                        created_by_id=self.user_id,
                    )
                    if not created:
                        obj.save()  # 触发 auto_now 刷新 updated_at
                logger.info(f"[Agno][WS] 已更新 SessionDigitalWorker: {worker_names}")

        return session_function.id

    @database_sync_to_async
    def _update_session_function_run_id(self, function_id: int, run_id: str) -> None:
        """将 run_id 批量回填到指定的 SessionFunction 记录中"""
        if not function_id or not run_id:
            return
        SessionFunction.objects.filter(id=function_id).update(run_id=run_id)
        logger.info(f"[Agno][WS] 已将 run_id={run_id} 更新到 SessionFunction id={function_id}")

    @database_sync_to_async
    def _update_session_status_cancelled(self, session_id: str):
        """取消时将 ChatSession.status 置为 cancelled，同时写入 end_at。

        若原状态为 review，主动取消需同步更新 IM 卡片状态为已处理。
        """
        base_sid = session_id.split(':')[0] if ':' in session_id else session_id
        # was_review = ChatSession.objects.filter(
        #     session_id=base_sid, status='review').exists()
        ChatSession.objects.filter(session_id=session_id,
            status__in=['running', 'review']
        ).update(status='cancelled', end_at=timezone.now())
    @database_sync_to_async
    def _save_user_access_token_if_not_exists(self):
        """在 start-workflow 时，若用户尚无 Token 记录则创建（已有则跳过）"""
        try:
            from api.models import UserAccessToken
            from datetime import timedelta
            
            user = self.scope.get("user")
            if not user or not user.is_authenticated:
                return
            
            # 已有记录则跳过，不更新
            if UserAccessToken.objects.filter(user=user).exists():
                return
            
            # 从 WebSocket scope headers 中提取 ACCESS_TOKEN
            headers_dict = dict(self.scope.get("headers", []))
            cookie_header = headers_dict.get(b'cookie', b'').decode('utf-8')
            access_token = None
            for cookie in cookie_header.split(';'):
                if '=' in cookie:
                    k, v = cookie.strip().split('=', 1)
                    if k == 'ACCESS_TOKEN':
                        access_token = v
                        break
            
            if not access_token:
                return
            
            # 只创建，不更新
            UserAccessToken.objects.create(
                user=user,
                token=access_token,
                expires_at=timezone.now() + timedelta(seconds=settings.SESSION_COOKIE_AGE),
            )
            logger.debug(f"[WS] Created access token for user: {user.username}")
        except Exception as e:
            logger.warning(f"[WS] Failed to save access token: {e}")

    @database_sync_to_async
    def _get_digital_worker(self, worker_name: str) -> DigitalWorker | None:
        """根据 name 获取 DigitalWorker 记录"""
        try:
            return DigitalWorker.objects.get(name=worker_name, is_active=True)
        except DigitalWorker.DoesNotExist:
            return None

    @database_sync_to_async
    def _get_user_dw_mode(self, user) -> bool:
        """查询用户的 dw_mode 配置，若无记录则视为默认开启（True）。"""
        try:
            setting = UserSettings.objects.filter(user=user).first()
            if setting is None:
                return False  # 无记录，默认不开启直连
            return setting.ango_direct_mode
        except Exception:
            return False  # 异常时默认不开启
        

    async def _detect_single_worker(
        self,
        digital_workers: list = None,
        session_id: str = None,
        user=None,
    ) -> tuple[DigitalWorker | None, str, str]:
        """
        检测是否为单 Digital Worker 模式。

        两种入口：
          - start-workflow: 传入 digital_workers 列表，len==1 且用户 dw_mode=True 时查询 DB
          - reconnect:      传入 session_id，从已有 ChatSession.agent 反查

        Returns:
            (worker, agent_type, agent_name)
            - 单 worker: (DigitalWorker, "agent"|"team"|"workflow", worker.name)
            - 非单 worker: (None, "workflow", settings.AGNO_WORKFLOW_ID)
        """
        # 非单 worker 的默认返回值。agent_name 与 ``_default_agent_info`` 返回的
        # agent_name 保持一致（``settings.AGNO_WORKFLOW_ID``，即
        # ``'orchestrationworkflow'``），作为 ChatSession.agent 的统一哨兵值。
        _default = (None, "workflow", settings.AGNO_WORKFLOW_ID)

        # ── 方式一：start-workflow，digital_workers 列表长度为 1 ──────────────
        if digital_workers and isinstance(digital_workers, list) and len(digital_workers) == 1:

            # 检查用户 dw_mode 配置
            if user:
                dw_mode = await self._get_user_dw_mode(user)
                if not dw_mode:
                    logger.info(f"[Agno] 用户 {user.username} 的 dw_mode=False，走编排模式")
                    return _default

            dw = digital_workers[0]
            worker_name = dw.get('name') if isinstance(dw, dict) else str(dw)
            if not worker_name:
                return _default
            worker = await self._get_digital_worker(worker_name)
            if not worker or not worker.agent_url:
                return _default
            agent_type = infer_agent_type(worker.agent_url)
            logger.info(f"[Agno] 单 worker 检测(start): name={worker.name}, type={agent_type}")
            return worker, agent_type, worker.name

        # ── 方式二：reconnect，从已有 ChatSession 反查 ────────────────────────
        if session_id:
            base_sid = session_id.split(':')[0] if ':' in session_id else session_id
            try:
                session = await self._get_chat_session(base_sid)
                if session and session.agent and session.agent != settings.AGNO_WORKFLOW_ID:
                    worker = await self._get_digital_worker(session.agent)
                    if worker and worker.agent_url:
                        agent_type = infer_agent_type(worker.agent_url)
                        logger.info(f"[Agno] 单 worker 检测(reconnect): name={worker.name}, type={agent_type}")
                        return worker, agent_type, worker.name
            except Exception as exc:
                logger.warning(f"[Agno] reconnect 查询 ChatSession 失败: {exc}")

        return _default

    # ─────────────────────────────────────────────────────────────────────────
    # Cancel Run 处理
    # ─────────────────────────────────────────────────────────────────────────

    async def _cancel_run(self, msg: dict):
        """取消正在运行的 run（orchestration / 单 worker 均支持）。

        编排路径在取消成功后，会向项目组的
        ``CustomEvent`` / ``custom_event='RunCancelled'`` 消息（通过
        ``send_data`` handler 透传给所有连接），让同组的多个 WebSocket
        连接（包括协作观察者）实时同步取消事实。
        单 worker 路径不广播，保持仅向发起方回写 ACK 的原行为。
        """
        run_id = msg.get("run_id")
        session_id = msg.get("session_id", "")

        if not run_id:
            await self.send(json.dumps({"event": "error", "content": "缺少必要参数: run_id"}, ensure_ascii=False))
            return

        # 构建 cancel URL（单 worker 优先，否则默认 orchestration workflow）
        cancel_url = None
        # is_single_worker 与 cancel_url 来源严格绑定：
        #   - 真：cancel_url 来自 DigitalWorker.agent_url（即单 worker 路径）
        #   - 假：cancel_url 走 settings.AGNO_BASE_URL 默认路径（即编排）
        # 这样判定不依赖 ChatSession.agent 取值约定（数据库实际值包括
        # None / 'orchestrationworkflow' / 具体 worker name 等多种），
        # 直接以"能不能查到对应 DigitalWorker"作为单 worker 的唯一依据。
        is_single_worker = False
        if session_id:
            base_sid = session_id.split(':')[0] if ':' in session_id else session_id
            try:
                cs = await self._get_chat_session(base_sid)
                if cs and cs.agent and cs.agent != settings.AGNO_WORKFLOW_ID:
                    dw = await self._get_digital_worker(cs.agent)
                    if dw and dw.agent_url:
                        cancel_url = f"{dw.agent_url.rstrip('/')}/runs/{run_id}/cancel"
                        is_single_worker = True
            except Exception as exc:
                logger.warning(f"[Agno][Cancel] 查询 session 失败，回退默认: {exc}")

        if not cancel_url:
            _default_resource_id = settings.AGNO_TEAM_ID if settings.AGNO_MODE == "teams" else settings.AGNO_WORKFLOW_ID
            cancel_url = f"{settings.AGNO_BASE_URL}/{settings.AGNO_MODE}/{_default_resource_id}/runs/{run_id}/cancel"

        # 附加 session_id 供 nginx upstream_hash_by 路由到同一 Pod
        cancel_url = _append_session_id(cancel_url, session_id)

        # 调用 agno 通信层
        agno_user_id = f"{self.group_name_from_url}_{self.user_email}"
        user = await self.get_user()
        agno_user_display_name = user.last_name if user else '测试用户'
        cancel_url = f"{cancel_url}&user_id={agno_user_id}&user_display_name={agno_user_display_name}"
        result = await agno_cancel_run(cancel_url)

        if result["ok"]:
            # 将 ChatSession 状态置为 cancelled
            # if session_id:
            #     await self._update_session_status_cancelled(session_id)

            # 编排路径取消成功 → 直接通过 channel_layer.group_send 向项目组广播
            # CustomEvent / RunCancelled。payload 字段与 Agno workflow 透传的
            # CustomEvent 形态一致，前端可复用既有解析分支。
            if (not is_single_worker) and session_id and self.group_name_from_url:
                try:
                    await self.channel_layer.group_send(
                        f"{self.GROUP_PREFIX}_session_{session_id}",
                        {
                            "type": "send_data",
                            "message": {
                                "created_at": int(time.time()),
                                "user_id": agno_user_id,
                                "user_display_name": agno_user_display_name,
                                "event": "CustomEvent",
                                "workflow_id": "orchestrationworkflow",
                                "workflow_name": "OrchestrationWorkflow",
                                "session_id": session_id,
                                "run_id": run_id,
                                "nested_depth": 0,
                                "custom_event": "RunCancelled",
                            },
                        },
                    )
                except Exception as exc:
                    logger.warning(
                        f"[Agno][Cancel] 广播 RunCancelled CustomEvent 失败: "
                        f"session_id={session_id}, run_id={run_id}, err={exc}"
                    )

            # await self.send(json.dumps({"event": "RunCancelled", "content": result["result"]}, ensure_ascii=False))
            logger.info(f"[Agno][Cancel] 成功取消 run_id={run_id}, session_id={session_id}")
        else:
            await self.send(json.dumps({"event": "CancelError", "content": result["error"]}, ensure_ascii=False))


    # ─────────────────────────────────────────────────────────────────────────
    # 核心：Agno 交互主流程（分阶段）
    # ─────────────────────────────────────────────────────────────────────────
    async def _forward_to_agno(self, msg: dict):
        """
        Agno 交互入口。支持 start-workflow / reconnect 两种 action。
        编排方法：构造消息 → 检测单 worker → 准备 session → 路由到对应分支。
        """
        try:
            action, agno_msg = await self._build_agno_message(msg)
        except Exception as exc:  # noqa: BLE001 - WS 侧必须给客户端一个明确失败
            # 其它失败如实上报（带堆栈与本轮 action），不冒充团队校验失败
            logger.error('[Agno][WS] 消息构造失败 action=%s',
                         msg.get("action"), exc_info=True)
            await self.send(json.dumps(
                {"event": "error", "content": f"服务端处理失败: {exc}"},
                ensure_ascii=False))
            return
        logger.info(f"[Agno] _forward_to_agno action={action}")

        worker_info = await self._detect_worker_mode(action, msg, agno_msg)

        chat_session, session_function_id = await self._prepare_session(
            action, msg, agno_msg, worker_info)

        # Redmine 工单 URL 静默捕获（仅 start-workflow 普通对话，不阻塞 Agno 转发）。
        # continue-workflow（HITL 提交）/ reconnect 不触发。
        if action == "start-workflow" and chat_session:
            await self._capture_redmine_ticket(chat_session, agno_msg)
            await self._try_join_session_group(session_id=chat_session.session_id)
            
            # l3_config：从已捕获的 ticket 取 redmine_id，有才传
            _issue_id = await database_sync_to_async(
                lambda: chat_session.redmine_tickets.values_list('issue_id', flat=True).first()
            )()
            if _issue_id:
                from dataclasses import asdict
                from agent.services.agno_trigger_service import L3Config
                _l3 = L3Config(
                    group_name=self.group_name_from_url,
                    redmine_id=str(_issue_id),
                    trigger_type='manual',
                    session_id=chat_session.session_id
                )
                _ss = agno_msg.get('session_state')
                if isinstance(_ss, dict):
                    _ss['l3_config'] = asdict(_l3)
                    
        await self._route_to_agno(
            action, msg, agno_msg, worker_info, (chat_session, session_function_id))

    async def _capture_redmine_ticket(self, chat_session, agno_msg: dict):
        """从本轮用户消息中静默捕获 Redmine 工单，新建则派发异步 enrichment。

        捕获顺序（优先级从高到低）：
        1. ``ChatSession.redmine_issue_id``（用户显式提交的裸单号）提升为 ``source='user'``；
        2. URL 捕获（完整 Redmine issue URL）；
        3. 隐式单号捕获（"单子12345"、"#12345"），排除本轮 user + URL 已覆盖的 issue_id。

        任何异常仅记录日志，绝不影响后续 Agno 转发。捕获相关 ORM 经
        ``database_sync_to_async`` 脱离事件循环。
        """
        user_text = agno_msg.get('message') or ''
        if not user_text:
            return
        try:
            from agent.utils.redmine_capture import (
                capture_ticket_for_session,
                capture_implicit_tickets_for_session,
                capture_user_issue_id_for_session,
                extract_redmine_urls,
            )
            # 1. redmine_issue_id 提升（最前）：用户显式提交的单号优先于 URL/隐式解析，
            #    入库为 source='user'，enrich 成功后在选票中享受最高优先级。
            #    普通 WebSocket 对话创建的 session 该字段恒为 None，此处自然 no-op。
            user_created, user_ticket_id = await database_sync_to_async(
                capture_user_issue_id_for_session)(chat_session)
            if user_created and user_ticket_id:
                from agent.tasks import enrich_session_redmine_ticket
                enrich_session_redmine_ticket.delay(user_ticket_id)
            # 2. URL 捕获
            created, ticket_id = await database_sync_to_async(capture_ticket_for_session)(
                chat_session, user_text)
            if created and ticket_id:
                from agent.tasks import enrich_session_redmine_ticket
                enrich_session_redmine_ticket.delay(ticket_id)
            # 3. 隐式捕获：排除本轮 user + URL 已覆盖的 issue_id
            user_issue_ids = (
                [str(chat_session.redmine_issue_id)]
                if chat_session.redmine_issue_id else [])
            url_issue_ids = [u['issue_id'] for u in extract_redmine_urls(user_text)]
            exclude_ids = list(set(user_issue_ids + url_issue_ids))
            implicit_ids = await database_sync_to_async(capture_implicit_tickets_for_session)(
                chat_session, user_text, exclude_ids)
            if implicit_ids:
                from agent.tasks import enrich_session_redmine_ticket
                for tid in implicit_ids:
                    enrich_session_redmine_ticket.delay(tid)
        except Exception as exc:
            logger.warning(
                f"[Agno][RedmineCapture] 捕获失败 session={getattr(chat_session, 'session_id', None)}: {exc}"
            )

    async def _build_agno_message(self, msg: dict) -> tuple:
        """阶段 1：根据 action 构造发往 Agno 的消息体。返回 (action, agno_msg)。
        注意：workflow_id 不在此处设置，由 _route_to_agno 根据 agent_url 动态解析。
        """
        action = msg.get("action")

        if action == "start-workflow":
            task_description = msg.get("task_description") or ""
            model = msg.get("model", "") or settings.DEFAULT_LLM_MODEL
            session_id = msg.get("session_id", None)

            agno_msg: dict = {
                "action":      "start-workflow",
                "message":     task_description,
                "model":       model,
                "session_state": {"trigger": "manual"}
            }
            # user_id：首选反查 ChatSession.agno_user_id（已存在时）；
            # 不存在则按"创建人"预拼装（首创路径，_create_chat_session 会用同一规则
            # 将该值持久化到 ChatSession.agno_user_id，保证两边一致）。
            agno_msg["user_id"] = await self._resolve_agno_user_id(session_id or "")
            # session_state 先放 trigger 标记，完整的 session_state（含 session_data）
            # 延迟到 _prepare_session 中 save_session_function 之后再构建。
            agno_msg["session_state"] = agno_msg.get("session_state") or {}
            agno_msg["session_state"]["trigger"] = "manual"
            # 专家团：解析/校验失败抛 ExpertTeamError（由调用方归因并回 WS error）。
            # 载荷暂存私有键，_prepare_session 取走后弹掉，不会外发；团队成员不拆进
            # digital_workers，最终经 session_state.session_data.expert_teams 下发。
            if normalize_team_ids(msg.get("expert_team")):
                agno_msg["_expert_teams"] = await database_sync_to_async(
                    resolve_expert_teams)(
                    msg.get("expert_team"), await self.get_user())
            if session_id:
                agno_msg["session_id"] = session_id
            # print(agno_msg)
        elif action == "reconnect":
            agno_msg = dict(msg)

            # reconnect 必须携带 workflow_id，前端可能未传——需从 ChatSession 反查补全
            if not agno_msg.get("workflow_id"):
                _reconnect_sid = (agno_msg.get("session_id") or "").split(":")[0]
                if _reconnect_sid:
                    try:
                        _rc_session = await self._get_chat_session(_reconnect_sid)
                        if _rc_session and _rc_session.agent:
                            _rc_worker = await self._get_digital_worker(_rc_session.agent)
                            if _rc_worker and _rc_worker.agent_url:
                                _, _rc_resource_id = parse_agent_url_for_ws(_rc_worker.agent_url)
                                if _rc_resource_id:
                                    agno_msg["workflow_id"] = _rc_resource_id
                                    logger.info(f"[Agno] reconnect 补全 workflow_id={_rc_resource_id}")
                    except Exception as exc:
                        logger.warning(f"[Agno] reconnect 补全 workflow_id 失败: {exc}")

            # # user_id：按 session_id 反查 ChatSession.agno_user_id 锚点
            # _reconnect_sid = (agno_msg.get("session_id") or "").split(":")[0]
            # agno_msg["user_id"] = await self._resolve_agno_user_id(_reconnect_sid)
            # agno_msg["session_state"] = session_commons.build_agno_session_state(
            #     self.group_name_from_url, self.user_email,
            #     extra=agno_msg.get("session_state"),
            # )

            # 清理 session_id 的 :XX 后缀
            _raw_sid = agno_msg.get("session_id", "")
            if ":" in _raw_sid:
                agno_msg["session_id"] = _raw_sid.split(":")[0]
        else:
            agno_msg = msg

        # start-workflow：确保用户的 ACCESS_TOKEN 已存储
        if action == "start-workflow":
            await self._save_user_access_token_if_not_exists()

        return action, agno_msg

    def _default_agent_info(self) -> tuple:
        """返回默认 agent 信息（来自 settings 配置）: (agent_url, agent_type, agent_name)。"""
        mode = settings.AGNO_MODE  # "workflows" | "teams"
        base_url = settings.AGNO_BASE_URL.rstrip('/')
        resource_id = settings.AGNO_TEAM_ID if mode == "teams" else settings.AGNO_WORKFLOW_ID
        agent_url = f"{base_url}/{mode}/{resource_id}"
        agent_type = "team" if mode == "teams" else "workflow"
        agent_name = resource_id
        return agent_url, agent_type, agent_name

    async def _detect_worker_mode(self, action: str, msg: dict, agno_msg: dict) -> tuple:
        """阶段 2：检测连接目标。返回 (agent_url, agent_type, agent_name)。
        统一路径：无论单 worker 还是默认模式，都返回 agent_url，后续统一走直连。
        """
        if action == "start-workflow":
            # 指定专家团时强制走主编排：团队成员展开不参与单员工直连判定
            if normalize_team_ids(msg.get("expert_team")):
                return self._default_agent_info()
            # 有 session_id 时优先沿用已有 Session 的 worker（通过 session_id 反查）
            result = await self._resolve_worker(
                digital_workers=msg.get("digital_workers", []),
                session_id=msg.get("session_id"),
                user=self.scope.get('user'))
        elif action == "reconnect":
            result = await self._resolve_worker(session_id=msg.get("session_id", ""))
        else:
            result = self._default_agent_info()
        return result

    async def _resolve_worker(self, digital_workers: list = None,
                              session_id: str = None, user=None) -> tuple:
        """检测单 worker 并返回 (agent_url, agent_type, agent_name)，无则回退默认配置。"""
        worker, agent_type, agent_name = await self._detect_single_worker(
            digital_workers=digital_workers, session_id=session_id, user=user)
        if worker and worker.agent_url:
            return worker.agent_url, agent_type, agent_name
        return self._default_agent_info()

    async def _prepare_session(self, action: str, msg: dict, agno_msg: dict,
                               worker_info: tuple) -> tuple:
        """阶段 3：创建/获取 Session、保存 SessionFunction。返回 (chat_session, session_function_id)。"""
        chat_session = None
        session_function_id = None
        # 专家团载荷在校验阶段暂存在私有键，这里取出并弹掉（不外发）
        expert_team_snapshot = agno_msg.pop("_expert_teams", None) or []

        if action != "start-workflow":
            return chat_session, session_function_id

        _agent_url, _agent_type, _agent_name = worker_info
        skills_id = msg.get("skills_id", [])
        bm_docsets = msg.get("bm_docsets", [])
        task_type = msg.get("task_type", "")
        files = msg.get("files", [])
        digital_workers = msg.get("digital_workers", [])
        post_hook = msg.get("post_hook") or {}
        model = msg.get("model", "") or settings.DEFAULT_LLM_MODEL
        session_id = msg.get("session_id", None)
        session_scope = msg.get("scope", "private")

        # skills 处理
        skill_file_urls = []
        if skills_id and isinstance(skills_id, list):
            request_adapter = WebSocketRequestAdapter(self.scope)
            skill_file_urls = await _process_skills(
                request_adapter, skills_id, expire_hours=24, group_name=self.group_name_from_url)

        # 创建或获取 ChatSession
        if not session_id:
            session_id = str(uuid.uuid4())
            try:
                chat_session = await self._create_chat_session(
                    self.group_name_from_url,
                    agno_msg["message"],
                    task_type=task_type,
                    session_id=session_id,
                    model=model,
                    agent=_agent_name,
                    session_type=_agent_type,
                    scope=session_scope,
                )
                logger.info(f"[Agno] 新建 ChatSession: id={chat_session.id}, session_id={session_id}, agent={_agent_name}, type={_agent_type}")
            except Exception as exc:
                logger.warning(f"[Agno] 新建 ChatSession 失败: {exc}")
        else:
            original_session_id = session_id.split(':')[0] if ':' in session_id else session_id
            try:
                chat_session = await self._get_chat_session(original_session_id)
                if chat_session and model:
                    await self._update_chat_session_model(chat_session, model)
            except Http404:
                logger.warning(f"[Agno] Session {original_session_id} 不存在，重新创建")
                try:
                    chat_session = await self._create_chat_session(
                        self.group_name_from_url,
                        agno_msg["message"],
                        task_type=task_type,
                        session_id=original_session_id,
                        model=model,
                        agent=_agent_name,
                        session_type=_agent_type,
                        scope=session_scope,
                    )
                    session_id = original_session_id
                    logger.info(f"[Agno] 重建 ChatSession: id={chat_session.id}, session_id={original_session_id}, agent={_agent_name}, type={_agent_type}")
                except Exception as create_exc:
                    logger.warning(f"[Agno] 重建 ChatSession 失败: {create_exc}")
            except Exception as exc:
                logger.warning(f"[Agno] 获取/更新 ChatSession 失败: {exc}")

        # 保存 SessionFunction
        if chat_session:
            session_function_id = await self._save_session_function(
                session_id=chat_session.session_id,
                run_id="",
                skills_ids=skills_id,
                skills_file_urls=skill_file_urls,
                bm_docsets=bm_docsets,
                files=files,
                digital_workers=digital_workers,
                expert_team_snapshot=expert_team_snapshot,
                post_hook=post_hook,
            )

        # 发给 Agno 的 session_id 使用纯 UUID，不带 :XX 后缀
        if chat_session:
            agno_msg["session_id"] = chat_session.session_id
            logger.info(f"[Agno] 最终 session_id: {chat_session.session_id}")

        # session_state 完整构建：必须在 save_session_function 之后，
        # 保证 get_session_data 能读到本轮 SessionFunction。
        if action == "start-workflow":
            _sid = chat_session.session_id if chat_session else ''
            agno_msg["session_state"] = await database_sync_to_async(
                session_commons.build_agno_session_state)(
                self.group_name_from_url, self.user_email,
                user_name=self.user_display_name,
                extra=agno_msg.get("session_state"),
                session_id=_sid,
            )

        return chat_session, session_function_id

    async def _route_to_agno(self, action: str, msg: dict, agno_msg: dict,
                             worker_info: tuple, session_info: tuple):
        """阶段 4：统一路由——根据 agent_type 决定走 SSE 还是 WS。"""
        agent_url, agent_type, agent_name = worker_info
        chat_session, session_function_id = session_info

        if action not in ("start-workflow", "reconnect"):
            await self.send(json.dumps(
                {"event": "error", "content": f"未知的 action: {action}"},
                ensure_ascii=False
            ))
            return

        agent_url = agent_url.rstrip('/')
        logger.info(f"[Agno] 路由: agent={agent_name}, type={agent_type}, url={agent_url}")

        if action == "reconnect":  
            await self._handle_resume(msg, agno_msg, agent_url, session_function_id)
            return

        # action == "start-workflow"
        if agent_type in ("agent", "team"):
            # agent/team SSE（background=True 支持 resume 断线恢复）
            await self._stream_sse_run(agent_url, agno_msg,
                                       session_function_id=session_function_id,
                                       background=True)
        else:
            # workflow SSE 模式（background=True 使任务在服务端后台运行）
            await self._stream_sse_run(
                agent_url, agno_msg,
                session_function_id=session_function_id,
                background=True,
            )

    async def _consume_agno_stream(self, agno_iter,
                                    session_function_id=None, terminal_events=None,
                                    agno_msg=None):
        """
        消费 agno async generator（SSE 或 WS），统一处理：
        - 转发普通事件到前端
        - 提取 run_id 回填
        - 追踪 event_index（供 resume 使用）
        - 处理心跳 / 错误 / 终态
        """
        if terminal_events is None:
            terminal_events = TERMINAL_EVENTS
        _run_id_extracted = False
        # 跟踪当前 stream 的 workflow_run_id / session_id（在事件中持续刷新）
        _workflow_run_id: str = ""
        _session_id: str = ""

        async for obj in agno_iter:
            # ── 心跳（仅 WS） ────────────────────────────────────────────
            if obj.get("_agno_keepalive"):
                await self.send(json.dumps({"event": "keep-alive"}, ensure_ascii=False))
                continue

            # ── 原始消息（WS 非 JSON 首条） ──────────────────────────────
            if "_agno_raw" in obj:
                await self.send(obj["_agno_raw"])
                continue

            # ── 错误事件 ─────────────────────────────────────────────────
            if obj.get("_agno_error"):
                await self.send(json.dumps(
                    {"event": obj.get("event", "RunError"), "content": obj.get("content", "")},
                    ensure_ascii=False
                ))
                return

            # ── 转发给前端 ───────────────────────────────────────────────
            try:
                await self.send(json.dumps(obj, ensure_ascii=False))
            except Exception as exc:
                logger.error(f"[Agno] 向前端发送失败: {exc}")
                break

            event_name = obj.get("event") or obj.get("type") or ""

            # ── 提取 run_id（首次出现） ──────────────────────────────────
            # 优先使用 workflow_run_id（Workflow 级别的 run_id，reconnect 需要用这个）
            # Agent 事件自带的 run_id 是 Agent 级别的，不能用于 workflow reconnect
            if not _run_id_extracted:
                _run_id = obj.get("workflow_run_id") or obj.get("run_id") or ""
                if _run_id:
                    _run_id_extracted = True
                    logger.info(f"[Agno] 提取到 run_id={_run_id} (来自 {'workflow_run_id' if obj.get('workflow_run_id') else 'run_id'})")
                    if session_function_id:
                        try:
                            await self._update_session_function_run_id(session_function_id, _run_id)
                        except Exception as exc:
                            logger.warning(f"[Agno] 回填 run_id 失败: {exc}")

            # ── 持续跟踪 workflow_run_id ─────────────────────────────────
            if obj.get("workflow_run_id"):
                _workflow_run_id = obj["workflow_run_id"]
            if obj.get("session_id"):
                _session_id = obj["session_id"]

            # ── 追踪 event_index（供 resume 使用） ────────────────────────
            if "event_index" in obj:
                self._last_event_index = obj["event_index"]

            # ── HIL：检测暂停事件 → 加入 session 级 channel group ────
            _hil_event_obj = None
            if event_name == "CustomEvent" and obj.get('custom_event'):
                event_name = obj['custom_event']
            if event_name in ("StepExecutorPaused", "RemoteAgentHITLRequest"):
                _hil_event_obj = obj
            elif event_name == "replay_events":
                payload = obj.get("payload")
                if isinstance(payload, list) and payload:
                    last_event = payload[-1]
                    if isinstance(last_event, dict) and last_event.get(
                        "event") in ("StepExecutorPaused", "RemoteAgentHITLRequest"):
                        _hil_event_obj = last_event

            if _hil_event_obj is not None:
                sid = _hil_event_obj.get("session_id") or _session_id
                group_name = f"{HIL_GROUP_PREFIX}_{sid}" if sid else None
                if sid and group_name not in self._joined_hil_groups:
                    try:
                        await self.channel_layer.group_add(group_name, self.channel_name)
                        self._joined_hil_groups.add(group_name)
                        logger.info(f"[Agno][HIL] 加入 group={group_name}")
                    except Exception as exc:
                        logger.error(f"[Agno][HIL] group_add 失败: {exc}", exc_info=True)

                # 从 SSE 流事件中提取并持久化 HITL 暂停上下文，供 bots 主持循环（resume_session_with_result）读取。
                # _handle_fetch_hil_requirements 会用 GET 轮询拿到更权威的值并覆盖写入。
                if sid:
                    hitl_id_from_evt = (
                        _hil_event_obj.get("hitl_id") or _hil_event_obj.get("hil_id") or ""
                    )
                    pause_run_id_from_evt = (
                        # 优先 workflow_run_id（顶层 workflow run）：子 agent 远程 HITL
                        # （RemoteAgentHITLRequest）事件体的 run_id 是子 agent 内部 run，GET
                        # 顶层 workflow runs 接口必 404。与 agno.py 同口径（实测 44e83ea4）。
                        _hil_event_obj.get("workflow_run_id")
                        or _hil_event_obj.get("run_id") or ""
                    )
                    pause_workflow_id_from_evt = _hil_event_obj.get("workflow_id") or ""
                    # user_feedback_schema / user_input_schema：子 agent 远程 HITL（A 分支）
                    # 事件体直接携带顶层 schema（选择题 options / 填空），事件体不带
                    # step_requirements 且暂停态 GET 顶层 run 也不返回（实测 7b93b2cc）。
                    # 渲染侧 A 分支读 review.user_feedback_schema 取选项，故必须落盘。
                    user_feedback_schema_from_evt = (
                        _hil_event_obj.get("user_feedback_schema")
                        or _hil_event_obj.get("userFeedbackSchema") or []
                    )
                    user_input_schema_from_evt = (
                        _hil_event_obj.get("user_input_schema")
                        or _hil_event_obj.get("userInputSchema") or []
                    )
                    # confirmation_requests / output_review_requests：仅 RemoteAgentHITLRequest
                    # （远程子 Agent）事件体直接携带；StepExecutorPaused（主 Agent 本地）事件体不直接带。
                    confirmation_reqs_from_evt = (
                        _hil_event_obj.get("confirmation_requests")
                        or _hil_event_obj.get("confirmationRequests") or []
                    )
                    output_review_reqs_from_evt = (
                        _hil_event_obj.get("output_review_requests")
                        or _hil_event_obj.get("outputReviewRequests") or []
                    )
                    if hitl_id_from_evt or pause_run_id_from_evt:
                        asyncio.create_task(database_sync_to_async(save_hil_pause_context)(
                            sid,
                            hitl_id=hitl_id_from_evt,
                            pause_run_id=pause_run_id_from_evt,
                            pause_workflow_id=pause_workflow_id_from_evt,
                            confirmation_requests=confirmation_reqs_from_evt or None,
                            output_review_requests=output_review_reqs_from_evt or None,
                            user_feedback_schema=user_feedback_schema_from_evt or None,
                            user_input_schema=user_input_schema_from_evt or None,
                        ))
                    else:
                        logger.warning(
                            f"[Agno][HIL] HITL event has no hitl_id/run_id "
                            f"(event={_hil_event_obj.get('event') or event_name!r}, session={sid})"
                        )

    # ─────────────────────────────────────────────────────────────────────────
    # HIL：fetch-hil-requirements action 处理（前端主动请求）
    # ─────────────────────────────────────────────────────────────────────────

    @database_sync_to_async
    def _get_session_last_activity_review(self, session_id: str) -> list:
        """读取 last_activity.review.step_requirements（/activity 回调写入，含执行器 run_id）。"""
        try:
            cs = ChatSession.objects.filter(session_id=session_id).values(
                "last_activity").first()
            if not cs:
                return []
            la = cs.get("last_activity") or {}
            review = la.get("review") or {}
            return review.get("step_requirements") or []
        except Exception:
            return []

    async def _handle_fetch_hil_requirements(self, msg: dict):
        """
        前端检测到 RunPaused 后主动调用此方法：
        轮询 Agno REST 获取完整 step_requirements，然后推送 HILRequired 给前端。
        """
        workflow_run_id = (msg.get("run_id") or "").strip()
        session_id = (msg.get("session_id") or "").strip()

        if not workflow_run_id or not session_id:
            await self.send(json.dumps(
                {"event": "HILError", "content": "缺少必要参数: run_id 或 session_id"},
                ensure_ascii=False
            ))
            return

        try:
            # 确定 Agno base_url 和 workflow_id（复用 _resolve_worker）
            agent_url, _, _ = await self._resolve_worker(session_id=session_id)
            base_url, workflow_id = self._parse_base_url_and_id(agent_url)
            logger.info(
                f"[Agno][HIL] fetch-hil-requirements 入参: "
                f"session_id={session_id!r} run_id={workflow_run_id!r} "
                f"base_url={base_url!r} workflow_id={workflow_id!r}"
            )

            # 轮询获取 step_requirements
            async with httpx.AsyncClient(timeout=30.0, headers=_build_headers()) as client:
                run_dict = await wait_for_paused_run(
                    client=client,
                    base_url=base_url,
                    workflow_id=workflow_id,
                    run_id=workflow_run_id,
                    session_id=session_id,
                )

            if run_dict is None:
                logger.warning("[Agno][HIL] 轮询超时，未获取到 step_requirements，尝试缓存回退")
                # 缓存回退：Django 重启后 Agno 连接可能瞬时不可用，
                # 但 Redis 里的 hitl_pause_ctx:{session_id} 通常仍在（TTL 7200s）。
                hitl_ctx = await self._get_hitl_pause_ctx_from_cache(session_id)
                cache_step_reqs = (hitl_ctx or {}).get("step_requirements") or []
                if not cache_step_reqs:
                    logger.warning(
                        "[Agno][HIL] 缓存回退失败：缓存为空或无 step_requirements session=%s keys=%s",
                        session_id, sorted((hitl_ctx or {}).keys()),
                    )
                    await self.send(json.dumps(
                        {"event": "HILError", "content": "获取暂停状态超时"},
                        ensure_ascii=False
                    ))
                    return

                # 用缓存值直接推 HILRequired（run_id/workflow_id/hitl_id/user_id 均取自缓存）
                canonical_run_id = hitl_ctx.get("pause_run_id") or workflow_run_id
                run_workflow_id = hitl_ctx.get("pause_workflow_id") or workflow_id
                hitl_id_from_run = hitl_ctx.get("hitl_id") or ""
                run_owner_user_id = hitl_ctx.get("pause_user_id") or ""
                logger.info(
                    f"[Agno][HIL] HILRequired(source=cache): "
                    f"run_id={canonical_run_id!r} workflow_id={run_workflow_id!r} "
                    f"hitl_id={hitl_id_from_run!r} step_reqs={len(cache_step_reqs)}"
                )
                await self.send(json.dumps({
                    "event": "HILRequired",
                    "run_id": canonical_run_id,
                    "session_id": session_id,
                    "step_requirements": cache_step_reqs,
                    "hitl_id": hitl_id_from_run,
                    "agno_workflow_id": run_workflow_id,
                    "agno_user_id": run_owner_user_id,
                }, ensure_ascii=False))
                return

            step_requirements = run_dict.get("step_requirements") or []
            if not step_requirements:
                logger.warning("[Agno][HIL] step_requirements 为空")
                await self.send(json.dumps(
                    {"event": "HILError", "content": "暂停状态中无可应答的字段"},
                    ensure_ascii=False
                ))
                return

            # 从 DB last_activity 读取（/activity 回调写入，含更完整的 step_requirements 结构）
            # 轮询最多 1.5s 等待回调到达
            db_run_id = ""
            db_step_reqs = []
            for _attempt in range(3):
                db_step_reqs = await self._get_session_last_activity_review(session_id)
                if db_step_reqs:
                    latest_req = db_step_reqs[-1] if isinstance(db_step_reqs[-1], dict) else {}
                    db_run_id = (latest_req.get("run_id") or "").strip()
                    if db_run_id:
                        break
                await asyncio.sleep(0.5)

            if db_run_id and db_step_reqs:
                step_requirements = db_step_reqs
                logger.info(f"[Agno][HIL] 使用 last_activity step_reqs")

            # URL 的 run_id 始终用 GET 响应的外层 run_id（保证为当前暂停轮次，不会取到 DB 中的旧值）
            outer_run_id = run_dict.get("run_id") or run_dict.get("workflow_run_id") or workflow_run_id
            canonical_run_id = outer_run_id

            hitl_id_from_run = run_dict.get("hitl_id") or run_dict.get("hil_id") or ""
            run_workflow_id = run_dict.get("workflow_id") or workflow_id

            run_owner_user_id = run_dict.get("user_id") or ""
            logger.info(
                f"[Agno][HIL] HILRequired: "
                f"input_workflow_run_id={workflow_run_id!r} "
                f"run_dict_run_id={run_dict.get('run_id')!r} "
                f"run_dict_workflow_run_id={run_dict.get('workflow_run_id')!r} "
                f"-> canonical_run_id={canonical_run_id!r} "
                f"workflow_id={run_workflow_id!r} user_id={run_owner_user_id!r} "
                f"(step_reqs_from={'db' if db_run_id else 'agno_get'})"
            )

            await self.send(json.dumps({
                "event": "HILRequired",
                "run_id": canonical_run_id,
                "session_id": session_id,
                "step_requirements": step_requirements,
                "hitl_id": hitl_id_from_run,
                "agno_workflow_id": run_workflow_id,
                "agno_user_id": run_owner_user_id,
            }, ensure_ascii=False))

            # 将 HITL 暂停上下文回写到 ChatSession.last_activity.review，
            # 供 bots 主持循环（群 @机器人 总结/回答）读取 pause_run_id / pause_workflow_id / hitl_id。
            await database_sync_to_async(save_hil_pause_context)(
                session_id,
                hitl_id=hitl_id_from_run,
                pause_run_id=canonical_run_id,
                pause_workflow_id=run_workflow_id,
                pause_base_url=base_url,
                pause_user_id=run_owner_user_id,
                step_requirements=step_requirements,
            )

            # 加入 HITL session group，确保后续 continue-workflow 广播能到达此连接
            hil_group = f"{HIL_GROUP_PREFIX}_{session_id}"
            if hil_group not in self._joined_hil_groups:
                try:
                    await self.channel_layer.group_add(hil_group, self.channel_name)
                    self._joined_hil_groups.add(hil_group)
                except Exception as exc:
                    logger.error(f"[Agno][HIL] group_add 失败: {exc}", exc_info=True)
        except Exception as exc:
            # 兜底：任何异常（_resolve_worker 失败、httpx 连接重置/超时、非 404 HTTP 错误等）
            # 都不能让任务静默死亡——必须向客户端回 HILError，否则前端会永久卡在 StepExecutorPaused。
            logger.error(
                "[Agno][HIL] fetch-hil-requirements 失败 session=%s run=%s: %s: %s",
                session_id, workflow_run_id, type(exc).__name__, exc, exc_info=True,
            )
            try:
                await self.send(json.dumps(
                    {"event": "HILError",
                     "content": f"获取 HITL 状态失败: {type(exc).__name__}: {exc}"},
                    ensure_ascii=False
                ))
            except Exception:
                pass

    # ─────────────────────────────────────────────────────────────────────────
    # HITL：hitl-resume action 处理（单次 POST，不做 SSE 流转发）
    # ─────────────────────────────────────────────────────────────────────────

    async def _handle_hitl_resume(self, msg: dict):
        """
        前端将用户填写的 ``RemoteAgentHITLRequestEvent`` 回写时调用此 action：
        透传 ``session_id`` / ``hitl_id`` / ``user_inputs`` / ``user_selections``
        至 agno 的 ``POST {AGNO_BASE_URL}/api/hitl/resume?session_id={session_id}``，
        请求体严格对齐 agno ``_HitlResumeBody``：
            {"hitl_id": ..., "user_inputs": ..., "user_selections": ...}

        行为：
          - canonical active 暂停：claim 前校验可信 User / 精确未删除 CS / ACL /
            冻结答案；严格网络只发归一化答案体，user_id 取持久 CS.agno_user_id，
            run/expected_run_id 取 pause 原 run；拒绝/unknown 不接回其他 run。
          - legacy（无 canonical 行）：保持原整包透传与 user_id 行为。
          - POST 成功：回推 ``HitlResumeAck``
          - POST 成功后：使用 last_event_index 发起 SSE reconnect，转发后续事件
          - POST 失败：回推 ``HitlResumeError``
        """
        session_id = (msg.get("session_id") or "").strip()
        hitl_id = (msg.get("hitl_id") or "").strip()

        if not session_id or not hitl_id:
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id,
                 "content": "缺少必要参数: session_id 或 hitl_id"},
                ensure_ascii=False
            ))
            return

        # 构建 resume_body：排除控制字段，其余原样透传给 agno
        _exclude_keys = {"action", "hitl_id"}
        resume_body = {k: v for k, v in msg.items() if k not in _exclude_keys}

        # 第五份 §7.2：新协议会话的网页作答走**同一 canonical submission** 一次性仲裁
        #（与卡/文本共同竞争）。claim 前必须完成可信 User、精确未删除 CS、会话组/项目
        # ACL 与冻结 payload 校验；任何拒绝都零 claim / 零 close / 零 network。
        # legacy（无 canonical 行）保持原整包透传行为。
        _submission = None
        _strict_resume_body = None
        # E2：提交权领取/结果分类由 IM 扩展提供；未注册时走 legacy 整包透传。
        from agent import extensions as _agent_ext
        _e2 = _agent_ext.get(_agent_ext.SLOT_WEB_SUBMISSION)
        if _e2 is None:
            _claim = {'kind': 'none', 'ok': True}
            _classify = lambda **kw: 'accepted'  # noqa: E731
        else:
            try:
                _claim = await database_sync_to_async(_e2.claim)(
                    session_id=session_id, hitl_id=hitl_id,
                    payload=resume_body,
                    user=self.scope.get('user'),
                    group_name=self.group_name_from_url,
                    requester_email=(self.user_email or ''))
            except Exception as _sub_exc:  # noqa: BLE001 - 存储异常失败关闭
                logger.error('[Agno][HITL] 网页作答提交权领取异常 session=%s '
                             'hitl=%s err=%s', session_id, hitl_id, _sub_exc)
                await self.send(json.dumps(
                    {"event": "HitlResumeError", "session_id": session_id,
                     "content": "提交状态不可用，请稍后重试"},
                    ensure_ascii=False))
                return
            _classify = _e2.classify
        if _claim.get('kind') == 'stale':
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id,
                 "content": "该问题已失效或已由其他入口处理"},
                ensure_ascii=False))
            return
        if _claim.get('kind') == 'rejected':
            logger.info('[Agno][HITL] 网页作答前置拒绝 session=%s hitl=%s '
                        'reason=%s', session_id, hitl_id,
                        _claim.get('reason'))
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id,
                 "content": _web_answer_reject_content(_claim)},
                ensure_ascii=False))
            return
        if _claim.get('kind') == 'active' and not _claim.get('ok'):
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id,
                 "content": "该问题已被作答或正在提交中"},
                ensure_ascii=False))
            return
        if _claim.get('kind') == 'active':
            _submission = _claim
            _strict_resume_body = _claim.get('resume_body') or {}
        elif _claim.get('kind') != 'none':
            logger.error('[Agno][HITL] 网页作答返回未知状态，失败关闭 '
                         'session=%s hitl=%s kind=%s', session_id, hitl_id,
                         _claim.get('kind'))
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id,
                 "content": "提交状态不可用，请稍后重试"},
                ensure_ascii=False))
            return

        async def _record_submission_result(state, code=None):
            if not _submission or _e2 is None:
                return
            try:
                await database_sync_to_async(_e2.record)(
                    pause_id=_submission.get('pause_id'), state=state,
                    response_code=code)
            except Exception as _rec_exc:  # noqa: BLE001 - 观测不阻断
                logger.warning('[Agno][HITL] 作答结果回写失败 session=%s '
                               'hitl=%s state=%s err=%s', session_id, hitl_id,
                               state, _rec_exc)

        # 严格新协议：网络目标只取持久 CS.agno_user_id 与 pause 原 run；
        # 绝不从 WS 载荷恢复 user_id/run/capability。legacy 保持原入参。
        try:
            if _submission:
                response_json, sse_iter = await async_hitl_resume_and_reconnect(
                    session_id=session_id,
                    hitl_id=hitl_id,
                    resume_body=_strict_resume_body,
                    user_id=_submission.get('agno_user_id') or '',
                    run_id=_submission.get('run_id') or None,
                    expected_run_id=_submission.get('run_id') or '',
                )
            else:
                response_json, sse_iter = await async_hitl_resume_and_reconnect(
                    session_id=session_id,
                    hitl_id=hitl_id,
                    resume_body=resume_body,
                    user_id=f"{self.group_name_from_url}_{self.user_email}",
                )
        except HitlResumeRunMismatch as exc:
            # POST 已发出但无法证明落在目标 run：unknown 失败关闭，不接回响应 run。
            await _record_submission_result('unknown')
            logger.error('[Agno][HITL] resume 响应 run 与 pause 原 run 不一致，'
                         '拒绝接回 session=%s hitl=%s err=%s',
                         session_id, hitl_id, exc)
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id,
                 "content": "作答结果待核实，请勿重复提交"},
                ensure_ascii=False))
            return
        except httpx.HTTPStatusError as exc:
            _state = (_classify(exc=exc) if _submission else 'unknown')
            await _record_submission_result(
                _state, exc.response.status_code)
            err_text = (exc.response.text or "")[:500]
            error_msg = f"hitl resume 请求失败: HTTP {exc.response.status_code}, {err_text}"
            logger.error(f"[Agno][HITL] {error_msg} "
                         f"(session_id={session_id}, hitl_id={hitl_id})")
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id, "content": error_msg},
                ensure_ascii=False
            ))
            return
        except httpx.HTTPError as exc:
            await _record_submission_result('unknown')
            error_msg = f"hitl resume 请求异常: {type(exc).__name__}: {exc}"
            logger.error(f"[Agno][HITL] {error_msg} "
                         f"(session_id={session_id}, hitl_id={hitl_id})",
                         exc_info=True)
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id, "content": error_msg},
                ensure_ascii=False
            ))
            return
        except (json.JSONDecodeError, ValueError) as exc:
            await _record_submission_result('unknown')
            error_msg = f"hitl resume 请求异常: 无效的 JSON 响应 ({exc})"
            logger.error(f"[Agno][HITL] {error_msg} "
                         f"(session_id={session_id}, hitl_id={hitl_id})")
            await self.send(json.dumps(
                {"event": "HitlResumeError", "session_id": session_id, "content": error_msg},
                ensure_ascii=False
            ))
            return

        # POST 2xx：严格路径按 P4 同口径判定 accepted/duplicate（duplicate 不结束暂停）。
        _outcome = (_classify(response_json=response_json)
                    if _submission else 'accepted')
        await _record_submission_result(_outcome)
        await self.send(json.dumps({
            "event": "HitlResumeAck",
            "session_id": session_id,
            "hitl_id": hitl_id,
            "response": response_json,
        }, ensure_ascii=False))
        logger.info(f"[Agno][HITL] 已推送 HitlResumeAck "
                    f"(session_id={session_id}, hitl_id={hitl_id})")

        # wizard 缓存清理：WS 端 resume 成功后，
        # 残留 wizard 卡回调可能 split-brain / double-resume。与 web 端
        # callback_view._mark_resumed 对称——任何一条 resume 成功都清 wizard 缓存收口。
        # E5：卡片缓存清理、群内「已恢复」通知与卡片状态扇出全部经扩展点。
        # 未注册时（核心形态）三项都跳过并记日志，不影响 resume 主流程。
        from agent.extensions import SLOT_HITL_LIFECYCLE
        _e5 = _agent_ext.get(SLOT_HITL_LIFECYCLE)
        if _e5 is None:
            logger.info('[Agno][HITL] IM 生命周期扩展未启用，跳过卡片同步 session=%s',
                        session_id)
        else:
            try:
                await database_sync_to_async(_e5.clear_hitl_caches)(
                    session_id=session_id, hitl_id=hitl_id)
            except Exception as _exc:
                logger.warning(
                    "[Agno][HITL] clear wizard cache on ws-resume failed "
                    "session_id=%s hitl_id=%s: %s", session_id, hitl_id, _exc)

            # IM 群内发"已恢复"通知（fire-and-forget，不影响主流程）
            async def _notify_im():
                try:
                    await database_sync_to_async(_e5.notify_resumed)(
                        session_id=session_id, hitl_id=hitl_id)
                except Exception as _exc:
                    logger.warning(f"[bots] notify_group_on_resume failed session_id={session_id}: {_exc}")
            _im_task = asyncio.create_task(_notify_im())
            self._detached_continue_tasks.add(_im_task)
            _im_task.add_done_callback(self._detached_continue_tasks.discard)

            # 更新 IM 卡片状态（020-hitl-card-answer-sync）
            # 确认点：async_hitl_resume_and_reconnect POST 2xx（FR-011），Ack 已推送。
            # 拿到首答冻结闸（pause_key=hitl_id）且答案转换成功 → 扇出含答案快照与作答者
            # 身份的载荷；否则回落仅状态载荷（不覆盖先答者固化的答案，FR-008/FR-009）。
            try:
                _web_answers = (_strict_resume_body if _submission
                                else resume_body)
                await database_sync_to_async(_e5.sync_answer_cards)(
                    session_id=session_id, hitl_id=hitl_id,
                    web_answers=_web_answers,
                    answerer=(self.user_display_name or self.user_email))
            except Exception as _exc:
                logger.warning("[Agno][HITL] build web answer card map failed "
                               "session_id=%s hitl_id=%s: %s", session_id, hitl_id, _exc)

        # SSE reconnect：消费后续事件流但不广播（start-workflow 原始 SSE 流仍活跃，
        # 会自动推送后续事件给前端，此处仅消费以触发回调、避免重复推送）
        group_name = f"{HIL_GROUP_PREFIX}_{session_id}"
        task = asyncio.create_task(
            drive_sse_to_channel_group(
                sse_iter, self.channel_layer, group_name, log_tag="hitl-resume",
                session_id=session_id, broadcast=False)
        )
        self._detached_continue_tasks.add(task)
        task.add_done_callback(self._detached_continue_tasks.discard)

    @staticmethod
    def _parse_base_url_and_id(agent_url: str) -> tuple:
        """
        从 agent_url (如 http://host:port/workflows/workflow-id) 中
        解析出 (base_url, workflow_id)。

        例: "http://10.0.0.1:8003/workflows/orchestrationworkflow"
          → ("http://10.0.0.1:8003", "orchestrationworkflow")
        """
        url = agent_url.rstrip('/')
        # 最后一段是 resource_id
        parts = url.rsplit("/", 1)
        if len(parts) == 2:
            # parts[0] = http://host:port/workflows
            base_parts = parts[0].rsplit("/", 1)
            if len(base_parts) == 2:
                return base_parts[0], parts[1]
        # 回退
        return settings.AGNO_BASE_URL.rstrip('/'), settings.AGNO_WORKFLOW_ID

    # ─────────────────────────────────────────────────────────────────────────
    # HIL：continue-workflow action 处理
    # ─────────────────────────────────────────────────────────────────────────

    # 模块级集合：保持 detached continue task 的引用，防止被 GC 回收
    _detached_continue_tasks: set = set()

    async def _handle_continue_workflow(self, msg: dict):
        """
        处理前端提交的 continue-workflow action：
        将用户填充的 step_requirements 提交给 Agno continue 端点，
        并把后续 SSE 事件通过 channel layer group 广播给同 session 的所有连接。

        约束：
          - `continue-workflow` 仅由编排（主）agent 触发，所以事件统一走广播。
          - 单次 continue 请求 = 单次 SSE 流消费。若 agent 再次暂停，仅推
            `HILRequired` 给前端并结束本 task；下一轮由前端再次发 continue-workflow。
          - 执行逻辑放入 detached asyncio.Task，前端断开不会中止 continue 执行；
            事件仍能通过 group 推给同 session 的其它连接，且前端重连后通过
            /resume 端点补回遗漏事件（Agno _handle_event 已写入 event_buffer）。
          - 广播复用既有 ``send_data`` channel-layer handler（``{"type": "send_data",
            "message": <dict>}``），SSE 事件 dict 原样送达前端，后端不做额外包装。
        """
        run_id = msg.get("run_id", "").strip()
        session_id = msg.get("session_id", "").strip()
        step_requirements = msg.get("step_requirements")

        # 参数校验
        if not run_id or not session_id:
            await self.send(json.dumps(
                {"event": "error", "content": "缺少必要参数: run_id 或 session_id"},
                ensure_ascii=False
            ))
            return

        if not step_requirements or not isinstance(step_requirements, list):
            await self.send(json.dumps(
                {"event": "error", "content": "缺少必要参数: step_requirements"},
                ensure_ascii=False
            ))
            return

        # 解析 agent_url（复用 _resolve_worker）
        agent_url, _, _ = await self._resolve_worker(session_id=session_id)
        base_url, workflow_id = self._parse_base_url_and_id(agent_url)

        # agno_workflow_id 优先：步骤执行器的 workflow_id 可能与外层不同
        agno_workflow_id_from_msg = (msg.get("agno_workflow_id") or "").strip()
        if agno_workflow_id_from_msg:
            workflow_id = agno_workflow_id_from_msg

        # agno_user_id: run owner 的 user_id，跨用户时 Agno 按 (run_id, user_id) 联合查找
        agno_user_id_from_msg = (msg.get("agno_user_id") or "").strip()
        if agno_user_id_from_msg:
            user_id = agno_user_id_from_msg
        else:
            # 优先取 pause_user_id（Agno 端 run owner，由 _handle_fetch_hil_requirements
            # 从 run_dict.user_id 提取写入 cache）。run owner 可能与会话创建者不同
            # （如 Agno 端强制归属到固定用户），用创建者的 agno_user_id 会导致 404。
            user_id = await self._resolve_pause_user_id(session_id)
            if not user_id:
                user_id = await self._resolve_agno_user_id(session_id)
        # session_state：始终透传本轮真实用户身份（real_user_id）。Agno 消费此字段名。
        session_state_payload = await database_sync_to_async(
            session_commons.build_agno_session_state)(
            self.group_name_from_url, self.user_email,
            user_name=self.user_display_name,
            session_id=session_id)
        group_name = f"{HIL_GROUP_PREFIX}_{session_id}"

        logger.info(f"[Agno][HIL] continue-workflow: run_id={run_id}, "
                    f"base_url={base_url}, workflow_id={workflow_id}, "
                    f"group={group_name}, user_id={user_id}, "
                    f"real_user_id={session_state_payload.get('real_user_id')}")

        # 将提交方连接加入 group，使其能接收 continue 后的广播事件
        if group_name not in self._joined_hil_groups:
            try:
                await self.channel_layer.group_add(group_name, self.channel_name)
                self._joined_hil_groups.add(group_name)
            except Exception as exc:
                logger.warning(f"[Agno][HIL] continue-workflow group_add 失败: {exc}")

        # 主持模式回调：若该 session 存在 active 的 moderating 群，挂上 moderator 的
        # on_agent_text / on_new_pause / on_complete / on_error，使续跑流里 agent 再次暂停时由
        # on_new_pause 发下一轮问题、WorkflowCompleted 时发"任务完成"、_agno_error 时把错误
        # 转发到群并置 done。否则（无 moderating 群）保持原行为，不挂回调。
        # 主持模式下 notify_group_on_review 被 lifecycle 整体短路，下一轮发问完全依赖
        # 此处挂的 on_new_pause；不挂则续跑里再暂停时群里静默（第二轮起收不到问题）。
        on_agent_text = on_new_pause = on_complete = on_error = on_sub_run_terminal = None
        # E5：主持群回调组由 IM 扩展提供；未注册或无主持群时不挂回调。
        from agent import extensions as _agent_ext2
        from agent.extensions import SLOT_HITL_LIFECYCLE as _SLOT_E5
        _e5_continue = _agent_ext2.get(_SLOT_E5)
        if _e5_continue is not None:
            try:
                _callbacks = await database_sync_to_async(_e5_continue.sse_callbacks)(
                    session_id=session_id)
                if _callbacks:
                    (on_agent_text, on_new_pause, on_complete,
                     on_error, on_sub_run_terminal) = _callbacks
                    logger.info(
                        f"[Agno][HIL] continue-workflow 挂载 moderator 回调 "
                        f"session={session_id}")
            except Exception as exc:
                logger.warning(f"[Agno][HIL] continue-workflow 挂载 moderator 回调失败: {exc}")

        # 卡片更新移入 detached task 的成功确认点后（020-hitl-card-answer-sync FR-011
        # 时序修正）：on_first_progress = 收到首个非错误事件，即 stream_continue POST
        # 已被 Agno 接受（2xx）。此前（task 启动即扇出）恢复失败也会误写「已处理」。
        # 扇出按 pause_context 精确圈卡 + 首答冻结闸，答案仅写入同一暂停的匹配卡。
        async def _on_continue_accepted():
            if _e5_continue is None:
                return
            try:
                await database_sync_to_async(_e5_continue.sync_continue_answer_cards)(
                    session_id=session_id, run_id=run_id,
                    step_requirements=step_requirements,
                    answerer=(self.user_display_name or self.user_email))
            except Exception as _exc:
                logger.warning("[Agno][HIL] continue-workflow 卡片答案扇出失败 "
                               "session_id=%s run_id=%s: %s", session_id, run_id, _exc)

        task = asyncio.create_task(drive_sse_to_channel_group(
            stream_continue(
                base_url=base_url,
                workflow_id=workflow_id,
                run_id=run_id,
                session_id=session_id,
                user_id=user_id,
                step_requirements=step_requirements,
                session_state=session_state_payload,
            ),
            channel_layer=self.channel_layer,
            group_name=group_name,
            log_tag="continue",
            session_id=session_id,
            on_first_progress=_on_continue_accepted,
            on_agent_text=on_agent_text,
            on_new_pause=on_new_pause,
            on_complete=on_complete,
            on_error=on_error,
            on_sub_run_terminal=on_sub_run_terminal,
        ))
        # 防止 GC 回收
        self._detached_continue_tasks.add(task)
        task.add_done_callback(self._detached_continue_tasks.discard)

    # ─────────────────────────────────────────────────────────────────────────
    # Checkpoint：continue-from-checkpoint action 处理
    # ─────────────────────────────────────────────────────────────────────────

    async def _handle_continue_from_checkpoint(self, msg: dict):
        """从指定 checkpoint 继续运行（fork 模式）。

        请求体字段：
          - run_id: workflow_run_id
          - session_id: 会话 ID
          - continue_from: checkpoint 的 message_index
          - input: 可选，追加到上下文的新输入
        """
        run_id = (msg.get("run_id") or "").strip()
        session_id = (msg.get("session_id") or "").strip()
        continue_from = msg.get("continue_from")
        input_text = (msg.get("input") or "").strip()

        if not run_id or not session_id or continue_from is None:
            await self.send(json.dumps(
                {"event": "error", "content": "缺少必要参数: run_id, session_id 或 continue_from"},
                ensure_ascii=False
            ))
            return

        try:
            continue_from = int(continue_from)
        except (TypeError, ValueError):
            await self.send(json.dumps(
                {"event": "error", "content": "continue_from 必须为整数"},
                ensure_ascii=False
            ))
            return

        agent_url, _, _ = await self._resolve_worker(session_id=session_id)
        base_url, workflow_id = self._parse_base_url_and_id(agent_url)

        group_name = f"{HIL_GROUP_PREFIX}_{session_id}"
        if group_name not in self._joined_hil_groups:
            try:
                await self.channel_layer.group_add(group_name, self.channel_name)
                self._joined_hil_groups.add(group_name)
            except Exception as exc:
                logger.warning(f"[Agno][Checkpoint] group_add 失败: {exc}")

        logger.info(
            f"[Agno][Checkpoint] continue-from-checkpoint: run_id={run_id}, "
            f"session_id={session_id}, continue_from={continue_from}, "
            f"base_url={base_url}, workflow_id={workflow_id}"
        )

        task = asyncio.create_task(drive_sse_to_channel_group(
            stream_checkpoint_continue(
                base_url=base_url,
                workflow_id=workflow_id,
                run_id=run_id,
                session_id=session_id,
                continue_from=continue_from,
                input_text=input_text,
            ),
            channel_layer=self.channel_layer,
            group_name=group_name,
            log_tag="checkpoint-continue",
            session_id=session_id,
        ))
        self._detached_continue_tasks.add(task)
        task.add_done_callback(self._detached_continue_tasks.discard)

    async def _stream_sse_run(self, agent_url: str, agno_msg: dict,
                               session_function_id=None, background: bool = False):
        """SSE 直连。通过 agno.stream_sse 消费事件。

        Args:
            background: 是否以 background 模式启动（workflow 需设为 True）
        """
        try:
            agno_iter = stream_sse(agent_url.rstrip('/'), agno_msg, background=background)
            await self._consume_agno_stream(
                agno_iter, session_function_id, SSE_TERMINAL_EVENTS, agno_msg=agno_msg)
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            error_msg = f"SSE 连接异常: {type(exc).__name__}: {exc}"
            logger.error(f"[Agno][SSE] {error_msg}", exc_info=True)
            await self.send(json.dumps({"event": "RunError", "content": error_msg}, ensure_ascii=False))

    async def _handle_resume(self, msg: dict, agno_msg: dict,
                              agent_url: str, session_function_id=None):
        """处理前端的 reconnect 请求，内部转为 SSE /resume 调用。

        前端仍发送 {"action": "reconnect", "run_id": "...", "session_id": "..."}，
        后端适配为 POST /workflows/{id}/runs/{run_id}/resume。
        """
        run_id = agno_msg.get("run_id") or msg.get("run_id")
        session_id = agno_msg.get("session_id") or msg.get("session_id", "")
        # 前端可能传 last_event_index，也可能不传（后端容忍缺失）
        last_event_index = msg.get("last_event_index")
        if last_event_index is not None:
            try:
                last_event_index = int(last_event_index)
            except (TypeError, ValueError):
                last_event_index = None

        if not run_id:
            await self.send(json.dumps(
                {"event": "error", "content": "resume 缺少 run_id"},
                ensure_ascii=False))
            return

        log_tag = "Agno-Resume"
        logger.info(f"[{log_tag}] resume run_id={run_id}, last_event_index={last_event_index}")

        try:
            agno_iter = stream_sse_resume(
                agent_url=agent_url,
                run_id=run_id,
                last_event_index=last_event_index,
                session_id=session_id,
                log_tag=log_tag,
            )
            await self._consume_agno_stream(
                agno_iter, session_function_id,
                TERMINAL_EVENTS | SSE_TERMINAL_EVENTS,
                agno_msg=agno_msg)
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            error_msg = f"Resume 连接异常: {type(exc).__name__}: {exc}"
            logger.error(f"[{log_tag}] {error_msg}", exc_info=True)
            await self.send(json.dumps(
                {"event": "ResumeError", "content": error_msg}, ensure_ascii=False))
        except Exception as exc:
            error_msg = f"异常: {type(exc).__name__}: {exc}"
            logger.error(f"[{log_tag}] {error_msg}", exc_info=True)
            try:
                await self.send(json.dumps(
                    {"event": "ResumeError", "content": error_msg}, ensure_ascii=False))
            except Exception:
                pass

    async def _ws_connect_and_forward(self, ws_url: str, agno_msg: dict,
                                       session_function_id=None,
                                       log_tag: str = "Agno-WS"):
        """WebSocket 连接转发（orchestration / 单 worker workflow 共用）。"""
        agno_iter = stream_ws(ws_url, agno_msg, log_tag=log_tag)
        try:
            await self._consume_agno_stream(
                agno_iter, session_function_id, TERMINAL_EVENTS, agno_msg=agno_msg)
        except asyncio.CancelledError:
            logger.info(f"[{log_tag}] 任务被取消")
            raise
        except OSError as exc:
            error_msg = f"无法连接 WebSocket ({ws_url}): {type(exc).__name__}: {exc}"
            logger.error(f"[{log_tag}] {error_msg}", exc_info=True)
            try:
                await self.send(json.dumps({"event": "ReconnectError", "content": error_msg}, ensure_ascii=False))
            except Exception:
                pass
        except Exception as exc:
            error_msg = f"异常: {type(exc).__name__}: {exc}"
            logger.error(f"[{log_tag}] {error_msg}", exc_info=True)
            try:
                await self.send(json.dumps({"event": "ReconnectError", "content": error_msg}, ensure_ascii=False))
            except Exception:
                pass
        finally:
            # 显式关闭 async generator，确保 Agno WebSocket 连接被正常释放（close frame 1000）
            await agno_iter.aclose()
            logger.info(f"[{log_tag}] Agno WebSocket 连接已关闭")

    # ─────────────────────────────────────────────────────────────────────────
    # channel_layer group_send 处理器（供其他地方主动推送使用）
    # ─────────────────────────────────────────────────────────────────────────
    # send_data 单条发送超时（秒）。客户端僵死时避免消息在 channel layer 队列堆积，
    # 触发 "channels over capacity" 并最终引发 1006 异常断开。
    SEND_DATA_TIMEOUT = 5.0

    async def send_data(self, event):
        msg = event['message']
        payload = msg if isinstance(msg, str) else json.dumps(msg, ensure_ascii=False)
        try:
            await asyncio.wait_for(self.send(payload), timeout=self.SEND_DATA_TIMEOUT)
        except asyncio.TimeoutError:
            logger.warning(
                f"[WS][send_data] 发送超时 {self.SEND_DATA_TIMEOUT}s，主动关闭连接 - "
                f"user_id={getattr(self, 'user_id', 'unknown')}, "
                f"channel={self.channel_name}"
            )
            try:
                await self.close(code=1011)
            except Exception:
                pass
        except Exception as exc:
            logger.warning(
                f"[WS][send_data] 发送失败，主动关闭连接 - "
                f"user_id={getattr(self, 'user_id', 'unknown')}, "
                f"channel={self.channel_name}, err={type(exc).__name__}: {exc}"
            )
            try:
                await self.close(code=1011)
            except Exception:
                pass

    async def disconnect(self, code):
        user_id = getattr(self, 'user_id', 'unknown')
        group_name = getattr(self, 'group_name_from_url', 'unknown')
            
        if 'admin' not in self.user_email:
            # 记录断开连接信息
            logger.info(f"[WS][Disconnect] WebSocket 断开连接 - user_id={user_id}, group={group_name}, close_code={code}, channel={self.channel_name}")
        
        # 取消所有后台转发任务，避免资源泄漏
        for task in list(getattr(self, '_agno_tasks', [])):
            if not task.done():
                logger.debug(f"[WS][Disconnect] 取消任务: {task}")
                task.cancel()
        if self._agno_tasks:
            await asyncio.gather(*self._agno_tasks, return_exceptions=True)
            self._agno_tasks.clear()
            logger.info(f"[WS][Disconnect] 所有后台任务已清理完成")

        await self.channel_layer.group_discard(
            self.task_group_name,
            self.channel_name
        )
        await self.channel_layer.group_discard(
            self.all_task_group,
            self.channel_name
        )
        for g in getattr(self, 'person_task_groups', []):
            await self.channel_layer.group_discard(g, self.channel_name)
        await self.channel_layer.group_discard(
            self.single_user_group,
            self.channel_name
        )
        await self.channel_layer.group_discard(
            self.all_users_group,
            self.channel_name
        )

        # 清理编排 agent HIL 阶段加入的 session 级 group（best-effort）
        joined_hil_groups = getattr(self, '_joined_hil_groups', None)
        if joined_hil_groups:
            for g in list(joined_hil_groups):
                try:
                    await self.channel_layer.group_discard(g, self.channel_name)
                except Exception as exc:
                    logger.error(
                        f"[WS][Disconnect] HIL group_discard 失败: group={g}, "
                        f"err={type(exc).__name__}: {exc}"
                    )
            joined_hil_groups.clear()

        # 清理 knowledge-review 加入的 session 级 group（best-effort）
        joined_review_groups = getattr(self, '_joined_session_groups', None)
        if joined_review_groups:
            for g in list(joined_review_groups):
                try:
                    await self.channel_layer.group_discard(g, self.channel_name)
                except Exception as exc:
                    logger.error(
                        f"[WS][Disconnect] Review group_discard 失败: group={g}, "
                        f"err={type(exc).__name__}: {exc}"
                    )
            joined_review_groups.clear()
            
            
        joined_testagent_groups = getattr(self, '_joined_testagent_groups', None)
        if joined_testagent_groups:
            for g in list(joined_testagent_groups):
                try:
                    await self.channel_layer.group_discard(g, self.channel_name)
                except Exception as exc:
                    logger.error(
                        f"[WS][Disconnect] TestAgent group_discard 失败: group={g}, "
                        f"err={type(exc).__name__}: {exc}"
                    )
            joined_testagent_groups.clear()

       
