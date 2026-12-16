import json
import logging

from channels.db import database_sync_to_async
from channels.layers import get_channel_layer

from agent.consumers.base import BaseGroupConsumer, TASK_GROUP_PREFIX, DATA_GROUP_PREFIX, WORKER_GROUP_PREFIX
from agent.utils.common import sanitize_channel_group_name

logger = logging.getLogger(__name__)


class TaskDashboardConsumer(BaseGroupConsumer):
    GROUP_PREFIX = TASK_GROUP_PREFIX

    async def connect(self):
        self._init_user_from_scope()
        if not await self.validity():
            await self.close()
            return
        self.dashboard_group = sanitize_channel_group_name(
            f"{self.GROUP_PREFIX}_{self.group_name_from_url}")
        self._joined_testagent_groups: set[str] = set()
        await self.channel_layer.group_add(self.dashboard_group, self.channel_name)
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
       
        if action == "get-test-agent-executions":
            await self._handle_get_test_agent_executions(data)
        elif action == "get-test-agent-execution-detail":
            await self._handle_get_test_agent_execution(data)
        else:
            logger.warning(f"[WS][Receive] 收到未知的 action - user_id={self.user_id}, action={action}")
            await self.send(json.dumps(
                {"event": "error", "content": f"未知的 action: {action}"},
                ensure_ascii=False
            ))
        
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

    async def disconnect(self, close_code):
        if hasattr(self, 'dashboard_group'):
            await self.channel_layer.group_discard(self.dashboard_group, self.channel_name)
        # 清理 TestAgent session 级 group（best-effort）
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


class DataDashboardConsumer(BaseGroupConsumer):
    GROUP_PREFIX = DATA_GROUP_PREFIX

    async def connect(self):
        self._init_user_from_scope()
        if not await self.validity():
            await self.close()
            return
        self.dashboard_group = await self._get_role_group_name()
        self.user_group = sanitize_channel_group_name(
            f"{DATA_GROUP_PREFIX}_user_{self.user_id}")
        await self.channel_layer.group_add(self.dashboard_group, self.channel_name)
        await self.channel_layer.group_add(self.user_group, self.channel_name)
        await self.accept()

    async def disconnect(self, close_code):
        if hasattr(self, 'dashboard_group'):
            await self.channel_layer.group_discard(self.dashboard_group, self.channel_name)
        if hasattr(self, 'user_group'):
            await self.channel_layer.group_discard(self.user_group, self.channel_name)


class DigitalWorkerConsumer(BaseGroupConsumer):
    GROUP_PREFIX = WORKER_GROUP_PREFIX

    async def connect(self):
        self._init_user_from_scope()
        if not await self.validity():
            await self.close()
            return
        self.dashboard_group = sanitize_channel_group_name(f"{self.GROUP_PREFIX}")
        await self.channel_layer.group_add(self.dashboard_group, self.channel_name)
        await self.accept()

    async def disconnect(self, close_code):
        if hasattr(self, 'dashboard_group'):
            await self.channel_layer.group_discard(self.dashboard_group, self.channel_name)
