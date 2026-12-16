import asyncio
import json
import logging

from channels.generic.websocket import AsyncWebsocketConsumer
from channels.db import database_sync_to_async

from aiplatform import settings
from agent.utils.common import sanitize_channel_group_name
from api.models import AdminUser, DepartmentAdmin, Group, GroupUser

logger = logging.getLogger(__name__)

# ── Channel group prefix constants ──────────────────────────────────────────
TASK_GROUP_PREFIX = "qa_agent_tasks"
DATA_GROUP_PREFIX = "qa_agent_stats_data"
WORKER_GROUP_PREFIX = "qa_agent_digital_worker"


class BaseGroupConsumer(AsyncWebsocketConsumer):
    """Base consumer with group-level auth logic.

    Subclasses must define GROUP_PREFIX.
    """
    GROUP_PREFIX = ""

    def _init_user_from_scope(self):
        if "user" in self.scope and self.scope["user"] and self.scope["user"].is_authenticated:
            self.user_id = self.scope["user"].id
            self.user_email = self.scope["user"].email
            self.user_display_name = self.scope["user"].last_name or self.scope["user"].username or ''
            self.username = self.scope["user"].username
        else:
            self.user_id = 1
            self.user_email = 'admin@admin.com'
            self.user_display_name = ''
            self.username = 'admin'
        self.group_name_from_url = self.scope['url_route']['kwargs']['group_name']

    @database_sync_to_async
    def validity(self):
        group_name = self.group_name_from_url
        username = self.username
        if username == 'admin' and settings.DEBUG:
            return True
        if AdminUser.objects.filter(username=username).exists():
            return True
        dept_admins = DepartmentAdmin.filter_by_email(self.user_email)
        if dept_admins.exists():
            departments = dept_admins.values_list('department', flat=True)
            if Group.objects.filter(department__in=departments, name=group_name).exists():
                return True
        if GroupUser.objects.filter(group__name=group_name, username=username).exists():
            return True
        return False

    @database_sync_to_async
    def _get_role_group_name(self) -> str:
        """Return role-based channel group name.

        - System admin  → {PREFIX}_system_admin
        - Dept admin    → {PREFIX}_dept_admin_{department}
        - Others        → {PREFIX}_group_admin_{group_name}
        """
        username = self.user_email.split('@')[0]
        if AdminUser.objects.filter(username=username).exists():
            return sanitize_channel_group_name(f"{self.GROUP_PREFIX}_system_admin")
        dept_admin = DepartmentAdmin.filter_by_email(self.user_email).first()
        if dept_admin:
            return sanitize_channel_group_name(f"{self.GROUP_PREFIX}_dept_admin_{dept_admin.department}")
        return sanitize_channel_group_name(f"{self.GROUP_PREFIX}_group_admin_{self.group_name_from_url}")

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