import json
import logging
from zoneinfo import ZoneInfo

from django.conf import settings
from rest_framework import viewsets

from agent.filters import UserFeedbackFilter
from agent.models import ChatSession, UserFeedback
from agent.serializers import UserFeedbackSerializer
from api.permissions import GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT
from rest_framework.pagination import LimitOffsetPagination

logger = logging.getLogger(__name__)


class UserFeedbackViewSet(viewsets.ModelViewSet):
    serializer_class = UserFeedbackSerializer
    queryset = UserFeedback.objects.all()
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT
    filterset_class = UserFeedbackFilter
    pagination_class = LimitOffsetPagination

    def perform_create(self, serializer):
        user = self.request.user
        session_id = self.request.data.get('session_id', '')
        session_obj = None
        group_name_val = ''
        if session_id:
            session_obj = ChatSession.objects.filter(session_id=session_id).first()
            if session_obj and session_obj.group_id:
                group_name_val = session_obj.group.name
        feedback = serializer.save(
            user=user,
            chat_session=session_obj,
            session_id=session_id,
            group_name=group_name_val,
        )
        self._notify_im(feedback)

    def _notify_im(self, feedback):
        # 反馈群通知走 E3；未注册时跳过并记日志。
        from agent import extensions
        from agent.extensions import SLOT_NOTIFICATION
        provider = extensions.get(SLOT_NOTIFICATION)
        if provider is None:
            logger.info('[UserFeedback] IM 渠道未启用，跳过反馈群通知')
            return
        try:
            provider.send_feedback(feedback=feedback)
        except Exception:
            logger.warning('[UserFeedback] IM notify failed', exc_info=True)
