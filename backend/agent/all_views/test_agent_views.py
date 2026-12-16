# -*- coding: utf-8 -*-
import logging

from rest_framework import viewsets
from rest_framework.permissions import IsAuthenticated

from agent.models import TestAgentExecution
from agent.serializers import TestAgentExecutionListSerializer, TestAgentExecutionDetailSerializer
from api.permissions import GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT, DepartmentAdminPermission, InGroupPermission, SystemAdminPermission

logger = logging.getLogger(__name__)


class TestAgentExecutionViewSet(viewsets.ReadOnlyModelViewSet):
    """TestAgent 执行记录接口（只读）N

    - GET /test-agent-execution?session_id=xxx  列表（不含 xmind）
    - GET /test-agent-execution/<id>            详情（含 xmind）
    """
    queryset = TestAgentExecution.objects.all().order_by('-started_at')
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def get_serializer_class(self):
        if self.action == 'retrieve':
            return TestAgentExecutionDetailSerializer
        return TestAgentExecutionListSerializer

    def get_queryset(self):
        qs = super().get_queryset()
        session_id = self.request.query_params.get('session_id')
        if session_id:
            qs = qs.filter(session_id=session_id)
        return qs
