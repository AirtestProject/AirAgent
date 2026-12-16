import json

from asgiref.sync import async_to_sync
from django.contrib.auth.decorators import login_required
from rest_framework import viewsets, status
from rest_framework.decorators import action
from rest_framework.pagination import LimitOffsetPagination
from rest_framework.response import Response
from rest_framework.views import APIView

from agent.models import WebhookRule, TASK_TYPE_WEBHOOK
from agent.serializers import WebhookRuleSerializer
from agent.filters import WebhookRuleFilter
from agent.all_views.notify_config_views import TaskNotifyInlineListMixin
from agent.utils.webhooks import OPERATORS, PRESET_TEMPLATES
from aiplatform import settings
from api.permissions import GROUP_COMMON_PERMISSIONS_WITH_ROBOT, IsAuthenticated
from api.models import AdminUser, GroupUser
from rest_framework.authtoken.models import Token

# ---------------------------------------------------------------------------
# ViewSet
# ---------------------------------------------------------------------------
class WebhookRuleViewSet(TaskNotifyInlineListMixin, viewsets.ModelViewSet):
    queryset = WebhookRule.objects.all()
    serializer_class = WebhookRuleSerializer
    filterset_class = WebhookRuleFilter
    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT
    pagination_class = LimitOffsetPagination
    notify_task_type = TASK_TYPE_WEBHOOK

    def perform_create(self, serializer):
        serializer.save(creator=self.request.user)

    @action(detail=False, methods=['get'], permission_classes=[IsAuthenticated])
    def setting(self, request):
        data = {
            'operators': OPERATORS,
            'preset_templates': PRESET_TEMPLATES,
        }
        return Response(data)
    
    @action(detail=False, methods=['get'], permission_classes=[IsAuthenticated])
    def urls(self, request):
        group_name = request.query_params.get('group_name', '')
        if not group_name:
            return Response({'detail': 'group_name is required'}, status=status.HTTP_400_BAD_REQUEST)
        host = settings.LOCAL_HOST.rstrip('/')
        token = Token.objects.filter(user=request.user).first()
        if not token:
            return Response({'detail': 'token not found'}, status=status.HTTP_401_UNAUTHORIZED)
        token = token.key
        base_url = f'{host}/agent/webhook/{group_name}'
        data = {
            'redmine': f'{base_url}/redmine/{token}',
            'gitlab': f'{base_url}/gitlab/{token}',
            'custom': f'{base_url}/custom/{token}',
        }
        return Response(data)



# ---------------------------------------------------------------------------
# Ingest View — lightweight, delegates to celery
# ---------------------------------------------------------------------------
class WebhookIngestView(APIView):
    authentication_classes = []
    permission_classes = []

    def post(self, request, group_name, source, token):
        try:
            user = Token.objects.get(key=token).user
        except Token.DoesNotExist:
            return Response({'detail': 'Invalid token'}, status=status.HTTP_401_UNAUTHORIZED)

        if not GroupUser.objects.filter(username=user.username, group__name=group_name).exists() \
           and not AdminUser.objects.filter(username=user.username).exists():
            return Response(
                {'detail': 'User not in group or not an admin'},
                status=status.HTTP_403_FORBIDDEN)

        try:
            raw_data = request.data if isinstance(request.data, dict) else json.loads(request.body)
        except (json.JSONDecodeError, TypeError):
            return Response({'detail': 'Invalid JSON body'}, status=status.HTTP_400_BAD_REQUEST)

        if not raw_data:
            return Response(status=status.HTTP_200_OK)

        from agent.tasks import process_webhook_event
        process_webhook_event.delay(group_name, source, token, raw_data, user.id)
        return Response({'received': True})


@login_required
def webhook_rule_page(request):
    from django.shortcuts import render as django_render
    from django.middleware.csrf import get_token
    get_token(request)
    return django_render(request, 'agent/webhook_rule.html')
