import logging

from django.db import transaction
from django.utils import timezone
from rest_framework import viewsets, status
from rest_framework.decorators import action
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.exceptions import PermissionDenied
from rest_framework.exceptions import ValidationError

from agent.filters import SessionContextMessageFilter
from agent.models import ChatSession, SessionContextMessage
from agent.serializers import SessionContextMessageSerializer
from agent.utils.orchestration.mailbox import send_steer_envelope
from agent.utils.session_commons import _send_to_group, _send_to_single_user
from api.permissions import BugAgentSessionPermission, InGroupPermission, DepartmentAdminPermission, SystemAdminPermission


MAIN_AGENT_ID = 'orchestrationworkflow'

logger = logging.getLogger(__name__)


class SessionContextMessageViewSet(viewsets.ModelViewSet):
    serializer_class = SessionContextMessageSerializer
    queryset = SessionContextMessage.objects.filter(deleted=False)
    filterset_class = SessionContextMessageFilter
    permission_classes = [
        IsAuthenticated,
        InGroupPermission | DepartmentAdminPermission | SystemAdminPermission | BugAgentSessionPermission,
    ]

    def _check_scope_permission(self, chat_session):
        if not chat_session:
            return False
        user = self.request.user
        if chat_session.scope == ChatSession.SCOPE_PROJECT:
            return True
        # private: owner or shared_usernames
        if chat_session.user_id == user.pk:
            return True
        if user.username in (chat_session.shared_usernames or []):
            return True
        return False

    def _require_chat_session(self, session_id=None):
        session_id = session_id or self.request.query_params.get(
            'session_id') or self.request.data.get('session_id')
        if not session_id:
            raise ValidationError('session_id is required')
        chat_session = ChatSession.objects.filter(session_id=session_id, deleted=False).first()
        if not chat_session:
            raise ValidationError(f'ChatSession {session_id} not found')
        if not self._check_scope_permission(chat_session):
            raise PermissionDenied('权限不足')
        return chat_session

    def _push_event(self, chat_session, event: str,  data: dict = None):
        # 往 session_id 对应的 channel layer group 推送事件，供同一 session 的其他 consumer 接收。
        consumer_group_name = f"multi_agent_session_{chat_session.session_id}"
        _send_to_group(consumer_group_name, {
            'event': event,
            **(data or {}),
        })
        # if chat_session.scope == ChatSession.SCOPE_PROJECT:
        #     consumer_group_name = f"multi_agent_{chat_session.group.name}"
        #     _send_to_group(consumer_group_name, {
        #         'event': event,
        #         **(data or {}),
        #     })
        # else:
        #      _send_to_single_user(chat_session.user_id, {
        #     'event': event,
        #     **(data or {}),
        # })  

    def _steer_and_serialize(self, serializer):
        """投递 steer、把真实结果挂到实例，然后首次序列化。

        SerializerMethodField 的结果会被序列化器缓存，因此必须先赋值再访问
        ``serializer.data``；事件与 HTTP 响应共用这份首次序列化结果。
        消息已落库，投递异常按 unknown(None) 记录，不回滚、不阻断响应（D5a）。
        """
        instance = serializer.instance
        try:
            instance._steer_accepted = send_steer_envelope(
                instance.session_id, instance.id)
        except Exception:
            logger.exception(
                '[ContextMessage] steer 投递异常 session_id=%s message_id=%s',
                instance.session_id, instance.id)
            instance._steer_accepted = None
        return serializer.data

    def perform_create(self, serializer):
        chat_session = self._require_chat_session()
        serializer.save(created_by=self.request.user)
        self._push_event(chat_session, 'ContextMessageCreated',
                         self._steer_and_serialize(serializer))

    def list(self, request, *args, **kwargs):
        self._require_chat_session()
        return super().list(request, *args, **kwargs)

    def perform_update(self, serializer):
        if serializer.instance.status == SessionContextMessage.STATUS_CONSUMED:
            raise ValidationError('已消费消息不允许修改')
        chat_session = self._require_chat_session(serializer.instance.session_id)
        serializer.save(updated_by=self.request.user)
        self._push_event(chat_session, 'ContextMessageUpdated',
                         self._steer_and_serialize(serializer))

    def perform_destroy(self, instance):
        if instance.status == SessionContextMessage.STATUS_CONSUMED:
            raise ValidationError('已消费消息不允许删除')
        chat_session = self._require_chat_session(instance.session_id)
        instance.deleted = True
        instance.deleted_by = self.request.user
        instance.save(update_fields=['deleted', 'updated_at', 'updated_by'])
        self._push_event(chat_session, 'ContextMessageDeleted', {
            'id': instance.id,
            'session_id': instance.session_id,
            'run_id': instance.run_id,
        })

    @action(detail=False, methods=['get'], url_path='consume')
    def consume(self, request):
        session_id = request.query_params.get('session_id')
        run_id = request.query_params.get('run_id', '')
        agent_id = request.query_params.get('agent_id', '')
        if not agent_id:
            raise ValidationError('agent_id is required')
        chat_session = ChatSession.objects.filter(
            session_id=session_id, deleted=False).first()
        if not chat_session:
            raise ValidationError(f'ChatSession {session_id} not found')

        now = timezone.now()
        with transaction.atomic():
            all_msgs = list(
                SessionContextMessage.objects.select_for_update()
                .filter(
                    session_id=session_id,
                    run_id=run_id,
                    deleted=False)
                .exclude(consumed_by__contains=[agent_id])
                .order_by('created_at')
            )
            is_main = (agent_id == MAIN_AGENT_ID)
            to_consume = []
            for m in all_msgs:
                consumed_list = m.consumed_by or []
                if is_main:
                    # 主 agent：未被主 agent 消费过即可
                    if MAIN_AGENT_ID not in consumed_list:
                        to_consume.append(m)
                else:
                    # 子 agent：子 agent 槽位只有 1 个，已有任何子 agent 消费过则不可
                    has_sub = any(a != MAIN_AGENT_ID for a in consumed_list)
                    if not has_sub:
                        to_consume.append(m)
            if not to_consume:
                return Response([])

            ids = []
            for m in to_consume:
                new_consumed_by = list(m.consumed_by or []) + [agent_id]
                update_fields = {'consumed_by': new_consumed_by, 'consumed_at': now}
                # 任一 agent 消费即标记 consumed
                update_fields['status'] = SessionContextMessage.STATUS_CONSUMED
                SessionContextMessage.objects.filter(id=m.id).update(**update_fields)
                ids.append(m.id)

        # serializer = self.get_serializer(to_consume, many=True)

        self._push_event(chat_session, 'ContextMessageConsumed', {
            'session_id': session_id,
            'run_id': run_id,
            'consumed_by': agent_id,
            'consumed_ids': ids,
            'consumed_at': now.isoformat(),
        })

        # reframe data
        results = [{
            'id': m.id,
            'session_id': m.session_id,
            'run_id': m.run_id,
            'content': m.content,
            'message_type': m.message_type,
        } for m in to_consume]
        
        return Response(results)
