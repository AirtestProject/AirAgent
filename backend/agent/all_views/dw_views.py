
import json
import logging
import uuid

import httpx

from django.conf import settings
from django.db import transaction
from django.db.models import Count, Max, Exists, Q, Case, OuterRef, When, Value, BooleanField, CharField, F
from django.db.models.functions import Lower, Trim, Concat
from django.shortcuts import get_object_or_404
from rest_framework import viewsets
from rest_framework.decorators import action
from rest_framework.response import Response
from rest_framework.views import APIView
from django.http import Http404, StreamingHttpResponse
from agent.consumers.base import WORKER_GROUP_PREFIX
from agent.filters import DigitalWorkerFilter, DigitalWorkerMonitorFilter, SessionDigitalWorkerFilter
from agent.models import DigitalWorkerCategory, DigitalWorker, DigitalWorkerFavorite, DigitalWorkerMonitorConfig, ExpertTeamMember, PlatformSigningKey, SessionDigitalWorker
from agent.serializers import DigitalWorkerCategorySerializer, DigitalWorkerCreateUpdateSerializer, DigitalWorkerListSerializer, DigitalWorkerMonitorConfigSerializer, DigitalWorkerRetriveSerializer, OrchestrationDigitalWorkerSerializer, SessionDigitalWorkerSerializer

from rest_framework.permissions import IsAuthenticated
from rest_framework.pagination import LimitOffsetPagination
from agent.utils.dw_permissions import user_can_edit_worker
from agent.utils.dw_utils import fetch_agent_detail, fetch_agent_detail_by_params
from api.models import AdminUser, Group, GroupUser
from api.permissions import GROUP_COMMON_PERMISSIONS, GROUP_COMMON_PERMISSIONS_WITH_ROBOT, GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT, BugAgentSessionPermission, DepartmentAdminPermission, InGroupPermission, ReadOnlyPermission, SystemAdminPermission
from channels.layers import get_channel_layer
from django.utils import timezone
from rest_framework.views import PermissionDenied, status
from asgiref.sync import async_to_sync, sync_to_async
from agent.utils.dw_monitor_dispatch import send_offline_alert
from agent.utils import signing
from rest_framework import generics, mixins, views

logger = logging.getLogger(__name__)


def _sse_event(data: dict) -> str:
    """将字典序列化为标准 SSE 消息格式（data: <json>\\n\\n）。"""
    return f"data: {json.dumps(data, ensure_ascii=False)}\n\n"


_STREAM_END = object()  # generator 耗尽哨兵，避免 StopIteration 跨 await 边界


# ─── 数字员工（Digital Worker） ───────────────────────────────────────
class DigitalWorkerCategoryViewSet(viewsets.ModelViewSet):
    """数字员工分类 CRUD 接口"""
    queryset = DigitalWorkerCategory.objects.filter(
        is_active=True).annotate(
        worker_count=Count('workers', filter=Q(workers__is_active=True))
    ).order_by('sort_order')
    serializer_class = DigitalWorkerCategorySerializer
    permission_classes = [IsAuthenticated, ReadOnlyPermission | SystemAdminPermission]
    
    def perform_destroy(self, instance):
        # 软删除：设置 is_active=False
        instance.is_active = False
        
        instance.save(update_fields=['is_active'])


class DigitalWorkerViewSet(viewsets.ModelViewSet):
    """数字员工广场接口（列表/详情/搜索/收藏/建议/审核）"""
    serializer_class = DigitalWorkerListSerializer
    filterset_class = DigitalWorkerFilter
    pagination_class = LimitOffsetPagination
    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT

    def _get_online_condition(self):
        """构建 is_online 的 Case/When 表达式。

        依赖 _consul_key 注解（需在同一 annotate 中先声明），
        与 Consul 在线集合比对判定是否在线。
        """
        online_names = self._get_online_names()
        if not online_names:
            return Value(False, output_field=BooleanField())
        return Case(
            When(_consul_key__in=online_names, then=Value(True)),
            default=Value(False),
            output_field=BooleanField(),
        )

    def _get_availability_condition(self, user, group_name=None):
        """构建 is_available 的 Case/When 表达式，判定当前用户对数字员工的可用性。

        可用性规则（满足其一即可用）：
          1. visibility='global' 且 review_status='approved'
          2. visibility 非 global 时，scope_group_names 包含当前 group 或 scope_usernames 包含当前用户
        """
        conditions = [
            When(visibility='global', review_status='approved', then=Value(True)),
        ]
        non_global_q = ~Q(visibility='global')
        scope_conditions = Q()
        if group_name:
            scope_conditions |= Q(scope_group_names__contains=[group_name])
        if user and user.is_authenticated:
            scope_conditions |= Q(scope_usernames__contains=[user.username])
        if scope_conditions:
            conditions.append(
                When(non_global_q & scope_conditions, then=Value(True)),
            )
        return Case(
            *conditions,
            default=Value(False),
            output_field=BooleanField(),
        )
    

    def get_serializer_class(self):
        if self.action in ('create', 'update', 'partial_update'):
            return DigitalWorkerCreateUpdateSerializer
        if self.action == 'retrieve':
            return DigitalWorkerRetriveSerializer
        return DigitalWorkerListSerializer
    
    def get_object(self):
        queryset = self.filter_queryset(self.get_queryset())
        lookup_value = self.kwargs[self.lookup_field]
        # isdecimal() 而非 isdigit()：防 Unicode 数字（如 '²'）isdigit()=True 但 pk 转 int
        # 抛 ValueError → 500（与 IM 机器人 profile 解析同源加固）
        if lookup_value and lookup_value.isdecimal():
            obj = get_object_or_404(queryset, pk=lookup_value)
        else:
            obj = get_object_or_404(queryset, name=lookup_value)
        self.check_object_permissions(self.request, obj)
        return obj

    def get_serializer_context(self):
        ctx = super().get_serializer_context()
        user = self.request.user
        if user.is_authenticated:
            ctx['is_sys_admin'] = AdminUser.objects.filter(
                username=user.username).exists()
            group_roles = list(
                GroupUser.objects.filter(username=user.username)
                .values_list('group_id', 'role')
            )
            ctx['user_group_ids'] = {gid for gid, _ in group_roles}
            ctx['admin_group_ids'] = {gid for gid, role in group_roles if role == 'GA'}
        else:
            ctx['is_sys_admin'] = False
            ctx['admin_group_ids'] = set()
            ctx['user_group_ids'] = set()
        return ctx

    def list(self, request, *args, **kwargs):
        """覆写列表：批量预取最新扫码绑定记录，供 bound_robot 聚合四态。

        DRF 默认 list 流程 queryset→过滤→分页→序列化，序列化在 paginate 之后，
        get_queryset/context 层拿不到"当前页对象集"，无法在 serializer 内批量
        预取（会退化为逐 worker N+1）。这里手工走一遍分页，对当前页 worker
        批量查最新 RobotOnboardingRecord 建映射，经 serializer context 传入。
        LimitOffsetPagination 未配 PAGE_SIZE 且请求无 ?limit= 时 paginate 返回
        None（不分页）——两分支都要建映射。
        """
        queryset = self.filter_queryset(self.get_queryset())
        page = self.paginate_queryset(queryset)
        obj_list = page if page is not None else list(queryset)
        latest_map = self._build_latest_onboarding_map([w.id for w in obj_list])
        from evaluate.services.dw_eval import build_eval_map
        eval_map = build_eval_map([w.id for w in obj_list if getattr(w, 'is_callable', False)])
        user_display_map = self._build_user_display_map(obj_list)
        serializer = self.get_serializer(
            obj_list, many=True,
            context={**self.get_serializer_context(),
                     'latest_onboarding_map': latest_map,
                     'eval_map': eval_map,
                     'user_display_map': user_display_map})
        if page is not None:
            return self.get_paginated_response(serializer.data)
        return Response(serializer.data)

    def retrieve(self, request, *args, **kwargs):
        """覆写详情：与列表同口径注入最新扫码绑定记录，保证 bound_robot 一致。

        默认 retrieve 的 serializer context 无 latest_onboarding_map，bound_robot
        会退化为仅看活跃 profile（对 ONLINE profile 与列表「按最新记录判定」
        不一致）——注入同一 map 后两路径共用同一聚合逻辑，列表/详情不打架。

        eval_config 由 DigitalWorkerRetriveSerializer 附加输出（口径与
        DigitalWorkerEvalConfigViewSet 一致，无配置返回空快照）。
        """
        obj = self.get_object()
        latest_map = self._build_latest_onboarding_map([obj.id])
        user_display_map = self._build_user_display_map([obj])
        serializer = self.get_serializer(
            obj,
            context={**self.get_serializer_context(),
                     'latest_onboarding_map': latest_map,
                     'user_display_map': user_display_map})
        return Response(serializer.data)

    @staticmethod
    @staticmethod
    def _build_latest_onboarding_map(worker_ids):
        """批量取每个 worker 用于 bound_robot 聚合的扫码记录（无 N+1）。

        查询实现由 E4（``SLOT_DISPLAY``）提供；未注册返回
        空映射，序列化器落既有 ``unbound`` 空态。
        """
        if not worker_ids:
            return {}
        from agent import extensions
        from agent.extensions import SLOT_DISPLAY
        provider = extensions.get(SLOT_DISPLAY)
        if provider is None:
            return {}
        return provider.batch_latest_onboarding(worker_ids=list(worker_ids))

    @staticmethod
    def _build_user_display_map(workers):
        """批量收集 scope_usernames + editable_usernames，一次查 User 表，返回 {username: last_name}。"""
        all_usernames = set()
        for w in workers:
            for uname in (w.scope_usernames or []):
                all_usernames.add(uname)
            for uname in (getattr(w, 'editable_usernames', None) or []):
                all_usernames.add(uname)
        if not all_usernames:
            return {}
        from django.contrib.auth.models import User
        return dict(
            User.objects.filter(username__in=all_usernames)
            .values_list('username', 'last_name')
        )

    def get_queryset(self):
        from agent import extensions
        from agent.extensions import SLOT_DISPLAY
        qs = DigitalWorker.objects.select_related(
            'group', 'created_by', 'category', 'signing_key')
        # 活跃机器人 profile 预取属于 IM 展示补充（E4）；未注册时不预取，
        # 序列化器按 unbound 空态输出。
        display = extensions.get(SLOT_DISPLAY)
        if display is not None:
            qs = display.prefetch_active_profiles(queryset=qs)
        qs = qs.filter(is_active=True)
        user = self.request.user
        group_name = (
            self.request.query_params.get('group_name')
            or self.request.data.get('group_name')
        )
        if user.is_authenticated:
            availability = self._get_availability_condition(user, group_name=group_name)
        else:
            availability = Value(False, output_field=BooleanField())

        # is_in_group: 数字员工所属项目组或 scope_group_names 包含当前 group_name
        if group_name:
            in_group_condition = Case(
                When(Q(group__name=group_name),
                     then=Value(True)),
                default=Value(False),
                output_field=BooleanField(),
            )
        else:
            in_group_condition = Value(False, output_field=BooleanField())

        qs = qs.annotate(
            _consul_key=Concat('group__name', Value('_'), Lower(Trim('name')),
                               output_field=CharField()),
            favorite_count=Count('favorites', distinct=True),
            is_favorited=Exists(
                DigitalWorkerFavorite.objects.filter(
                    user=user, digital_worker=OuterRef('pk'))
            ) if user.is_authenticated else Value(False, output_field=BooleanField()),
            is_available=availability,
            is_online=self._get_online_condition(),
            is_in_group=in_group_condition,
        ).annotate(
            # is_callable 依赖 is_available 和 is_online，需要在第二层 annotate 中引用
            is_callable=Case(
                When(is_available=True, is_online=True, then=Value(True)),
                default=Value(False),
                output_field=BooleanField(),
            ),
        )

        # 默认排序：我的收藏 > 本项目组 > 其他可召唤 > 不可召唤
        return qs.order_by('-is_favorited', '-is_in_group', '-is_callable', 'sort_order', '-id')

    def _get_online_names(self) -> set:
        """
        从 Consul 查询 ai_agent service 的所有实例，与 DB 中已知数字员工名称做匹配，
        返回当前健康在线的数字员工名称集合（lower-strip）。
        Consul 未配置或不可用时返回空集合，不影响接口正常响应。
        结果按请求缓存，避免重复查询。
        """
        if hasattr(self, '_online_names_cache'):
            return self._online_names_cache
        try:
            from api.platforms.consul import ConsulClient, _resolve_agent_name
            instances = ConsulClient().get_instances('ai_agent')
            if not instances:
                return set()
            # 从 DB 获取所有活跃数字员工名称（lower-strip），用于 agentid 后缀匹配
            known_names = {
                name.lower().strip()
                for name in DigitalWorker.objects.filter(is_active=True)
                                                 .values_list('name', flat=True)
            }
            online = set()
            for inst in instances:
                if not inst['is_healthy']:
                    continue
                prefix = inst['group_agent_prefix']
                # agent_name = _resolve_agent_name(prefix, known_names)
                online.add(prefix.lower().strip())
            self._online_names_cache = online
            return online
        except Exception:
            self._online_names_cache = set()
            return self._online_names_cache

    def _check_editable(self, instance):
        """校验当前用户是否有权编辑/删除该数字员工，无权时抛 403。"""
        if not user_can_edit_worker(self.request.user, instance):
            raise PermissionDenied('您没有权限编辑或删除该数字员工')

    def perform_destroy(self, instance):
        self._check_editable(instance)
        # M2M 清理（在改名前用 instance 直接清）
        instance.automated_tasks.clear()
        # 专家团成员同步清理：这里是软删除（改 is_active + 改名），不会触发外键
        # CASCADE。不清的话团队会一直挂着一个已停用员工，每次触发都整体失败；
        # 清理后团队允许暂时为空，触发时按「零团队成员」继续（见 spec）。
        # 注意：后台直接改 is_active=False 的停用不清理，仍按成员不可用整体失败。
        ExpertTeamMember.objects.filter(digital_worker=instance).delete()
        # 涉及的 evaluate template 也需要删除
        try:
            from evaluate.models import EvalTemplate
            EvalTemplate.objects.filter(
                digital_worker_name=instance.name,
                type='agent').delete()
        except Exception as e:
            logger.exception(f"[digital_worker] delete evaluate template failed: {e}")
        instance.is_active = False
        instance.name = f"{instance.name}_deprecated_{uuid.uuid4().hex[:5]}"
        instance.save(update_fields=['is_active', 'name'])

        
    def _save_with_skills(self, request, save_func, default_name=''):
        """skills 型 worker 公共流程：校验 -> 保存 -> 异步处理。非 skills 流程返回 None。"""
        skills = request.data.get('skills')
        worker_type = request.data.get('worker_type', 'default').strip()
        if not (skills and worker_type == 'skills'):
            return None

        if not isinstance(skills, list) or len(skills) == 0:
            return Response({'detail': 'skills 必须为非空列表'}, status=400)
        digital_worker_id = request.data.get('name', '').strip() or default_name
        if not digital_worker_id:
            return Response({'detail': 'digital_worker_id 不能为空'}, status=400)

        # 捕获旧 skills（此时仍带文件存储 url）；save_func 会用无 url 的提交值覆盖 DB，
        # 传给异步任务用于合并，避免本轮失败的技能把上轮成功的 url 冲掉。
        old_worker = DigitalWorker.objects.filter(name=digital_worker_id).first()
        old_skills = old_worker.skills if old_worker else []

        response = save_func()
        if response.status_code >= 400:
            return response

        from agent.tasks import process_hosted_worker_skills
        group_name = request.data.get('group_name', '').strip()
        cli = request.data.get('cli', 'claudecode').strip()
        django_request = request._request if hasattr(request, '_request') else request
        access_token = django_request.COOKIES.get('ACCESS_TOKEN', '')
        auth_user = getattr(request.user, 'username', '')
        process_hosted_worker_skills.delay(
            digital_worker_id, skills, group_name, access_token, auth_user, cli, old_skills)
        return response

    def create(self, request, *args, **kwargs):
        if "name" in request.data:
            name = request.data["name"].strip()
            if DigitalWorker.objects.filter(
                name__iexact=name, is_active=True).exists():
                return Response(
                    {'error': f'该 {name} 的数字员工已存在,请更换ID后重试'},
                    status=400
                )
            if name and name.isdigit():
                return Response(
                    {'error': '数字员工ID不能为纯数字'},
                    status=400
                )

        response = self._save_with_skills(
            request, lambda: super(DigitalWorkerViewSet, self).create(request, *args, **kwargs))
        if response is not None:
            return response
        return super(DigitalWorkerViewSet, self).create(request, *args, **kwargs)
    
    def update(self, request, *args, **kwargs):
        instance = self.get_object()
        self._check_editable(instance)
        if "name" in request.data:
            name = request.data["name"].strip()
            if DigitalWorker.objects.filter(
                name__iexact=name, is_active=True).exclude(pk=instance.pk).exists():
                return Response(
                    {'error': f'该 {name} 的数字员工已存在,请更换ID后重试'},
                    status=400
                )
            if name and name.isdigit():
                return Response(
                    {'error': '数字员工ID不能为纯数字'},
                    status=400
                )

        response = self._save_with_skills(
            request, lambda: super(DigitalWorkerViewSet, self).update(request, *args, **kwargs),
            default_name=instance.name)
        if response is not None:
            return response
        return super(DigitalWorkerViewSet, self).update(request, *args, **kwargs)
        
    def perform_create(self, serializer):
        # 如果系统管理员已通过 created_by_username 指定了创建者，则不覆盖
        if serializer.validated_data.get('created_by'):
            serializer.save()
        else:
            serializer.save(created_by=self.request.user)
        self._save_eval_config(serializer.instance, is_create=True)

    def perform_update(self, serializer):
        serializer.save()
        self._save_eval_config(serializer.instance, is_create=False)

    def _save_eval_config(self, worker, is_create=False):
        """统一接口：随数字员工创建/编辑保存评测配置。

        请求含 eval_config → upsert（含 langfuse 凭证 + 审计）；
        创建时未含 → 绑定默认模板（AC-39）。
        """
        from rest_framework.serializers import ValidationError
        from evaluate.serializers import _validate_items
        from evaluate.services.dw_eval import apply_default_template, upsert_eval_config
        operator = self.request.user if self.request.user.is_authenticated else None
        eval_payload = self.request.data.get('eval_config')
        if eval_payload:
            items = eval_payload.get('config_snapshot')
            if items is not None:
                items, err = _validate_items(items)
                if err:
                    raise ValidationError({'eval_config': err})
                eval_payload['config_snapshot'] = items
            upsert_eval_config(worker.id, eval_payload, operator=operator)
        elif is_create:
            apply_default_template(worker.id, operator=operator)

    @action(detail=True, methods=['post'], url_path='toggle-favorite', 
            permission_classes=[IsAuthenticated, ])
    def toggle_favorite(self, request, pk=None):
        """收藏 / 取消收藏 toggle"""
        worker = self.get_object()
        fav, created = DigitalWorkerFavorite.objects.get_or_create(
            user=request.user, digital_worker=worker)
        if not created:
            fav.delete()
        favorite_count = DigitalWorkerFavorite.objects.filter(
            digital_worker=worker).count()

        # 广播收藏状态变更（组名与 consul watch 保持一致：WORKER_GROUP_PREFIX）
        channel_layer = get_channel_layer()
        if channel_layer:
            async_to_sync(channel_layer.group_send)(
                WORKER_GROUP_PREFIX,
                {
                    'type': 'send_data',
                    'message': {
                        'event': 'digital_worker_status',
                        'sub_event': 'favorite_toggle',
                        'workers': [{
                            'id': worker.id,
                            'name': worker.name,
                            'favorite_count': favorite_count,
                        }],
                        # 收藏只影响操作者本人的 suggest 排序
                        'affected_group_names': [],
                        'affected_usernames': [request.user.username],
                        'affects_all': False,
                        'timestamp': timezone.now().isoformat(),
                    },
                }
            )

        return Response({
            'is_favorited': created,
            'favorite_count': favorite_count,
        })

    @action(detail=True, methods=['post'], url_path='review')
    def review(self, request, pk=None):
        """管理员审核全局可见的数字员工（approve / reject）"""
        # 权限检查：仅管理员
        if not AdminUser.objects.filter(username=request.user.username).exists():
            return Response({'error': '仅管理员可执行审核操作'}, status=403)

        worker = self.get_object()
        review_action = request.data.get('action')
        if review_action not in ('approve', 'reject'):
            return Response({'error': 'action 必须为 approve 或 reject'}, status=400)
        if worker.visibility != 'global' or worker.review_status != 'pending':
            return Response(
                {'error': '仅 visibility=global 且 review_status=pending 的记录可审核'},
                status=400)

        worker.review_status = 'approved' if review_action == 'approve' else 'rejected'
        worker.reviewed_by = request.user
        worker.reviewed_at = timezone.now()
        worker.save(update_fields=['review_status', 'reviewed_by', 'reviewed_at'])

        # 重新从带注解的 queryset 中获取对象，确保序列化器所需的注解字段存在
        worker = self.get_queryset().get(pk=worker.pk)
        serializer = DigitalWorkerListSerializer(worker)
        return Response(serializer.data)

    @action(detail=False, methods=['get'], url_path='pending-reviews')
    def pending_reviews(self, request):
        """管理员获取待审核的全局数字员工列表"""
        if not AdminUser.objects.filter(username=request.user.username).exists():
            return Response({'error': '仅管理员可查看待审核列表'}, status=403)
        # 使用带注解的 queryset，确保 favorite_count / is_favorited / is_available 字段存在
        qs = self.get_queryset().filter(
            visibility='global', review_status='pending',
        ).order_by('-created_at')
        serializer = DigitalWorkerListSerializer(qs, many=True)
        return Response(serializer.data)

    @action(detail=True, methods=['get'], url_path='agent_detail',
            permission_classes=[
                IsAuthenticated,
                InGroupPermission |  DepartmentAdminPermission | SystemAdminPermission | BugAgentSessionPermission])
    def agent_detail(self, request, pk=None):
        """刷新数字员工的 agent_detail 并返回"""
        worker = self.get_object()
        if not worker.agent_url:
            return Response({'error': '该数字员工未配置 agent_url'}, status=400)

        try:
            data = fetch_agent_detail(worker)
        except (httpx.HTTPStatusError, httpx.RequestError) as exc:
            return Response(
                {'error': f'Agent 服务不可用: {exc}'},
                status=502,
            )
        except Exception as exc:
            return Response(
                {'error': f'刷新 agent_detail 失败: {exc}'},
                status=502,
            )

        worker.agent_detail = data
        worker.save(update_fields=['agent_detail'])
        return Response(data)


    @action(detail=True, methods=['get'], url_path='token',
            permission_classes=[
                IsAuthenticated,
                InGroupPermission | DepartmentAdminPermission | SystemAdminPermission])
    def token(self, request, pk=None):
        """签发并返回该数字员工的下发令牌（RS256 JWT），供调试/手动调用使用。

        用该员工所属组 active 私钥签发，含 iss/sub/group/scopes/iat/exp。
        """
        worker = self.get_object()
        jwt_token = signing.sign_task_token(worker)
        return Response({
            'token': jwt_token,
            'token_type': 'Bearer',
            'expires_in': int(getattr(settings, 'TOKEN_TTL_SECONDS', 300)),
        })
        
    @action(detail=False, methods=['post'], url_path='private-key',
            permission_classes = [IsAuthenticated, BugAgentSessionPermission | SystemAdminPermission])
    def private_key(self, request, pk=None):
        group_names = request.data.get('group_names')
        # 不传入 group_names 时返回所有项目组的私钥
        if group_names is None:
            groups = list(Group.objects.all())
        elif isinstance(group_names, list):
            lowered = [str(n).lower() for n in group_names]
            groups = list(Group.objects.filter(name__in=lowered))
            found = {g.name for g in groups}
            for miss in set(lowered) - found:
                logger.warning('[Signing] 批量私钥：项目组不存在 name=%s', miss)
        else:
            return Response({'error': 'group_names 必须为列表'}, status=400)

        # 一次性取已存在的 active 密钥（不存在的组不生成，直接跳过）
        group_ids = [g.id for g in groups]
        id_to_name = {g.id: g.name for g in groups}
        keys = PlatformSigningKey.objects.filter(
            group_id__in=group_ids, is_active=True).order_by('created_at')

        result = {}
        for key in keys:
            name = id_to_name.get(key.group_id)
            if name is None:
                continue
            private_pem = signing._decrypt_private_key(key.private_key_encrypted)
            result[name] = {
                'kid': key.kid,
                'private_key_pem': private_pem.decode('utf-8'),
                'alg': 'RS256',
            }
        return Response({'keys': result})

    def _resolve_manual_payload(self, request):
        """解析 generate-doc 请求，返回 (payload, error_response)。

        error_response 非空时调用方应直接返回它（参数/权限/存在性校验失败）。
        payload 含 name/current_doc/agent_url/agent_detail，供同步与流式两路复用。
        """
        name = (request.data.get('name') or '').strip()
        raw_id = request.data.get('id') or ''
        id = raw_id.strip() if isinstance(raw_id, str) else str(raw_id)
        if not name:
            return None, Response(
                {'success': False, 'error_code': 'invalid_params',
                 'message': 'name 不能为空'}, status=400)

        # 有 id 视为编辑既有员工：按 id 定位并校验编辑权限；无则报错
        # 无 id 视为新建：name 不能与已有员工冲突（name 全局唯一）
        if id:
            worker = DigitalWorker.objects.filter(id=id).first()
            if not worker:
                return None, Response(
                    {'success': False, 'error_code': 'not_found',
                     'message': '该数字员工不存在，请检查 ID 后重试'}, status=400)
            if not user_can_edit_worker(request.user, worker):
                raise PermissionDenied('您没有权限为该数字员工生成说明书')
        else:
            worker = None
            if DigitalWorker.objects.filter(name=name).exists():
                return None, Response(
                    {'success': False, 'error_code': 'name_conflict',
                     'message': f'名称「{name}」已存在，请更换后重试'}, status=400)

        current_doc = (request.data.get('current_doc') or '').strip()
        req_agent_url = (request.data.get('agent_url') or '').strip()
        agent_url = req_agent_url or (worker.agent_url if worker else '')
        # agent_detail 优先取 DB 存量；无存量再按 agent_url 实时拉取（失败回退空）
        agent_detail = (worker.agent_detail if worker else {}) or {}
        if not agent_detail and agent_url:
            try:
                if worker:
                    agent_detail = fetch_agent_detail(worker, agent_url)
                else:
                    # 新建态无落库 worker：用请求参数临时构造签名上下文
                    agent_detail = fetch_agent_detail_by_params(
                        agent_url, name=name,
                        auth_enabled=bool(request.data.get('auth_enabled')),
                        group_name=(request.data.get('group_name') or '').strip(),
                        signing_key_id=request.data.get('signing_key'))
            except Exception as exc:
                logger.info('[GenerateDoc] 拉取 agent_detail 失败: %s', exc)
        payload = {
            'name': name,
            'current_doc': current_doc or (worker.manual if worker else ''),
            'agent_url': agent_url,
            'agent_detail': agent_detail,
            'skills': (worker.skills if worker else request.data.get('skills')) or [],
        }
        return payload, None

    @action(detail=False, methods=['post'], url_path='generate-doc')
    def generate_doc(self, request):
        """场景 B：基于表单信息同步生成说明书，不落库、不缓存。"""
        from agent.utils.dw_content import generate_manual

        payload, error = self._resolve_manual_payload(request)
        if error is not None:
            return error

        timeout = getattr(settings, 'DW_DOC_GEN_TIMEOUT', 15)
        try:
            status_, doc, reason = generate_manual(payload, timeout=timeout)
        except Exception as exc:
            logger.warning('[GenerateDoc] 生成失败: %s', exc)
            return Response(
                {'success': False, 'error_code': 'generate_failed',
                 'message': '生成失败，请稍后重试'}, status=200)

        if status_ == 'insufficient':
            return Response(
                {'success': False, 'error_code': 'insufficient_source',
                 'message': '信息不足，请补充名称及能力信息后重试'}, status=400)
        if status_ != 'ok':
            return Response(
                {'success': False, 'error_code': 'invalid_output',
                 'message': '生成内容不符合规范，请重试'}, status=200)
        return Response({'success': True, 'doc': doc})

    @action(detail=False, methods=['post'], url_path='generate-doc-stream')
    def generate_doc_stream(self, request):
        """场景 B 流式版：SSE 逐段返回说明书（打字机效果），不落库、不缓存。

        SSE 事件：`delta`(content 增量) → 末尾 `done`(valid/reason/length)；
        异常发 `error`。校验事后进行，前端据 `done.valid` 决定保留或丢弃。
        """
        from agent.utils.dw_content import has_manual_source, stream_manual

        payload, error = self._resolve_manual_payload(request)
        if error is not None:
            return error
        if not has_manual_source(payload):
            return Response(
                {'success': False, 'error_code': 'insufficient_source',
                 'message': '信息不足，请补充名称及能力信息后重试'}, status=400)

        # 异步生成器：ASGI 下逐块 flush（同步生成器会被整段缓冲）；
        # LLM 为同步阻塞流，用 sync_to_async 把每次读 offload 到线程池
        async def event_stream():
            gen = stream_manual(payload)
            try:
                while True:
                    item = await sync_to_async(next)(gen, _STREAM_END)
                    if item is _STREAM_END:
                        break
                    if isinstance(item, dict):
                        yield _sse_event({'event': 'done', **item})
                    else:
                        yield _sse_event({'event': 'delta', 'content': item})
            except Exception as exc:
                logger.warning('[GenerateDocStream] 生成失败: %s', exc)
                yield _sse_event({'event': 'error', 'message': '生成失败，请稍后重试'})

        response = StreamingHttpResponse(
            event_stream(), content_type='text/event-stream; charset=utf-8')
        response['Cache-Control'] = 'no-cache, no-transform'
        response['X-Accel-Buffering'] = 'no'
        return response



    @action(detail=False, methods=['get'], url_path='suggest',
            permission_classes=[IsAuthenticated])
    def suggest(self, request):
        """@下拉框建议列表：本组+最近使用优先，其余在后，通过 section 字段区分分界"""
        user = request.user

        # 最近使用的 worker id 集合
        recent_ids = set(
            SessionDigitalWorker.objects
            .filter(created_by=user, digital_worker__is_active=True)
            .order_by('-updated_at')
            .values_list('digital_worker_id', flat=True)[:20]
        )

        # 复用 get_queryset（含 is_in_group、is_callable 等全部注解）
        qs = self.get_queryset().filter(is_callable=True).annotate(
            last_summoned_at=Max(
                'sessiondigitalworker__updated_at',
                filter=Q(sessiondigitalworker__created_by=user),
            ),
        ).order_by('-is_in_group', F('last_summoned_at').desc(nulls_last=True),
                   '-is_favorited', '-is_callable', 'sort_order')

        obj_list = list(qs)
        user_display_map = self._build_user_display_map(obj_list)
        serializer = self.get_serializer(
            obj_list, many=True,
            context={**self.get_serializer_context(),
                     'user_display_map': user_display_map})
        data = serializer.data

        # 添加 section 标志位：本组或最近使用 = prioritized
        for item in data:
            item['section'] = 'prioritized' if (
                item.get('is_in_group') or item['id'] in recent_ids
            ) else 'others'
        return Response(data)
    
    @action(detail=False, methods=['get'], url_path='recent',
            permission_classes=[IsAuthenticated])
    def recent(self, request):
        """返回当前用户最近使用的 10 个数字员工"""
        worker_ids = list(
            SessionDigitalWorker.objects
            .filter(created_by=request.user, digital_worker__is_active=True)
            .order_by('-updated_at')
            .values_list('digital_worker_id', flat=True)[:10]
        )
        if not worker_ids:
            return Response([])

        qs = self.get_queryset().filter(pk__in=worker_ids)
        worker_map = {w.pk: w for w in qs}
        ordered = [worker_map[wid] for wid in worker_ids if wid in worker_map]

        user_display_map = self._build_user_display_map(ordered)
        serializer = self.get_serializer(
            ordered, many=True,
            context={**self.get_serializer_context(),
                     'user_display_map': user_display_map})
        return Response(serializer.data)


class GroupDigitalWorkerViewSet(DigitalWorkerViewSet):
    
    def get_queryset(self):
        if "group_name" not in self.request.query_params:
            raise Http404("group_name is required")
        queryset = super().get_queryset()
        group_name = self.request.query_params.get("group_name")
        username = self.request.user.username
        # 非 global：scope_group_names 或 scope_usernames 命中即可见
        scope_q = Q(scope_group_names__contains=group_name) | Q(scope_usernames__contains=username)
        qs = queryset.filter(~Q(visibility='global'), is_active=True).filter(scope_q)
        common = self.request.query_params.get("common", False)
        if common in ["true", True]:
            qs = qs | DigitalWorker.objects.filter(is_active=True, visibility="global")
        return qs.distinct()   
       

class OrchestrationDigitalWorkerViewSet(mixins.ListModelMixin, viewsets.GenericViewSet):
    """编排 Agent 专用的轻量数字员工列表接口，仅返回必要字段。"""
    serializer_class = OrchestrationDigitalWorkerSerializer
    pagination_class = LimitOffsetPagination
    permission_classes = [IsAuthenticated, SystemAdminPermission | BugAgentSessionPermission]

    def _get_online_names(self) -> set:
        if hasattr(self, '_online_names_cache'):
            return self._online_names_cache
        try:
            from api.platforms.consul import ConsulClient
            instances = ConsulClient().get_instances('ai_agent')
            if not instances:
                self._online_names_cache = set()
                return self._online_names_cache
            online = set()
            for inst in instances:
                if not inst['is_healthy']:
                    continue
                online.add(inst['group_agent_prefix'].lower().strip())
            self._online_names_cache = online
            return online
        except Exception:
            self._online_names_cache = set()
            return self._online_names_cache

    def get_queryset(self):
        qs = DigitalWorker.objects.select_related(
            'group', 'signing_key', 'category').filter(is_active=True)
        group_name = self.request.query_params.get('group_name')
        name = self.request.query_params.get('name')
        if group_name:
            qs = qs.filter(group__name=group_name)
        if name:
            qs = qs.filter(name=name)

        online_names = self._get_online_names()
        if not online_names:
            return qs.none()

        qs = qs.annotate(
            _consul_key=Concat('group__name', Value('_'), Lower(Trim('name')),
                               output_field=CharField()),
            is_online=Case(
                When(_consul_key__in=online_names, then=Value(True)),
                default=Value(False),
                output_field=BooleanField(),
            ),
        ).filter(is_online=True)
        return qs


class SessionDigitalWorkerViewSet(viewsets.ModelViewSet):
    """会话召唤数字员工记录 CRUD 接口"""
    queryset = SessionDigitalWorker.objects.all()
    serializer_class = SessionDigitalWorkerSerializer
    filterset_class = SessionDigitalWorkerFilter
    permission_classes = [IsAuthenticated]

    def perform_create(self, serializer):
        user = self.request.user
        digital_worker = serializer.validated_data.get('digital_worker')
        obj, created = SessionDigitalWorker.objects.get_or_create(
            digital_worker=digital_worker,
            created_by=user,
        )
        if not created:
            obj.save()  # 触发 auto_now 刷新 updated_at
        serializer.instance = obj
        
        
class DWMonitorViewSet(
                   mixins.ListModelMixin,
                   viewsets.GenericViewSet):
    """数字员工监控配置接口
    """
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT
    serializer_class = DigitalWorkerMonitorConfigSerializer
    pagination_class = LimitOffsetPagination
    filterset_class = DigitalWorkerMonitorFilter
    lookup_field = 'pk'

    def get_queryset(self):
        if "group_name" not in self.request.query_params:
            raise Http404("group_name is required")
        queryset = DigitalWorker.objects.select_related(
            'group', 'monitor_config').filter(is_active=True)
        group_name = self.request.query_params.get("group_name")
        return (
            queryset.filter(group__name=group_name)
            .annotate(has_config=Case(
                When(monitor_config__isnull=False, then=Value(1)),
                default=Value(0),
                output_field=BooleanField(),
            ))
            .order_by('-has_config', '-id')
        )

    def _build_list_item(self, worker, user):
        """构建 list/retrieve 返回的单条数据结构。"""
        config = worker.monitor_config if hasattr(worker, 'monitor_config') else None
        return {
            'agent_id': worker.pk,
            'agent_name': worker.name,
            'display_name': worker.display_name,
            'group_name': worker.group.name if worker.group else None,
            'config': DigitalWorkerMonitorConfigSerializer(config).data if config else None,
            'updated_at': config.updated_at.isoformat() if config else None,
        }

    def list(self, request, *args, **kwargs):
        queryset = self.filter_queryset(self.get_queryset())
        page = self.paginate_queryset(queryset)
        items = page if page is not None else queryset
        data = [self._build_list_item(w, request.user) for w in items]
        if page is not None:
            return self.get_paginated_response(data)
        return Response(data)


    @action(detail=False, methods=['post'], url_path='batch_destroy')
    def batch_destroy(self, request, *args, **kwargs):
        """批量删除"""
        group_name = request.data.get('group_name')
        if not group_name:
            return Response({'error': 'group_name 为必填字段'}, status=status.HTTP_400_BAD_REQUEST)
        agent_ids = request.data.get('agent_ids', [])
        if not agent_ids or not isinstance(agent_ids, list):
            return Response({'error': 'agent_ids 为必填数组'}, status=status.HTTP_400_BAD_REQUEST)

        DigitalWorkerMonitorConfig.objects.filter(
            digital_worker__in=agent_ids, digital_worker__group__name=group_name).delete()
        return Response(status=status.HTTP_204_NO_CONTENT)


    @action(detail=False, methods=['post'], url_path='batch_config')
    def batch_config(self, request):
        group_name = request.data.get('group_name')
        if not group_name:
            return Response({'error': 'group_name 为必填字段'}, status=status.HTTP_400_BAD_REQUEST)
        items = request.data.get('items', [])
        if not items or not isinstance(items, list):
            return Response({'error': 'items 为必填数组'}, status=status.HTTP_400_BAD_REQUEST)

        agent_ids = [item.get('agent_id') for item in items]
        workers_map = {
            w.pk: w for w in DigitalWorker.objects.filter(
                pk__in=agent_ids, is_active=True, group__name=group_name).select_related('group')
        }

        errors = []
        validated = []
        for idx, item in enumerate(items):
            agent_id = item.get('agent_id')
            if not agent_id:
                errors.append({'index': idx, 'error': 'agent_id 缺失'})
                continue
            worker = workers_map.get(agent_id)
            if not worker:
                errors.append({'index': idx, 'agent_id': agent_id, 'error': '数字员工不存在'})
                continue
            ser = DigitalWorkerMonitorConfigSerializer(data=item)
            if not ser.is_valid():
                errors.append({'index': idx, 'agent_id': agent_id, 'error': ser.errors})
                continue
            validated.append((worker, ser.validated_data))

        if errors:
            return Response({'errors': errors}, status=status.HTTP_400_BAD_REQUEST)

        existing_configs = {
            c.digital_worker_id: c
            for c in DigitalWorkerMonitorConfig.objects.filter(
                digital_worker_id__in=[w.pk for w, _ in validated])
        }

        to_create = []
        to_update = []
        for worker, v in validated:
            defaults = {
                'enabled': v.get('enabled', False),
                'alert_type': v.get('alert_type', 'offline'),
                'cooldown_minutes': v.get('cooldown_minutes', 5),
                'repeat_minutes': v.get('repeat_minutes', 60),
                'channels': v.get('channels', []),
                'updated_by': request.user,
            }
            config = existing_configs.get(worker.pk)
            if config:
                for k, val in defaults.items():
                    setattr(config, k, val)
                to_update.append(config)
            else:
                to_create.append(
                    DigitalWorkerMonitorConfig(digital_worker=worker, **defaults))

        with transaction.atomic():
            if to_create:
                DigitalWorkerMonitorConfig.objects.bulk_create(to_create)
            if to_update:
                DigitalWorkerMonitorConfig.objects.bulk_update(
                    to_update,
                    ['enabled', 'alert_type', 'cooldown_minutes',
                     'repeat_minutes', 'channels', 'updated_by'])

        updated_ids = [w.pk for w, _ in validated]
        workers = DigitalWorker.objects.select_related('group', 'monitor_config').filter(pk__in=updated_ids)
        data = [self._build_list_item(w, request.user) for w in workers]
        return Response(data)

    # ── test_channel ─────────────────────────────────────────────────
    @action(detail=False, methods=['post'], url_path='test-channel')
    def test_channel(self, request):
        agent_id = request.data.get('agent_id')
        group_name = request.data.get('group_name')
        # if not agent_id:
        #     return Response({'error': 'agent_id 字段必填'}, status=status.HTTP_400_BAD_REQUEST)
        channel = request.data.get('channel')
        if not channel or not isinstance(channel, dict):
            return Response({'error': 'channel 字段必填，需为对象'}, status=status.HTTP_400_BAD_REQUEST)

        worker = get_object_or_404(
            DigitalWorker.objects.select_related('group', 'monitor_config').filter(is_active=True),
            pk=agent_id, group__name=group_name)

        # config = worker.monitor_config if hasattr(worker, 'monitor_config') else None
        # if config is None:
        #     config = DigitalWorkerMonitorConfig(digital_worker=worker)
        #     config.last_offline_at = timezone.now()
        #     worker.monitor_config = config

        ok, err = send_offline_alert(worker, channel, is_test=True)
        return Response({'ok': ok, 'error': err})
    
    
# class GroupPrivateKeysView(APIView):
#     """POST /agent/signing-key/private-keys —— 批量返回项目组私钥字典。

#     入参 JSON：``{"group_names": ["team-a", "team-b"]}``。
#     出参 JSON：``{"keys": {"team-a": {"kid", "private_key_pem", "alg"}, ...}}``。
#     仅集群内部源 IP 网段可访问，外部返回 403。
#     """
#     permission_classes = [IsAuthenticated, BugAgentSessionPermission | SystemAdminPermission]

#     def post(self, request, *args, **kwargs):
#         ip = get_client_ip(request)
#         if not _is_internal(ip):
#             logger.warning('[Signing] 批量私钥接口拒绝外部访问 ip=%s', ip)
#             return Response({'error': 'forbidden'}, status=403)

#         group_names = request.data.get('group_names')
#         if not isinstance(group_names, list):
#             return Response({'error': 'group_names 必须为列表'}, status=400)

#         result = {}
#         for name in group_names:
#             group = Group.objects.filter(name=str(name).lower()).first()
#             if group is None:
#                 logger.warning('[Signing] 批量私钥：项目组不存在 name=%s', name)
#                 continue
#             key = signing.get_or_create_active_key(group)
#             private_pem = signing._decrypt_private_key(key.private_key_encrypted)
#             result[group.name] = {
#                 'kid': key.kid,
#                 'private_key_pem': private_pem.decode('utf-8'),
#                 'alg': 'RS256',
#             }
#         return Response({'keys': result})

    

def test_digital_worker_page(request):
    """Serve the digital worker test page."""
    from django.shortcuts import render as django_render
    from django.middleware.csrf import get_token
    get_token(request)  # 确保设置 csrftoken cookie
    return django_render(request, "test_digital_worker.html")


class SkillDigitalWorkerCallbackView(APIView):
    """POST /api/skill_digital_worker/callback
    接收主 Agent 回调：创建状态 + 原因，回填 agent_url + sandbox_id。
    成功时触发 consul 注册（via post_save signal）。
    """
    permission_classes = [IsAuthenticated, BugAgentSessionPermission | SystemAdminPermission]

    def post(self, request):
        digital_worker_id = (request.data.get('digital_worker_id') or '').strip()
        status_val = (request.data.get('status') or '').strip()
        reason = (request.data.get('reason') or '').strip()
        agent_url = (request.data.get('agent_url') or '').strip()
        sandbox_id = (request.data.get('sandbox_id') or '').strip()

        if not digital_worker_id:
            return Response({'detail': 'digital_worker_id 不能为空'}, status=400)

        try:
            worker = DigitalWorker.objects.get(name=digital_worker_id, worker_type='skills')
        except DigitalWorker.DoesNotExist:
            return Response({'detail': '未找到对应的 skills 数字员工'}, status=404)
        worker.agent_url = agent_url
        worker.sandbox_id = sandbox_id
        worker.sandbox_status = status_val
        worker.sandbox_error = reason

        # try:
        #     headers = signing.build_auth_header(worker)
        #     resp = httpx.get(agent_url, headers=headers, timeout=10)
        #     resp.raise_for_status()
        #     worker.agent_detail = resp.json()
        # except Exception as exc:
        #     logger.warning('[SkillDWCallback] 获取 agent_detail 失败: %s', exc)

        worker.save(update_fields=['agent_url', 'sandbox_id', 'sandbox_status', 'sandbox_error'])
        return Response({
            'status': 'ok',
            'digital_worker_id': digital_worker_id,
        })
