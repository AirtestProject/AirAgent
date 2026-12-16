from rest_framework import viewsets
from rest_framework.response import Response
from rest_framework import status
from rest_framework.pagination import LimitOffsetPagination
from django.shortcuts import get_object_or_404

from api.models import Group
from api.permissions import DepartmentAdminPermission, InGroupPermission, IsAuthenticated, ReadOnlyPermission, SystemAdminPermission
from agent.models import ConnectorCategory, ConnectorEnabled
from agent.serializers import ConnectorCategorySerializer, ConnectorEnabledSerializer
from agent.filters import ConnectorEnabledFilter


class ConnectorCategoryViewSet(viewsets.ModelViewSet):
    """连接器类别管理 — 系统管理员可写，全员可读；列表返回时附带当前用户/组的启用状态"""
    queryset = ConnectorCategory.objects.filter(is_active=True).order_by('sort_order')
    serializer_class = ConnectorCategorySerializer
    permission_classes = [IsAuthenticated, ReadOnlyPermission | SystemAdminPermission]
    pagination_class = LimitOffsetPagination

    def perform_destroy(self, instance):
        instance.is_active = False
        instance.save(update_fields=['is_active'])

    def list(self, request, *args, **kwargs):
        response = super().list(request, *args, **kwargs)
        user = request.user
        group_name = request.query_params.get('group_name')

        private_map = dict(
            ConnectorEnabled.objects.filter(
                scope='private', user=user, is_active=True
            ).values_list('category_id', 'metadata')
        )
        project_map = {}
        if group_name:
            project_map = dict(
                ConnectorEnabled.objects.filter(
                    scope='project', group__name=group_name, is_active=True
                ).values_list('category_id', 'metadata')
            )

        results = response.data.get(
            'results', response.data) if isinstance(response.data, dict) else response.data
        for item in results:
            cat_id = item['id']
            item['private_enabled'] = cat_id in private_map
            item['private_metadata'] = private_map.get(cat_id, {})
            item['project_enabled'] = cat_id in project_map
            item['project_metadata'] = project_map.get(cat_id, {})

        return response


class ConnectorEnabledViewSet(viewsets.ModelViewSet):
    """连接器启用/禁用管理 — 单接口通过 is_active 控制"""
    serializer_class = ConnectorEnabledSerializer
    permission_classes = [IsAuthenticated, InGroupPermission | SystemAdminPermission | DepartmentAdminPermission]
    pagination_class = LimitOffsetPagination
    filterset_class = ConnectorEnabledFilter
    http_method_names = ['get', 'post', 'head', 'options']

    def get_queryset(self):
        qs = ConnectorEnabled.objects.select_related('category').all()
        scope = self.request.query_params.get('scope')
        if scope == 'private':
            qs = qs.filter(user=self.request.user)
        return qs

    def create(self, request, *args, **kwargs):
        """启用/禁用连接器：通过 is_active 字段控制"""
        scope = request.data.get('scope', 'private')
        category_id = request.data.get('category')
        metadata = request.data.get('metadata', {})
        is_active = request.data.get('is_active', True)

        if scope == 'project':
            group_name = request.data.get('group_name')
            group = get_object_or_404(Group, name=group_name)
            lookup = {'category_id': category_id, 'scope': scope, 'group': group}
        else:
            lookup = {'category_id': category_id, 'scope': scope, 'user': request.user}

        instance, _ = ConnectorEnabled.objects.update_or_create(
            **lookup, defaults={'is_active': is_active, 'metadata': metadata, 'created_by': request.user})
        serializer = self.get_serializer(instance)
        return Response(serializer.data, status=status.HTTP_200_OK)
