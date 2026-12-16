"""
Django REST Framework views for the skills platform proxy.

These views proxy requests from the frontend to the configured skill platform
backend, adapting URLs, headers, and response formats via the Provider abstraction.
"""

import logging

from asgiref.sync import async_to_sync
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from api.platforms.proxy import proxy_api_request
from api.platforms.skills.processing import (
    _process_skills, convert_offset_limit_to_page,
)
from api.platforms.skills.provider import get_skills_provider, NoneProvider

logger = logging.getLogger(__name__)


class SkillsListView(APIView):
    """技能列表接口 — 代理访问技能平台，可注入启用状态。"""
    permission_classes = [IsAuthenticated]

    def get(self, request):
        search = request.query_params.get('search', None)
        category = request.query_params.get('category', None)
        offset = int(request.query_params.get('offset', 0))
        limit = min(int(request.query_params.get('limit', 20)), 100)
        group_name = request.query_params.get('group_name', None)
        default_mount = request.query_params.get('default_mount', None)
        enabled = request.query_params.get('enabled', None)

        # Pure local queries — no remote call needed
        if group_name and (default_mount is not None or enabled == 'true'):
            return self._filter_from_local(request, group_name, default_mount, search, offset, limit)

        if group_name and enabled == 'false':
            return self._filter_disabled(request, group_name, search, category, offset, limit)

        # Default: proxy to remote platform
        provider = get_skills_provider()
        if isinstance(provider, NoneProvider):
            return Response({'total': 0, 'items': []})

        page = convert_offset_limit_to_page(offset, limit)
        b_site_url = provider.proxy_url('skills_list')
        params = provider.proxy_params('skills_list',
                                       page=page, limit=limit,
                                       search=search, category=category,
                                       group_name=group_name or '')

        response = proxy_api_request(
            request=request, url=b_site_url, method='GET',
            params=params, headers=provider.proxy_headers(),
            error_message="获取技能列表失败")

        # Normalise response envelope
        try:
            if hasattr(response, 'data') and isinstance(response.data, dict):
                response.data = provider.proxy_unwrap(response.data)
        except Exception as exc:
            logger.error("获取技能列表失败: %s", exc)
            return Response({'error': f'获取技能列表失败: {exc}'}, status=502)

        if not group_name:
            return response

        # Annotate with enabled state
        if hasattr(response, 'data') and isinstance(response.data, dict):
            items = response.data.get('items', [])
            enabled_map = self._get_enabled_map(group_name)
            for item in items:
                self._annotate_item(item, enabled_map)

        return response

    # ------------------------------------------------------------------

    @staticmethod
    def _get_enabled_map(group_name):
        from agent.models import SkillEnabled
        enabled_map = {}
        for row in SkillEnabled.objects.filter(
            group__name=group_name
        ).values('skill_id', 'id', 'default_mount', 'description'):
            enabled_map[row['skill_id']] = row
        return enabled_map

    @staticmethod
    def _annotate_item(item, enabled_map):
        skill_id = item.get('id', '')
        enabled_info = enabled_map.get(skill_id)
        if enabled_info:
            item['enabled'] = True
            item['default_mount'] = enabled_info['default_mount']
            item['skill_enabled_id'] = enabled_info['id']
            item['mount_label'] = '默认挂载' if enabled_info['default_mount'] else '斜杠调用'
            if enabled_info['description']:
                item['local_description'] = enabled_info['description']
        else:
            item['enabled'] = False
            item['default_mount'] = None
            item['skill_enabled_id'] = None
            item['mount_label'] = None
        return item

    def _filter_disabled(self, request, group_name, search, category, offset, limit):
        from agent.models import SkillEnabled

        enabled_ids = set(
            SkillEnabled.objects.filter(group__name=group_name)
            .values_list('skill_id', flat=True)
        )

        provider = get_skills_provider()
        if isinstance(provider, NoneProvider):
            return Response({'total': 0, 'items': []})
        b_site_url = provider.proxy_url('skills_list')
        extra_headers = provider.proxy_headers()
        fetch_limit = max(limit, 40)
        max_pages = 10
        current_page = 1
        collected = []
        remote_total = 0

        for _ in range(max_pages):
            params = provider.proxy_params('skills_list',
                                           page=current_page, limit=fetch_limit,
                                           search=search, category=category,
                                           group_name=group_name)
            resp = proxy_api_request(
                request=request, url=b_site_url, method='GET',
                params=params, headers=extra_headers,
                error_message="获取技能列表失败")

            if not (hasattr(resp, 'data') and isinstance(resp.data, dict)):
                break

            try:
                resp_data = provider.proxy_unwrap(resp.data)
            except Exception as exc:
                logger.error("获取技能列表失败: %s", exc)
                break
            if not isinstance(resp_data, dict):
                break

            items = resp_data.get('items', [])
            remote_total = resp_data.get('total', 0)

            if not items:
                break

            for item in items:
                if item.get('id', '') not in enabled_ids:
                    item['enabled'] = False
                    item['default_mount'] = None
                    item['skill_enabled_id'] = None
                    item['mount_label'] = None
                    collected.append(item)

            if len(collected) >= offset + limit:
                break
            current_page += 1

        disabled_total = max(remote_total - len(enabled_ids), 0)
        return Response({'total': disabled_total, 'items': collected[offset:offset + limit]})

    def _filter_from_local(self, request, group_name, default_mount, search, offset, limit):
        from agent.models import SkillEnabled, SkillVersion
        from rest_framework.response import Response
        from django.db.models import Q
        from api.serializers import SkillEnabledItemSerializer

        qs = SkillEnabled.objects.filter(group__name=group_name)
        if default_mount is not None:
            qs = qs.filter(default_mount=(default_mount.lower() == 'true'))
        if search:
            qs = qs.filter(
                Q(skill_name__icontains=search) | Q(display_name__icontains=search)
                | Q(skill_id__icontains=search) | Q(description__icontains=search))

        total = qs.count()
        records = qs.order_by('-id')[offset:offset + limit]

        skill_ids = [r.skill_id for r in records]
        version_map = {}
        if skill_ids:
            for sv in SkillVersion.objects.filter(skill_id__in=skill_ids).values(
                    'skill_id', 'skill_version'):
                version_map[sv['skill_id']] = sv['skill_version']

        serializer = SkillEnabledItemSerializer(
            records, many=True, context={'version_map': version_map})
        return Response({'total': total, 'items': serializer.data})


class SkillsBatchDetailView(APIView):
    """批量获取技能详情 — 下载 + 上传到对象存储。"""
    permission_classes = [IsAuthenticated]

    def post(self, request):
        from rest_framework.response import Response
        from rest_framework import status

        body = request.data if isinstance(request.data, dict) else {}
        skills_id = body.get('skills_id')
        if not isinstance(skills_id, list) or not skills_id:
            return Response({"detail": "skills_id must be a non-empty list"},
                            status=status.HTTP_400_BAD_REQUEST)

        try:
            expire_hours = int(body.get('expire_hours', 24))
        except (TypeError, ValueError):
            expire_hours = 24
        group_name = body.get('group_name') or None

        items = async_to_sync(_process_skills)(
            request=request, skills_id=skills_id,
            expire_hours=expire_hours, group_name=group_name)
        return Response({"total": len(items), "items": items})


class SkillsDetailView(APIView):
    """获取技能详情接口"""
    permission_classes = [IsAuthenticated]

    def get(self, request, skill_id):
        provider = get_skills_provider()
        if isinstance(provider, NoneProvider):
            return Response({'detail': '技能平台未配置'}, status=404)
        b_site_url = provider.proxy_url('skill_detail', skill_id=skill_id)

        response = proxy_api_request(
            request=request, url=b_site_url, method='GET',
            headers=provider.proxy_headers(),
            error_message="获取技能详情失败")

        if hasattr(response, 'data') and isinstance(response.data, dict):
            response.data = provider.proxy_unwrap(response.data)
        return response


class SkillsDownloadView(APIView):
    """下载技能接口"""
    permission_classes = [IsAuthenticated]

    def get(self, request, skill_id):
        provider = get_skills_provider()
        if isinstance(provider, NoneProvider):
            return Response({'detail': '技能平台未配置'}, status=404)
        b_site_url = provider.proxy_url('skill_download', skill_id=skill_id)
        return proxy_api_request(
            request=request, url=b_site_url, method='GET',
            headers=provider.proxy_headers(),
            error_message="下载技能失败", is_file_download=True)


class CollectionsListView(APIView):
    """获取 collections 列表接口"""
    permission_classes = [IsAuthenticated]

    def get(self, request):
        from rest_framework.response import Response

        provider = get_skills_provider()
        if not provider.supports_collections:
            return Response({'total': 0, 'items': []})

        offset = int(request.query_params.get('offset', 0))
        limit = int(request.query_params.get('limit', 12))
        sort = request.query_params.get('sort', 'created_at')
        order = request.query_params.get('order', 'desc')
        page = convert_offset_limit_to_page(offset, limit)

        b_site_url = provider.proxy_url('collections_list')
        params = provider.proxy_params('collections_list',
                                       page=page, limit=limit, sort=sort, order=order)
        return proxy_api_request(
            request=request, url=b_site_url, method='GET',
            params=params, headers=provider.proxy_headers(),
            error_message="获取collections列表失败")


class CollectionsDetailView(APIView):
    """获取 collection 详情接口"""
    permission_classes = [IsAuthenticated]

    def get(self, request, collection_id):
        from rest_framework.response import Response

        provider = get_skills_provider()
        if not provider.supports_collections:
            return Response({'error': '当前技能平台不支持 collections'}, status=404)

        b_site_url = provider.proxy_url('collection_detail', collection_id=collection_id)
        return proxy_api_request(
            request=request, url=b_site_url, method='GET',
            headers=provider.proxy_headers(),
            error_message="获取collection详情失败")


class CollectionSkillsView(APIView):
    """获取 collection 下的 skills 列表"""
    permission_classes = [IsAuthenticated]

    def get(self, request, collection_id):
        from rest_framework.response import Response

        provider = get_skills_provider()
        if not provider.supports_collections:
            return Response({'total': 0, 'items': []})

        offset = int(request.query_params.get('offset', 0))
        limit = int(request.query_params.get('limit', 12))
        page = convert_offset_limit_to_page(offset, limit)

        b_site_url = provider.proxy_url('collection_skills', collection_id=collection_id)
        params = provider.proxy_params('collection_skills', page=page, limit=limit)
        return proxy_api_request(
            request=request, url=b_site_url, method='GET',
            params=params, headers=provider.proxy_headers(),
            error_message="获取collection下的skills列表失败")


class CollectionDownloadView(APIView):
    """下载 collection 接口"""
    permission_classes = [IsAuthenticated]

    def get(self, request, collection_id):
        from rest_framework.response import Response

        provider = get_skills_provider()
        if not provider.supports_collections:
            return Response({'error': '当前技能平台不支持 collections'}, status=404)

        b_site_url = provider.proxy_url('collection_download', collection_id=collection_id)
        return proxy_api_request(
            request=request, url=b_site_url, method='GET',
            headers=provider.proxy_headers(),
            error_message="下载collection失败", is_file_download=True)
