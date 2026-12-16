"""
Skill processing logic — download, upload, and resolve skills.

This module contains the async/sync processing pipeline that downloads skill
packages from the configured provider and uploads them to object storage.
"""

import asyncio
import json
import logging

from asgiref.sync import sync_to_async
from django.db import close_old_connections

from api.models import CustomSettings
from api.platforms.proxy import proxy_api_request, get_access_token_from_request
from api.platforms.skills.provider import get_skills_provider, NoneProvider
from api.storage.common import resolve_access_url, upload_file as storage_upload_file

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _extract_auth(request) -> tuple[str, str]:
    """Extract (auth_user, access_token) from request.

    Falls back to ``SKILLS_PLATFORM_TOKEN`` as a server-level token when the
    request carries no user token. ``auth_user`` is sent as ``x-auth-user`` —
    the internal skills platform uses it for per-user scoping.
    """
    try:
        auth_user, token = get_access_token_from_request(request)
        if token:
            return auth_user or '', token
    except Exception:
        pass
    # Server-level fallback
    from django.conf import settings as _settings
    return '', getattr(_settings, 'SKILLS_PLATFORM_TOKEN', '') or ''


def convert_offset_limit_to_page(offset: int, limit: int) -> int:
    """Convert offset+limit pagination to 1-based page number."""
    if limit > 0:
        page = (offset // limit) + 1
    else:
        page = 1
    return page


# ---------------------------------------------------------------------------
# Core processing pipeline
# ---------------------------------------------------------------------------

def _process_skills_sync(skills_ids: list, group_name: str, collect_failed: list = None,
                         access_token: str = None, auth_user: str = '') -> list:
    """Synchronous wrapper around :func:`_process_skills`.

    Args:
        access_token: Optional token; builds a fake request with auth cookie.
        auth_user: Username paired with *access_token*.
    """
    try:
        if access_token:
            class _Request:
                COOKIES = {'ACCESS_TOKEN': access_token}

                class user:
                    username = auth_user
        else:
            class _Request:
                class user:
                    is_authenticated = False
                COOKIES = {}

        loop = asyncio.new_event_loop()
        try:
            return loop.run_until_complete(_process_skills(
                _Request(), skills_ids, group_name=group_name,
                collect_failed=collect_failed)) or []
        finally:
            loop.close()
    except Exception as exc:
        logger.warning('[AutomatedTask] _process_skills_sync failed: %s', exc)
        return []


async def _process_skills(request, skills_id: list, expire_hours: int = 24,
                          group_name: str = None, collect_failed: list = None) -> list:
    """Download skills, upload to storage, return signed URLs.

    When ``SKILLS_PROVIDER='none'``, returns ``[]`` immediately.
    """
    provider = get_skills_provider()
    if isinstance(provider, NoneProvider):
        return []

    if not skills_id or not isinstance(skills_id, list):
        return []

    logger.info(f"[Agno][HTTP] 收到 skills_id: {skills_id}")

    # Expand collection IDs (via provider)
    expanded_skills = []
    collection_ids = [sid for sid in skills_id if sid.startswith('coll_')]
    auth_user, access_token = _extract_auth(request)

    for collection_id in collection_ids:
        try:
            coll_skills = await sync_to_async(provider.get_collection_skill_ids)(
                collection_id, access_token=access_token, auth_user=auth_user)
            expanded_skills.extend(coll_skills)
        except Exception as e:
            logger.warning(f"[Agno][HTTP] 展开 collection {collection_id} 失败: {e}")

    # Merge and deduplicate
    regular_skills = [sid for sid in skills_id if not sid.startswith('coll_')]
    final_skills_id = list(set(regular_skills + expanded_skills))

    # Resolve skill dependencies
    try:
        c_settings = list(await sync_to_async(
            lambda: list(CustomSettings.objects.filter(
                set_type='SkillDep').values_list('settings', flat=True))
        )())
        if not c_settings:
            c_settings = {}
        else:
            c_settings = json.loads(c_settings[0])
        for key, deps in c_settings.items():
            if key in final_skills_id and isinstance(deps, list) and deps:
                final_skills_id.extend(deps)
    except Exception as e:
        logger.warning(f"处理技能依赖失败: {e}")

    final_skills_id = list(set(final_skills_id))

    # Concurrent download + upload
    async def _download_and_upload(skill_id):
        try:
            success, result = await sync_to_async(download_and_upload_skill)(
                skill_id=skill_id, request=request, expire_hours=expire_hours,
                group_name=group_name)
            if success:
                logger.info(f"[Storage] 技能 {skill_id} 上传成功: {result}")
                return result
            else:
                logger.warning(f"[Storage] 技能 {skill_id} 上传失败: {result}")
                if collect_failed is not None:
                    collect_failed.append({'skill_id': skill_id, 'error': str(result)})
                return None
        except Exception as e:
            logger.error(f"[Storage] 技能 {skill_id} 处理异常: {e}")
            if collect_failed is not None:
                collect_failed.append({'skill_id': skill_id, 'error': str(e)})
            return None

    tasks = [_download_and_upload(sid) for sid in final_skills_id]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    skill_file_urls = []
    for r in results:
        if isinstance(r, Exception):
            logger.error(f"[Agno][HTTP] 处理技能异常: {r}")
        elif r and isinstance(r, dict) and r.get('url'):
            skill_file_urls.append(r)

    # Inject default_mount field
    if group_name and skill_file_urls:
        try:
            from agent.models import SkillEnabled
            enabled_qs = await sync_to_async(
                lambda: {
                    row['skill_id']: row['default_mount']
                    for row in SkillEnabled.objects.filter(
                        group__name=group_name,
                        skill_id__in=[s['skill_id'] for s in skill_file_urls]
                    ).values('skill_id', 'default_mount')
                }
            )()
            for skill_info in skill_file_urls:
                skill_info['default_mount'] = enabled_qs.get(skill_info['skill_id'], False)
        except Exception as e:
            logger.warning(f"[Agno][HTTP] 查询 default_mount 失败: {e}")
            for skill_info in skill_file_urls:
                skill_info['default_mount'] = False

    logger.info(f"[Agno][HTTP] 成功上传 {len(skill_file_urls)}/{len(final_skills_id)} 个技能到对象存储")
    return skill_file_urls


def download_and_upload_skill(skill_id, request, expire_hours=24, group_name=''):
    """Download a skill package and upload it to object storage.

    Args:
        group_name: Project group name, used as fallback namespace for OSS SkillHub.

    Returns:
        (success: bool, result: dict | str)
        On success *result* is ``{skill_id, skill_name, url, version}``.
    """
    from agent.models import SkillVersion

    provider = get_skills_provider()
    if isinstance(provider, NoneProvider):
        return False, 'Skills platform is not configured'

    auth_user, access_token = _extract_auth(request)

    try:
        # 1. Fetch skill metadata
        detail = provider.get_detail(skill_id, access_token=access_token,
                                     auth_user=auth_user, group_name=group_name)
        if detail is None:
            try:
                from agent.models import SkillEnabled
                for se in SkillEnabled.objects.filter(skill_id=skill_id):
                    if se.display_name and '（已失效）' not in se.display_name:
                        se.display_name = f"{se.display_name}（已失效）"
                        se.save(update_fields=['display_name'])
            except Exception as e:
                logger.warning('[SkillProvider] marking skill %s expired failed: %s', skill_id, e)
            return False, f"技能 {skill_id} 不存在或已下线"

        current_version = detail.current_version
        skill_name_from_api = detail.name

        close_old_connections()

        # 2. Check version cache
        try:
            skill_version_obj = SkillVersion.objects.get(skill_id=skill_id)
            db_version = skill_version_obj.skill_version or ''
            if current_version and db_version == current_version and skill_version_obj.skill_file_url:
                logger.info('[SkillProvider] skill %s version match (%s), using cached URL',
                            skill_id, current_version)
                signed_url = resolve_access_url(skill_version_obj.skill_file_url)
                return True, {
                    'skill_id': skill_id,
                    'skill_name': skill_version_obj.skill_name or skill_name_from_api,
                    'url': signed_url,
                    'version': current_version,
                    'cached': True,
                }
        except SkillVersion.DoesNotExist:
            pass

        # 3. Download skill package
        dl = provider.download(skill_id, access_token=access_token,
                               auth_user=auth_user, group_name=group_name)
        if not dl.ok:
            return False, dl.error

        skill_name = skill_name_from_api or (
            dl.filename[:-4] if dl.filename.endswith('.zip') else dl.filename)

        # 4. Upload to object storage
        success, result = storage_upload_file(dl.content, filename=dl.filename)
        if not success:
            return False, result

        if isinstance(result, dict):
            storage_ref = result.get('key') or result.get('url', '')
        else:
            storage_ref = str(result)
        if not storage_ref:
            return False, "上传成功但未返回URL"

        signed_url = resolve_access_url(storage_ref)
        close_old_connections()

        # 5. Persist SkillVersion
        try:
            SkillVersion.objects.update_or_create(
                skill_id=skill_id,
                defaults={
                    'skill_name': skill_name,
                    'skill_version': current_version,
                    'skill_file_url': storage_ref,
                },
            )
        except Exception as e:
            logger.error('[SkillProvider] save SkillVersion failed: %s', e, exc_info=True)

        return True, {
            'skill_id': skill_id,
            'skill_name': skill_name,
            'url': signed_url,
            'version': current_version,
        }

    except Exception as e:
        logger.error('[SkillProvider] download_and_upload(%s) failed: %s', skill_id, e,
                     exc_info=True)
        return False, str(e)


# ---------------------------------------------------------------------------
# Query helpers
# ---------------------------------------------------------------------------

def get_collection_skills(request, collection_id):
    """Fetch skill IDs belonging to a collection."""
    provider = get_skills_provider()
    if not provider.supports_collections:
        return False, "当前技能平台不支持 collections"
    b_site_url = provider.proxy_url('collection_skills', collection_id=collection_id)
    if not b_site_url:
        return False, "无法构建 collection skills URL"
    response = proxy_api_request(
        request=request, url=b_site_url, method='GET',
        headers=provider.proxy_headers())
    if response.status_code != 200:
        return False, f"获取collection下的skills列表失败: HTTP {response.status_code}"
    resp_data = provider.proxy_unwrap(response.data) if hasattr(response, 'data') else {}
    items = resp_data.get('items', []) if isinstance(resp_data, dict) else []
    skills_ids = [skill['id'] for skill in items]
    return True, skills_ids


def get_skill_id_by_name(request, skill_name: str, exact_match: bool = True):
    """Look up a skill_id by searching for *skill_name*.

    Returns the matched ``skill_id`` or ``None``.
    """
    try:
        provider = get_skills_provider()
        if isinstance(provider, NoneProvider):
            return None

        b_site_url = provider.proxy_url('skills_list')
        if not b_site_url:
            return None
        params = provider.proxy_params('skills_list', search=skill_name)

        response = proxy_api_request(
            request=request, url=b_site_url, method='GET',
            params=params, headers=provider.proxy_headers())

        if hasattr(response, 'status_code') and response.status_code != 200:
            logger.warning('[Skills] 通过名称查询技能失败: HTTP %s, skill_name=%s',
                           response.status_code, skill_name)
            return None

        items = []
        if hasattr(response, 'data') and isinstance(response.data, dict):
            resp_data = provider.proxy_unwrap(response.data)
            if isinstance(resp_data, dict):
                items = resp_data.get('items', [])

        if not items:
            logger.warning('[Skills] 未找到技能: skill_name=%s', skill_name)
            return None

        if exact_match:
            for item in items:
                if item.get('name') == skill_name:
                    skill_id = item.get('id')
                    logger.info('[Skills] 精确匹配到技能: skill_name=%s, skill_id=%s',
                                skill_name, skill_id)
                    return skill_id
            logger.warning('[Skills] 精确匹配未找到技能: skill_name=%s, 搜索返回 %d 条结果',
                           skill_name, len(items))
            return None
        else:
            skill_id = items[0].get('id')
            logger.info('[Skills] 模糊匹配到技能: skill_name=%s, skill_id=%s', skill_name, skill_id)
            return skill_id
    except Exception as e:
        logger.warning('[Skills] 通过名称查询技能异常: skill_name=%s, error=%s', skill_name, e)
        return None
