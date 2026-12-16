"""
HttpSkillProvider — generic HTTP skill hub (SKILLS_PROVIDER='http').

Compatible with the original internal skills platform API.
"""

import logging
import re

import requests

from api.platforms.skills.provider import (
    SkillDetail, SkillDownload, SkillListResult, SkillProvider,
)

logger = logging.getLogger(__name__)


class HttpSkillProvider(SkillProvider):
    """Provider that talks to an HTTP-based skill platform.

    Expected API shape:
      GET  /api/skills?search=...&offset=...&limit=...
      GET  /api/skills/<id>
      GET  /api/skills/<id>/download
      GET  /api/collections
      GET  /api/collections/<id>/skills
    """

    def __init__(self, base_url: str, platform_token: str = ''):
        self.base_url = base_url.rstrip('/')
        self.platform_token = platform_token

    def _headers(self, access_token: str = '', auth_user: str = '') -> dict:
        token = access_token or self.platform_token
        h = {'Content-Type': 'application/json'}
        if token:
            h['X-Access-Token'] = token
        if auth_user:
            h['x-auth-user'] = auth_user
        return h

    def get_detail(self, skill_id, *, access_token='', auth_user='', **kw):
        url = f'{self.base_url}/api/skills/{skill_id}'
        try:
            resp = requests.get(url, headers=self._headers(access_token, auth_user), timeout=30)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            data = resp.json()
            return SkillDetail(
                skill_id=skill_id,
                name=data.get('name', ''),
                current_version=data.get('current_version', ''),
                raw=data,
            )
        except Exception as exc:
            # None 仅表示「404 不存在」；其它错误向上抛，调用方据此区分
            # 「技能已下线」与「本次拉取失败」，避免把网络抖动误标为失效。
            logger.warning('[SkillProvider] get_detail(%s) failed: %s', skill_id, exc)
            raise

    def download(self, skill_id, *, access_token='', auth_user='', **kw):
        url = f'{self.base_url}/api/skills/{skill_id}/download'
        try:
            resp = requests.get(url, headers=self._headers(access_token, auth_user),
                                timeout=60, stream=True)
            resp.raise_for_status()
            content = resp.content

            # Extract filename from Content-Disposition
            filename = f'{skill_id}.zip'
            cd = resp.headers.get('Content-Disposition', '')
            if cd:
                m = re.search(r'filename="?([^";]+)"?', cd)
                if m:
                    filename = m.group(1).strip()

            return SkillDownload(ok=True, content=content, filename=filename)
        except Exception as exc:
            logger.warning('[SkillProvider] download(%s) failed: %s', skill_id, exc)
            return SkillDownload(ok=False, error=str(exc))

    def list_skills(self, *, search='', category='', offset=0, limit=20,
                    access_token='', auth_user='', **kw):
        url = f'{self.base_url}/api/skills'
        params = {'offset': offset, 'limit': limit}
        if search:
            params['search'] = search
        if category:
            params['category'] = category
        try:
            resp = requests.get(url, params=params,
                                headers=self._headers(access_token, auth_user), timeout=30)
            resp.raise_for_status()
            data = resp.json()
            return SkillListResult(count=data.get('count', 0), items=data.get('items', []))
        except Exception as exc:
            logger.warning('[SkillProvider] list_skills failed: %s', exc)
            return SkillListResult()

    def list_collections(self, *, search='', offset=0, limit=20,
                         access_token='', auth_user=''):
        url = f'{self.base_url}/api/collections'
        params = {'offset': offset, 'limit': limit}
        if search:
            params['search'] = search
        try:
            resp = requests.get(url, params=params,
                                headers=self._headers(access_token, auth_user), timeout=30)
            resp.raise_for_status()
            data = resp.json()
            return SkillListResult(count=data.get('count', 0), items=data.get('items', []))
        except Exception as exc:
            logger.warning('[SkillProvider] list_collections failed: %s', exc)
            return SkillListResult()

    def get_collection_skill_ids(self, collection_id, *, access_token='', auth_user=''):
        url = f'{self.base_url}/api/collections/{collection_id}/skills'
        try:
            resp = requests.get(url, headers=self._headers(access_token, auth_user), timeout=30)
            resp.raise_for_status()
            data = resp.json()
            return [s['id'] for s in data.get('items', [])]
        except Exception as exc:
            logger.warning('[SkillProvider] get_collection_skill_ids(%s) failed: %s',
                           collection_id, exc)
            return []

    # -- proxy helpers --

    def proxy_headers(self):
        # Internal API: proxy_api_request already injects X-Access-Token
        # from cookies / TOP Auth.  If a platform_token is configured,
        # ensure it overrides a potentially empty cookie token.
        if self.platform_token:
            return {'X-Access-Token': self.platform_token}
        return {}

    def proxy_url(self, endpoint, **path_params):
        skill_id = path_params.get('skill_id', '')
        collection_id = path_params.get('collection_id', '')
        urls = {
            'skills_list':         f'{self.base_url}/api/skills',
            'skill_detail':        f'{self.base_url}/api/skills/{skill_id}',
            'skill_download':      f'{self.base_url}/api/skills/{skill_id}/download',
            'collections_list':    f'{self.base_url}/api/collections',
            'collection_detail':   f'{self.base_url}/api/collections/{collection_id}',
            'collection_skills':   f'{self.base_url}/api/collections/{collection_id}/skills',
            'collection_download': f'{self.base_url}/api/collections/{collection_id}/download',
        }
        return urls.get(endpoint, '')

    def proxy_params(self, endpoint, **params):
        # Internal API uses: page, limit, search, category, sort, order
        return {k: v for k, v in params.items() if v is not None and v != ''}

    def proxy_unwrap(self, data):
        return data  # No envelope

    @property
    def supports_collections(self):
        return True
