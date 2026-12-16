"""
SkillHubOSSProvider — open-source SkillHub (SKILLS_PROVIDER='skillhub-oss').

Adapter for the iflytek/skillhub REST API v1.
支持版本：iflytek/skillhub **v0.2.28**（下列 API 行为均按该版本实测/文档确认）。
See: https://github.com/iflytek/skillhub

Actual API behaviour (verified against a live instance):
  List:     GET /api/web/skills?page=<0-based>&size=<n>&namespace=...&q=...&label=...
            -> {code, msg, data: {items, total, page, size}}
            (文档见 docs/skillhub/guide/skill-discovery.md；v1 的 /api/v1/skills
             只返回 {items, nextCursor}、没有 total，列表不用它)
  Detail:   GET /api/v1/skills/{namespace}/{slug}
            -> {code: 0, msg: "...", data: {...}}
  Download: GET /api/v1/skills/{namespace}/{slug}/download
            -> zip binary

Namespace resolution priority:
  1. Explicit in skill_id: 'myns/my-skill' -> namespace='myns'
  2. SKILLS_PLATFORM_DEFAULT_NAMESPACE env var (if set)
  3. group_name from calling context (project name)
  4. Fallback: 'global'

Field mapping (OSS -> frontend expected format, aligned with http provider):
  slug / namespace+slug  -> id, skill_id, name, skill_name
  displayName            -> display_name
  summary                -> description
  tags / labels          -> category
  namespace              -> group_name
  latestVersion.version  -> current_version
"""

import logging
import re

import requests
from django.core.cache import cache

from api.platforms.skills.provider import (
    SkillDetail, SkillDownload, SkillListResult, SkillProvider,
)

logger = logging.getLogger(__name__)

# 已验证并支持的 iflytek/skillhub 版本
SUPPORTED_SKILLHUB_VERSION = 'v0.2.28'

NAMESPACE_CACHE_TTL = 300

# 详情页前端用 resources(path -> 文本) 构建文件树 + 预览，用 content 渲染 SKILL.md。
DETAIL_MAX_FILES = 100
DETAIL_MAX_FILE_BYTES = 512 * 1024
TEXT_SUFFIXES = (
    '.md', '.txt', '.json', '.yaml', '.yml', '.py', '.js', '.ts', '.tsx',
    '.jsx', '.sh', '.toml', '.xml', '.html', '.css', '.csv', '.ini', '.cfg',
    '.env', '.rst',
)


class SkillHubOSSProvider(SkillProvider):
    """Provider for the open-source SkillHub (iflytek/skillhub).

    Skill IDs are stored as ``namespace/slug`` (e.g. ``global/weather``).
    Flat IDs resolve namespace via:
      SKILLS_PLATFORM_DEFAULT_NAMESPACE -> group_name -> 'global'
    """

    def __init__(self, base_url: str, default_namespace: str = '',
                 platform_token: str = ''):
        self.base_url = base_url.rstrip('/')
        self.default_namespace = default_namespace  # empty = use group_name
        self.platform_token = platform_token

    # -- internals --

    def _headers(self, access_token: str = '', auth_user: str = '') -> dict:
        # Prefer platform_token over request-level access_token.
        # The request token comes from internal auth (TOP Auth / cookies)
        # which is irrelevant to OSS SkillHub — sending it causes 401.
        token = self.platform_token or access_token
        h = {'Accept': 'application/json'}
        if token:
            h['Authorization'] = f'Bearer {token}'
        return h

    def _visible_namespaces(self) -> set:
        """当前 token 可见的 namespace slug 集合（缓存 5 分钟）。"""
        cache_key = f'skillhub:namespaces:{self.base_url}'
        try:
            cached = cache.get(cache_key)
        except Exception:
            cached = None
        if cached is not None:
            return set(cached)

        resp = requests.get(f'{self.base_url}/api/web/namespaces',
                            params={'size': 100}, headers=self._headers(), timeout=15)
        resp.raise_for_status()
        body = resp.json()
        data = self._unwrap_detail(body) if isinstance(body, dict) else {}
        items = data.get('items') if isinstance(data, dict) else data
        slugs = {it.get('slug') for it in (items or [])
                 if isinstance(it, dict) and it.get('slug')}
        try:
            cache.set(cache_key, slugs, NAMESPACE_CACHE_TTL)
        except Exception:
            pass
        return slugs

    def _resolve_namespace(self, group_name: str = '') -> str:
        """config > group_name（仅当它是可见 namespace）> 'global'。

        group_name 是多 Agent 的项目组名，不一定是 SkillHub 的 namespace；
        不存在的 namespace 会让列表接口直接 400，因此先按可见 namespace 校验。
        """
        if self.default_namespace:
            return self.default_namespace
        if group_name:
            try:
                if group_name in self._visible_namespaces():
                    return group_name
            except Exception as exc:
                logger.warning(
                    '[SkillHubOSS] list namespaces failed, fallback to global: %s', exc)
        return 'global'

    def _parse_skill_id(self, skill_id: str, group_name: str = '') -> tuple[str, str]:
        """Parse skill_id into (namespace, slug).

        Accepts:
          'namespace/slug'  -> ('namespace', 'slug')
          '@slug'           -> (resolved_namespace, 'slug')
          'plain-slug'      -> (resolved_namespace, 'plain-slug')
        """
        if '/' in skill_id:
            parts = skill_id.split('/', 1)
            return parts[0], parts[1]
        slug = skill_id.lstrip('@')
        return self._resolve_namespace(group_name), slug

    @staticmethod
    def _parse_list_slug(slug: str) -> tuple[str, str]:
        """Parse list-item slug that may embed namespace via '--' separator.

        Examples:
          'top--weather'                -> ('top', 'weather')
          'personal-98365d6b--weather'  -> ('personal-98365d6b', 'weather')
          'weather'                     -> ('global', 'weather')
          'weather-ff'                  -> ('global', 'weather-ff')
        """
        # SkillHub uses '--' (double dash) to embed namespace in list slugs
        if '--' in slug:
            ns, _, name = slug.partition('--')
            return ns, name
        return 'global', slug

    def _normalize_item(self, item: dict, source: str = 'list') -> dict:
        """Map OSS SkillHub fields to the format the frontend expects.

        Returns a new dict with both original and mapped fields so nothing
        breaks regardless of which field name the consumer uses.

        Frontend expected: id, skill_id, name, skill_name, display_name,
                          description, category, group_name, current_version
        *name* 与 http provider 一致，是技能标识（slug），不是展示名；
        展示名放 *display_name*。
        """
        if source == 'list':
            # List items: slug may embed namespace ('top--weather')
            raw_slug = item.get('slug', '')
            ns, bare_slug = self._parse_list_slug(raw_slug)
            skill_id = f'{ns}/{bare_slug}'
            display_name = item.get('displayName', bare_slug)
            description = item.get('summary', '')
            # Extract version
            version_info = item.get('latestVersion', {})
            if isinstance(version_info, dict):
                current_version = version_info.get('version', '')
            else:
                current_version = str(version_info) if version_info else ''
            # Extract category from tags（必须落成字符串）
            tags = item.get('tags', {})
            category = ''
            if isinstance(tags, dict) and tags:
                first = next(iter(tags.values()), '')
                category = first if isinstance(first, str) else ''
            elif isinstance(tags, list) and tags:
                category = tags[0] if isinstance(tags[0], str) else ''
        else:
            # Detail items: namespace is a separate field
            ns = item.get('namespace', 'global')
            bare_slug = item.get('slug', '')
            skill_id = f'{ns}/{bare_slug}'
            display_name = item.get('displayName', bare_slug)
            description = item.get('summary', '')
            # Version from headlineVersion or publishedVersion
            version_info = (item.get('headlineVersion')
                            or item.get('publishedVersion')
                            or item.get('latestVersion', {}))
            if isinstance(version_info, dict):
                current_version = version_info.get('version', '')
            else:
                current_version = str(version_info) if version_info else ''
            # Labels as category —— 与 http 一致必须是字符串；
            # OSS 的 labels 是 [{slug,type,displayName}]，不能把整个 dict 塞给前端
            labels = item.get('labels') or []
            if labels and isinstance(labels[0], dict):
                category = labels[0].get('displayName') or labels[0].get('slug') or ''
            elif labels:
                category = str(labels[0])
            else:
                category = ''

        # Build normalised item — keep original fields + add mapped fields
        normalised = dict(item)
        normalised.update({
            'id': skill_id,
            'skill_id': skill_id,
            'name': bare_slug,
            'skill_name': bare_slug,
            'display_name': display_name,
            'description': description,
            'category': category,
            'group_name': ns,
            'current_version': current_version,
        })
        return normalised

    def _unwrap_detail(self, resp_json: dict) -> dict:
        """Unwrap detail response ``{code, msg, data}`` envelope."""
        if not isinstance(resp_json, dict):
            return resp_json
        if 'code' in resp_json and 'data' in resp_json:
            code = resp_json.get('code')
            if code not in (0, None):
                msg = resp_json.get('msg', 'unknown error')
                raise ValueError(f'SkillHub API error {code}: {msg}')
            return resp_json['data']
        if 'skill' in resp_json:
            return resp_json['skill']
        return resp_json

    # -- core provider methods --

    @staticmethod
    def _namespace_not_found(resp) -> bool:
        """SkillHub returns 400 ``{"msg": "Namespace not found: X"}``."""
        if resp.status_code != 400:
            return False
        try:
            return 'namespace not found' in (resp.json().get('msg') or '').lower()
        except Exception:
            return False

    def _get_with_namespace_fallback(self, url_for, ns, slug, *, access_token='',
                                     group_name='', timeout=30, stream=False):
        """GET，命名空间不存在时用默认 namespace 重试一次。

        历史数据里可能存了 ``<group>/<slug>``（如 ``top/weather``），而技能实际在
        ``SKILLS_PLATFORM_DEFAULT_NAMESPACE``（如 ``global``）下。
        """
        def _get(name):
            return requests.get(url_for(name, slug),
                                headers=self._headers(access_token),
                                timeout=timeout, stream=stream)

        resp = _get(ns)
        if self._namespace_not_found(resp):
            alt = self._resolve_namespace(group_name)
            if alt and alt != ns:
                logger.info('[SkillHubOSS] namespace %r not found, fallback to %r',
                            ns, alt)
                resp = _get(alt)
        return resp

    def get_detail(self, skill_id, *, access_token='', auth_user='',
                   group_name: str = ''):
        ns, slug = self._parse_skill_id(skill_id, group_name)
        try:
            resp = self._get_with_namespace_fallback(
                lambda n, s: f'{self.base_url}/api/v1/skills/{n}/{s}',
                ns, slug, access_token=access_token, group_name=group_name)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            data = self._unwrap_detail(resp.json())
            normalised = self._normalize_item(data, source='detail')
            return SkillDetail(
                skill_id=normalised['skill_id'],
                name=normalised['name'],
                current_version=normalised['current_version'],
                raw=normalised,
            )
        except Exception as exc:
            # None 仅表示「404 不存在」；其它错误向上抛，调用方据此区分
            # 「技能已下线」与「本次拉取失败」，避免把网络抖动误标为失效。
            logger.warning('[SkillHubOSS] get_detail(%s) failed: %s', skill_id, exc)
            raise

    def download(self, skill_id, *, access_token='', auth_user='',
                 group_name: str = ''):
        ns, slug = self._parse_skill_id(skill_id, group_name)
        try:
            resp = self._get_with_namespace_fallback(
                lambda n, s: f'{self.base_url}/api/v1/skills/{n}/{s}/download',
                ns, slug, access_token=access_token, group_name=group_name,
                timeout=60, stream=True)
            resp.raise_for_status()
            content = resp.content

            filename = f'{slug}.zip'
            cd = resp.headers.get('Content-Disposition', '')
            if cd:
                m = re.search(r'filename="?([^";]+)"?', cd)
                if m:
                    filename = m.group(1).strip()

            return SkillDownload(ok=True, content=content, filename=filename)
        except Exception as exc:
            logger.warning('[SkillHubOSS] download(%s) failed: %s', skill_id, exc)
            return SkillDownload(ok=False, error=str(exc))

    def _fetch_page(self, page: int, size: int, *, search='', category='',
                    access_token='', group_name=''):
        """Fetch one page via the web API (page is 0-based); returns (total, items)."""
        params: dict = {'page': page, 'size': size}
        if search:
            params['q'] = search
        if category:
            params['label'] = category
        ns = self._resolve_namespace(group_name)
        if ns:
            params['namespace'] = ns
        resp = requests.get(f'{self.base_url}/api/web/skills', params=params,
                            headers=self._headers(access_token), timeout=30)
        resp.raise_for_status()
        body = resp.json()
        data = body.get('data') if isinstance(body, dict) else None
        if not isinstance(data, dict):
            msg = body.get('msg') if isinstance(body, dict) else body
            raise ValueError(f'SkillHub web API error: {msg}')
        items = [self._normalize_item(it, source='detail')
                 for it in data.get('items', [])]
        return int(data.get('total') or 0), items

    def list_skills(self, *, search='', category='', offset=0, limit=20,
                    access_token='', auth_user='', group_name: str = ''):
        try:
            limit = limit if limit > 0 else 20
            total, items = self._fetch_page(
                offset // limit, limit, search=search, category=category,
                access_token=access_token, group_name=group_name)
            return SkillListResult(count=total, items=items)
        except Exception as exc:
            logger.warning('[SkillHubOSS] list_skills failed: %s', exc)
            return SkillListResult()

    def list_collections(self, **kw):
        return SkillListResult()

    # -- proxy helpers --

    def proxy_headers(self):
        h = {}
        if self.platform_token:
            h['Authorization'] = f'Bearer {self.platform_token}'
        h['X-Access-Token'] = ''
        return h

    def proxy_url(self, endpoint, **path_params):
        skill_id = path_params.get('skill_id', '')
        group_name = path_params.get('group_name', '')
        if skill_id:
            ns, slug = self._parse_skill_id(skill_id, group_name)
            skill_path = f'{ns}/{slug}'
        else:
            skill_path = ''

        urls = {
            'skills_list':    f'{self.base_url}/api/web/skills',
            'skill_detail':   f'{self.base_url}/api/v1/skills/{skill_path}',
            'skill_download': f'{self.base_url}/api/v1/skills/{skill_path}/download',
        }
        return urls.get(endpoint, '')

    def proxy_params(self, endpoint, **params):
        """Map canonical params to OSS conventions.

        列表走 web API：1-based page -> 0-based page，limit -> size，
        search -> q，category -> label。其它 endpoint 走 v1。
        """
        adapted: dict = {}
        if endpoint == 'skills_list':
            if params.get('page') is not None:
                adapted['page'] = max(int(params['page']) - 1, 0)
            if params.get('limit') is not None:
                adapted['size'] = params['limit']
            if params.get('search'):
                adapted['q'] = params['search']
            if params.get('category'):
                adapted['label'] = params['category']
            ns = self._resolve_namespace(params.get('group_name', ''))
            if ns:
                adapted['namespace'] = ns
            return adapted

        if params.get('limit') is not None:
            adapted['limit'] = params['limit']
        if params.get('search'):
            adapted['keyword'] = params['search']
        for k in ('sort', 'order'):
            if params.get(k):
                adapted[k] = params[k]
        return adapted

    def _fetch_detail_resources(self, detail: dict, access_token: str = '') -> dict:
        """Fetch the version file list + file contents for the detail page.

        前端技能详情页用 ``content``（SKILL.md）和 ``resources``（path -> 文本内容）
        构建文件树与预览；SkillHub 的 detail 接口只有元数据，需按文档再查：
          GET /api/v1/skills/{ns}/{slug}/versions/{version}/files
          GET /api/v1/skills/{ns}/{slug}/versions/{version}/file?path=...
        """
        ns = detail.get('namespace')
        slug = detail.get('slug') or ''
        version_info = (detail.get('headlineVersion')
                        or detail.get('publishedVersion')
                        or detail.get('latestVersion')
                        or {})
        version = version_info.get('version') if isinstance(version_info, dict) else ''
        if not (ns and slug and version):
            return {}

        base = f'{self.base_url}/api/v1/skills/{ns}/{slug}/versions/{version}'
        headers = self._headers(access_token)
        try:
            resp = requests.get(f'{base}/files', headers=headers, timeout=30)
            resp.raise_for_status()
            files = self._unwrap_detail(resp.json())
        except Exception as exc:
            logger.warning('[SkillHubOSS] list files %s/%s@%s failed: %s',
                           ns, slug, version, exc)
            return {}
        if isinstance(files, dict):
            files = files.get('items') or []
        if not isinstance(files, list):
            return {}

        resources: dict = {}
        for item in files[:DETAIL_MAX_FILES]:
            path = (item.get('filePath') or '').strip()
            if not path:
                continue
            ctype = (item.get('contentType') or '').lower()
            size = item.get('fileSize') or 0
            is_text = ctype.startswith('text/') or path.lower().endswith(TEXT_SUFFIXES)
            if not is_text or size > DETAIL_MAX_FILE_BYTES:
                # 非文本/超大文件只占位，保证文件树里能看到
                resources[path] = ''
                continue
            try:
                fr = requests.get(f'{base}/file', params={'path': path},
                                  headers=headers, timeout=30)
                fr.raise_for_status()
                resources[path] = fr.content.decode('utf-8', 'replace')
            except Exception as exc:
                logger.warning('[SkillHubOSS] fetch file %s failed: %s', path, exc)
                resources[path] = ''

        content = self._strip_frontmatter(resources.get('SKILL.md', ''))
        # SKILL.md 单独走 content（前端会额外渲染一条），resources 里不能重复放
        resources.pop('SKILL.md', None)
        folders = set()
        for path in resources:
            parts = path.split('/')[:-1]
            for i in range(1, len(parts) + 1):
                folders.add('/'.join(parts[:i]))
        return {'content': content, 'resources': resources, 'folders': sorted(folders)}

    @staticmethod
    def _strip_frontmatter(text: str) -> str:
        """去掉 SKILL.md 顶部 YAML frontmatter，预览与内部平台保持一致。"""
        if text.startswith('---'):
            parts = text.split('---', 2)
            if len(parts) == 3:
                return parts[2].lstrip('\n')
        return text

    def proxy_unwrap(self, data):
        """Normalise response and map fields to frontend format.

        - web 列表：``{code,msg,data:{items,total,page,size}}`` -> ``{total, items}``
        - v1 详情：``{code,msg,data:{...}}`` -> normalised item + resources/content
        - v1 列表（兼容旧调用）：``{items, nextCursor}`` -> ``{total, items}``
        """
        if not isinstance(data, dict):
            return data
        if 'code' in data and 'data' in data:
            body = self._unwrap_detail(data)
            if isinstance(body, dict) and 'items' in body:
                items = [self._normalize_item(it, source='detail')
                         for it in body['items']]
                return {'total': int(body.get('total') or 0), 'items': items}
            if isinstance(body, dict):
                item = self._normalize_item(body, source='detail')
                try:
                    item.update(self._fetch_detail_resources(body))
                except Exception as exc:
                    logger.warning('[SkillHubOSS] enrich detail failed: %s', exc)
                return item
            return body
        if 'items' in data:
            items = [self._normalize_item(it, source='list')
                     for it in data['items']]
            return {'total': len(items), 'items': items}
        return data
