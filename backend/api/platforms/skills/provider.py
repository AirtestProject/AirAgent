"""
Pluggable skill platform abstraction.

SKILLS_PROVIDER env var selects the backend:
  'none'         — disabled (default, open-source friendly)
  'http'         — generic HTTP API (self-hosted or third-party skill hub)
  'skillhub-oss' — open-source SkillHub (iflytek/skillhub v0.2.28), API v1

To add a custom provider:
  1. Create a new file in this package (e.g. ``my_provider.py``).
  2. Subclass ``SkillProvider`` and implement the abstract methods.
  3. Register it in ``get_skills_provider()`` below.
  4. Set ``SKILLS_PROVIDER=my-provider`` in ``.env``.
"""

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Optional

from django.conf import settings

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Data classes — provider-agnostic return types
# ---------------------------------------------------------------------------

@dataclass
class SkillDetail:
    """Metadata returned by get_detail()."""
    skill_id: str
    name: str = ''
    current_version: str = ''
    raw: dict = field(default_factory=dict)


@dataclass
class SkillDownload:
    """Binary payload returned by download()."""
    ok: bool
    content: bytes = b''
    filename: str = ''
    error: str = ''


@dataclass
class SkillListResult:
    """Paginated list returned by list_skills() / list_collections()."""
    count: int = 0
    items: list = field(default_factory=list)


# ---------------------------------------------------------------------------
# Abstract base
# ---------------------------------------------------------------------------

class SkillProvider(ABC):
    """Skill platform interface.

    All methods are synchronous (called from sync Django views / Celery tasks).
    Async callers should wrap with ``sync_to_async``.

    Subclasses receive a ``platform_token`` (from ``SKILLS_PLATFORM_TOKEN``)
    that serves as a server-level fallback when no per-request token is
    available (e.g. Celery background tasks).
    """

    #: Server-level API token configured via SKILLS_PLATFORM_TOKEN.
    #: Concrete providers use this as a fallback when *access_token* is empty.
    platform_token: str = ''

    @abstractmethod
    def get_detail(self, skill_id: str, *, access_token: str = '',
                   auth_user: str = '', **kw) -> Optional[SkillDetail]:
        """Fetch skill metadata. Returns None on 404 / not found.

        *kw* may contain ``group_name`` used by some providers for namespace
        resolution.
        """

    @abstractmethod
    def download(self, skill_id: str, *, access_token: str = '',
                 auth_user: str = '', **kw) -> SkillDownload:
        """Download skill package bytes.

        *kw* may contain ``group_name`` used by some providers for namespace
        resolution.
        """

    @abstractmethod
    def list_skills(self, *, search: str = '', category: str = '',
                    offset: int = 0, limit: int = 20,
                    access_token: str = '', auth_user: str = '',
                    **kw) -> SkillListResult:
        """Search / list skills.

        *kw* may contain ``group_name`` used by some providers for namespace
        resolution.
        """

    @abstractmethod
    def list_collections(self, *, search: str = '', offset: int = 0, limit: int = 20,
                         access_token: str = '', auth_user: str = '') -> SkillListResult:
        """List collections."""

    def get_collection_skill_ids(self, collection_id: str, *,
                                 access_token: str = '', auth_user: str = '') -> list[str]:
        """Return skill IDs belonging to a collection. Default: empty list."""
        return []

    # -------------------------------------------------------------------
    # Proxy helpers — used by View layer to build URLs, adapt params, and
    # normalize responses so Django views work uniformly regardless of the
    # underlying skill platform.
    # -------------------------------------------------------------------

    def proxy_url(self, endpoint: str, **path_params) -> str:
        """Build the platform URL for a proxy endpoint.

        Supported *endpoint* values:
          skills_list, skill_detail, skill_download,
          collections_list, collection_detail, collection_skills,
          collection_download

        Returns '' when the endpoint is not supported.
        """
        return ''

    def proxy_headers(self) -> dict:
        """Return extra headers for proxy requests.

        These are merged into ``proxy_api_request`` headers and can
        override the default internal-auth headers.  For example, the
        OSS provider returns ``Authorization: Bearer <token>`` here.
        """
        return {}

    def proxy_params(self, endpoint: str, **params) -> dict:
        """Adapt query parameters to the platform's expected format.

        Input uses canonical names: page, limit, search, category, sort, order.
        """
        return {k: v for k, v in params.items() if v is not None and v != ''}

    def proxy_unwrap(self, data):
        """Unwrap a platform-specific response envelope.

        Returns the normalised payload.  For list endpoints the convention
        is ``{total: int, items: list}``.
        """
        return data

    @property
    def supports_collections(self) -> bool:
        """Whether this provider supports the collections concept."""
        return False


# ---------------------------------------------------------------------------
# NoneProvider — disabled (SKILLS_PROVIDER='none')
# ---------------------------------------------------------------------------

class NoneProvider(SkillProvider):
    """No-op provider when skills platform is disabled."""

    def get_detail(self, skill_id, **kw):
        return None

    def download(self, skill_id, **kw):
        return SkillDownload(ok=False, error='Skills platform is not configured')

    def list_skills(self, **kw):
        return SkillListResult()

    def list_collections(self, **kw):
        return SkillListResult()


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------

_provider_instance: Optional[SkillProvider] = None


def get_skills_provider() -> SkillProvider:
    """Return the configured SkillProvider singleton.

    Reads ``settings.SKILLS_PROVIDER``:
      'none'          → NoneProvider (disabled)
      'http'          → HttpSkillProvider(settings.SKILLS_PLATFORM_URL)
      'skillhub-oss'  → SkillHubOSSProvider(settings.SKILLS_PLATFORM_URL)
    """
    global _provider_instance
    if _provider_instance is not None:
        return _provider_instance

    provider_type = getattr(settings, 'SKILLS_PROVIDER', 'none')
    base_url = getattr(settings, 'SKILLS_PLATFORM_URL', '')
    platform_token = getattr(settings, 'SKILLS_PLATFORM_TOKEN', '')

    if provider_type in ('http', 'skillhub-oss') and not base_url:
        logger.error('[SkillProvider] SKILLS_PROVIDER=%s but SKILLS_PLATFORM_URL is empty',
                     provider_type)
        _provider_instance = NoneProvider()
    elif provider_type == 'http':
        from api.platforms.skills.http_provider import HttpSkillProvider
        _provider_instance = HttpSkillProvider(base_url, platform_token=platform_token)
        logger.info('[SkillProvider] using HttpSkillProvider(%s)', base_url)
    elif provider_type == 'skillhub-oss':
        from api.platforms.skills.oss_provider import (
            SUPPORTED_SKILLHUB_VERSION, SkillHubOSSProvider,
        )
        default_ns = getattr(settings, 'SKILLS_PLATFORM_DEFAULT_NAMESPACE', 'global')
        _provider_instance = SkillHubOSSProvider(
            base_url, default_namespace=default_ns, platform_token=platform_token)
        logger.info('[SkillProvider] using SkillHubOSSProvider(%s, ns=%s, skillhub=%s)',
                    base_url, default_ns, SUPPORTED_SKILLHUB_VERSION)
    elif provider_type == 'none':
        _provider_instance = NoneProvider()
    else:
        _provider_instance = NoneProvider()
        logger.warning('[SkillProvider] unknown SKILLS_PROVIDER=%r, falling back to none',
                       provider_type)

    return _provider_instance
