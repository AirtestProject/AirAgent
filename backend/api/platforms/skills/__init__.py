"""
Skills platform integration package.

Provides a pluggable provider abstraction for different skill hub backends.
All public symbols are re-exported here so existing imports like
``from api.platforms.skills import _process_skills`` continue to work.

Package layout::

    skills/
        __init__.py        — re-exports (this file)
        provider.py        — SkillProvider ABC, data classes, NoneProvider, factory
        http_provider.py   — HttpSkillProvider  (SKILLS_PROVIDER='http')
        oss_provider.py    — SkillHubOSSProvider (SKILLS_PROVIDER='skillhub-oss',
                             iflytek/skillhub v0.2.28)
        processing.py      — download/upload pipeline, query helpers
        views.py           — Django REST Framework views

To add a custom provider:
    1. Create ``my_provider.py`` in this package.
    2. Subclass ``SkillProvider`` and implement abstract methods + proxy helpers.
    3. Register it in ``provider.get_skills_provider()``.
    4. Set ``SKILLS_PROVIDER=my-key`` and ``SKILLS_PLATFORM_URL=...`` in ``.env``.
"""

# Provider abstraction
from api.platforms.skills.provider import (  # noqa: F401
    SkillProvider,
    SkillDetail,
    SkillDownload,
    SkillListResult,
    NoneProvider,
    get_skills_provider,
)

# Concrete providers
from api.platforms.skills.http_provider import HttpSkillProvider  # noqa: F401
from api.platforms.skills.oss_provider import SkillHubOSSProvider  # noqa: F401

# Processing pipeline + helpers
from api.platforms.skills.processing import (  # noqa: F401
    _process_skills,
    _process_skills_sync,
    download_and_upload_skill,
    get_collection_skills,
    get_skill_id_by_name,
    convert_offset_limit_to_page,
)

# Views
from api.platforms.skills.views import (  # noqa: F401
    SkillsListView,
    SkillsBatchDetailView,
    SkillsDetailView,
    SkillsDownloadView,
    CollectionsListView,
    CollectionsDetailView,
    CollectionSkillsView,
    CollectionDownloadView,
)
