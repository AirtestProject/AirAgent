import logging

from django.apps import AppConfig

logger = logging.getLogger(__name__)


class ApiConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'api'

    def ready(self):
        import api.signals

        from aiplatform.env import _dotenv_disabled
        if _dotenv_disabled():
            # 测试进程不加载 .env（见 aiplatform/env.py），此时存储"未配置"是预期状态
            return

        from api.storage.common import is_storage_configured, _get_storage_type
        if not is_storage_configured():
            logger.warning(
                '[storage] 未配置对象存储（STORAGE_TYPE=%s），上传附件和工作区目录暂不可用',
                _get_storage_type())
