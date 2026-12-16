"""
Celery configuration for aiplatform project.
"""
import io
import os
from celery import Celery
from celery.signals import beat_init, task_prerun
import logging
from django.db import close_old_connections

logger = logging.getLogger(__name__)

# Set the default Django settings module for the 'celery' program.
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'aiplatform.settings')

app = Celery('aiplatform')

# Using a string here means the worker doesn't have to serialize
# the configuration object to child processes.
# - namespace='CELERY' means all celery-related configuration keys
#   should have a `CELERY_` prefix.
app.config_from_object('django.conf:settings', namespace='CELERY')

# Load task modules from all registered Django apps.
app.autodiscover_tasks()


@app.task(bind=True, ignore_result=True)
def debug_task(self):
    print(f'Request: {self.request!r}')
    
    
@task_prerun.connect
def close_db_connections(**kwargs):
    """在每个任务执行前关闭旧的数据库连接"""
    logger.info("close_db_connections")
    close_old_connections()


@beat_init.connect
def register_core_periodic_tasks(**kwargs):
    """beat 启动时确保核心周期任务已注册（幂等）。

    数据库尚未迁移或不可用时只告警，不阻塞 beat 启动；
    此时可稍后手工执行 ``python manage.py setup_core_periodic_tasks``。
    """
    from django.conf import settings

    if getattr(settings, 'INTERNAL', False):
        return

    from django.core.management import call_command

    try:
        call_command('setup_core_periodic_tasks', verbosity=0, stdout=io.StringIO())
    except Exception as exc:
        logger.warning("register core periodic tasks failed: %s", exc, exc_info=True)
