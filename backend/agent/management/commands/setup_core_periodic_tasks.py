"""注册开源版本必需的 Beat 周期任务到 django_celery_beat。

用法：
    python manage.py setup_core_periodic_tasks             # 首次注册
    python manage.py setup_core_periodic_tasks --update    # 同时把已有任务的调度频率改回默认值

celery beat 启动时也会自动调用本命令（见 aiplatform/celery.py），
所以正常情况下部署时无需手动执行。命令幂等，可重复运行。
"""
from django.core.management.base import BaseCommand

# (PeriodicTask.name, task, 间隔分钟)
CORE_TASKS = [
    ('result-notify: scan pending runs', 'agent.tasks.scan_pending_result_notify', 15),
    ('hitl_timeout_sweep_every_5min', 'agent.tasks.hitl_timeout_sweep', 5),
    ('notify_timeout_sweep_every_1min', 'agent.tasks.notify_timeout_sweep', 1),
    ('digital_worker_offline_warning', 'agent.tasks.dispatch_dw_offline_alert', 2),
    ('refresh_stats_cache_every_30min', 'agent.tasks.refresh_stats_cache', 30),
]


class Command(BaseCommand):
    help = ('Register open-source core periodic tasks '
            '(result-notify scan, HITL timeout sweep, notify timeout sweep, '
            'digital worker offline alert, stats cache refresh)')

    def add_arguments(self, parser):
        parser.add_argument(
            '--update', action='store_true',
            help='已有任务按本命令的默认频率/启用状态覆盖（默认保留管理员手工修改）',
        )

    def handle(self, *args, **options):
        from django_celery_beat.models import IntervalSchedule, PeriodicTask

        for name, task, minutes in CORE_TASKS:
            interval, _ = IntervalSchedule.objects.get_or_create(
                every=minutes, period=IntervalSchedule.MINUTES)
            defaults = {
                'task': task,
                'interval': interval,
                'crontab': None,
                'clocked': None,
                'solar': None,
                'one_off': False,
                'enabled': True,
                'args': '[]',
                'kwargs': '{}',
            }
            if options['update']:
                _, created = PeriodicTask.objects.update_or_create(
                    name=name, defaults=defaults)
            else:
                _, created = PeriodicTask.objects.get_or_create(
                    name=name, defaults=defaults)
            status = 'created' if created else 'already exists'
            self.stdout.write(f'  {name}: {status}')

        self.stdout.write(self.style.SUCCESS('core periodic tasks registered'))
