"""注册版本日（version_day）相关 Beat 周期任务到 django_celery_beat。

用法：
    python manage.py setup_version_day_periodic_tasks

部署后执行一次（或清空 celery_beat 表后重跑）。使用 get_or_create，可安全重复执行。
"""
from django.core.management.base import BaseCommand


class Command(BaseCommand):
    help = ('Register version_day periodic tasks '
            '(scan_version_day_tasks @60s, sync_version_day_bindings @30m, '
            'rotate_version_day_bindings @1d) '
            'in django_celery_beat')

    def handle(self, *args, **options):
        from django_celery_beat.models import IntervalSchedule, PeriodicTask

        schedule_1m, _ = IntervalSchedule.objects.get_or_create(
            every=1, period=IntervalSchedule.MINUTES)
        schedule_1h, _ = IntervalSchedule.objects.get_or_create(
            every=1, period=IntervalSchedule.HOURS)

        tasks = [
            {
                'name': 'version_day: scan due triggers',
                'task': 'agent.tasks.scan_version_day_tasks',
                'interval': schedule_1m,
            },
            {
                'name': 'version_day: sync bindings',
                'task': 'agent.tasks.sync_version_day_bindings',
                'interval': schedule_1h,
            }
        ]

        for t in tasks:
            _, created = PeriodicTask.objects.get_or_create(
                name=t['name'],
                defaults={
                    'interval': t['interval'],
                    'task': t['task'],
                    'enabled': True,
                },
            )
            status = 'created' if created else 'already exists'
            self.stdout.write(f"  {t['name']}: {status}")

        self.stdout.write(self.style.SUCCESS('version_day periodic tasks registered successfully'))
