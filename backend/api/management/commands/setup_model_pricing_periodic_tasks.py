"""注册模型价格（model_pricing）相关 Beat 周期任务到 django_celery_beat。

用法：
    python manage.py setup_model_pricing_periodic_tasks

部署后执行一次（或清空 celery_beat 表后重跑）。使用 get_or_create，可安全重复执行。
"""
from django.core.management.base import BaseCommand


class Command(BaseCommand):
    help = ('Register model_pricing periodic tasks '
            '(sync_all_model_pricing @daily 04:00) '
            'in django_celery_beat')

    def handle(self, *args, **options):
        from django_celery_beat.models import CrontabSchedule, PeriodicTask

        crontab_4am, _ = CrontabSchedule.objects.get_or_create(
            minute='0', hour='4', day_of_week='*', day_of_month='*', month_of_year='*')

        name = 'model_pricing: sync all from LLM'
        _, created = PeriodicTask.objects.get_or_create(
            name=name,
            defaults={
                'crontab': crontab_4am,
                'task': 'api.tasks.sync_all_model_pricing',
                'enabled': True,
            },
        )
        status = 'created' if created else 'already exists'
        self.stdout.write(f"  {name}: {status}")

        self.stdout.write(self.style.SUCCESS('model_pricing periodic tasks registered successfully'))
