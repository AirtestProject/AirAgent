"""Register evaluate periodic tasks in django_celery_beat.

Usage:
    python manage.py setup_eval_periodic_tasks
"""
from django.core.management.base import BaseCommand


class Command(BaseCommand):
    help = 'Register evaluate periodic tasks (weekly Thursday eval dispatch) in django_celery_beat'

    def handle(self, *args, **options):
        from django_celery_beat.models import CrontabSchedule, PeriodicTask
        import json

        # # weekly: Thursday 02:00 AM (Asia/Shanghai)
        # crontab_thu, _ = CrontabSchedule.objects.get_or_create(
        #     minute='0', hour='2', day_of_week='4',
        #     day_of_month='*', month_of_year='*',
        #     defaults={'timezone': 'Asia/Shanghai'})

        # name = 'evaluate: weekly eval dispatch'
        # _, created = PeriodicTask.objects.get_or_create(
        #     name=name,
        #     defaults={
        #         'crontab': crontab_thu,
        #         'task': 'evaluate.tasks.dispatch_periodic_eval',
        #         'kwargs': json.dumps({'period_type': 'week'}),
        #         'enabled': True,
        #     },
        # )
        # status = 'created' if created else 'already exists'
        # self.stdout.write(f'  {name}: {status}')

        # # L3 incremental compute: every 2 minutes
        # crontab_2m, _ = CrontabSchedule.objects.get_or_create(
        #     minute='*/2', hour='*', day_of_week='*',
        #     day_of_month='*', month_of_year='*',
        #     defaults={'timezone': 'Asia/Shanghai'})
        # l3_name = 'evaluate: L3 incremental compute'
        # _, l3_created = PeriodicTask.objects.get_or_create(
        #     name=l3_name,
        #     defaults={
        #         'crontab': crontab_2m,
        #         'task': 'evaluate.tasks.l3_compute_incremental',
        #         'enabled': True,
        #     },
        # )
        # l3_status = 'created' if l3_created else 'already exists'
        # self.stdout.write(f'  {l3_name}: {l3_status}')

        # L3 sync qastudio execution ratio: every 20 minutes
        crontab_20m, _ = CrontabSchedule.objects.get_or_create(
            minute='*/20', hour='*', day_of_week='*',
            day_of_month='*', month_of_year='*',
            defaults={'timezone': 'Asia/Shanghai'})
        qa_name = 'evaluate: L3 sync qastudio ratio'
        _, qa_created = PeriodicTask.objects.get_or_create(
            name=qa_name,
            defaults={
                'crontab': crontab_20m,
                'task': 'evaluate.tasks.l3_sync_qastudio',
                'enabled': True,
            },
        )
        qa_status = 'created' if qa_created else 'already exists'
        self.stdout.write(f'  {qa_name}: {qa_status}')
        
        # L3 pipeline sync: every 30 minutes
        crontab_30m, _ = CrontabSchedule.objects.get_or_create(
            minute='*/30', hour='*', day_of_week='*',
            day_of_month='*', month_of_year='*',
            defaults={'timezone': 'Asia/Shanghai'})
        pipeline_name = 'evaluate: L3 pipeline sync'
        _, pipeline_created = PeriodicTask.objects.get_or_create(
            name=pipeline_name,
            defaults={
                'crontab': crontab_30m,
                'task': 'evaluate.tasks.l3_sync_pipelines',
                'enabled': True,
            },
        )
        pipeline_status = 'created' if pipeline_created else 'already exists'
        self.stdout.write(f'  {pipeline_name}: {pipeline_status}')

        # weekly eval dispatch: Sunday 02:00 AM — non-main-agent workers
        crontab_sun, _ = CrontabSchedule.objects.get_or_create(
            minute='0', hour='2', day_of_week='0',
            day_of_month='*', month_of_year='*',
            defaults={'timezone': 'Asia/Shanghai'})
        week_name = 'evaluate: weekly eval dispatch'
        _, week_created = PeriodicTask.objects.get_or_create(
            name=week_name,
            defaults={
                'crontab': crontab_sun,
                'task': 'evaluate.tasks.dispatch_periodic_eval',
                'kwargs': json.dumps({'period_type': 'week'}),
                'enabled': True,
            },
        )
        week_status = 'created' if week_created else 'already exists'
        self.stdout.write(f'  {week_name}: {week_status}')

        # daily eval dispatch: every day 02:00 AM — main agent only
        crontab_daily, _ = CrontabSchedule.objects.get_or_create(
            minute='0', hour='2', day_of_week='*',
            day_of_month='*', month_of_year='*',
            defaults={'timezone': 'Asia/Shanghai'})
        daily_name = 'evaluate: daily eval dispatch'
        _, daily_created = PeriodicTask.objects.get_or_create(
            name=daily_name,
            defaults={
                'crontab': crontab_daily,
                'task': 'evaluate.tasks.dispatch_periodic_eval',
                'kwargs': json.dumps({'period_type': 'daily'}),
                'enabled': True,
            },
        )
        daily_status = 'created' if daily_created else 'already exists'
        self.stdout.write(f'  {daily_name}: {daily_status}')

        self.stdout.write(self.style.SUCCESS('evaluate periodic tasks registered'))
