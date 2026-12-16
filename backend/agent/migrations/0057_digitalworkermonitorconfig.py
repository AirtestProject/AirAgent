# Generated for change dw-offline-monitor

from django.conf import settings
from django.db import migrations, models
import django.db.models.deletion


class Migration(migrations.Migration):

    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ('agent', '0056_webhookrule_nature_rule'),
    ]

    operations = [
        migrations.CreateModel(
            name='DigitalWorkerMonitorConfig',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('enabled', models.BooleanField(db_index=True, default=False)),
                ('alert_type', models.CharField(choices=[('offline', '离线')], default='offline', max_length=16)),
                ('cooldown_minutes', models.IntegerField(default=5, help_text='离线冷却期分钟数，0-1440')),
                ('repeat_minutes', models.IntegerField(default=60, help_text='重复通知间隔分钟数：0/30/60/240/1440')),
                ('channels', models.JSONField(blank=True, default=list)),
                ('last_offline_at', models.DateTimeField(blank=True, null=True)),
                ('last_alert_sent_at', models.DateTimeField(blank=True, null=True)),
                ('updated_at', models.DateTimeField(auto_now=True)),
                ('digital_worker', models.OneToOneField(on_delete=django.db.models.deletion.CASCADE, related_name='monitor_config', to='agent.digitalworker')),
                ('updated_by', models.ForeignKey(blank=True, null=True, on_delete=django.db.models.deletion.SET_NULL, related_name='updated_dw_monitor_configs', to=settings.AUTH_USER_MODEL)),
            ],
        ),
    ]
