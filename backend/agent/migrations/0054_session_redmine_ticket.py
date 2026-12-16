# Generated for redmine-url-capture-im-group spec.
#
# 注：本迁移创建 agent_session_redmine_ticket 表与 unique_ticket_per_session 约束。
# 测试库由迁移重建，需保留 operations 才能建表；开发库若已手动建好该表，执行
#   python manage.py migrate agent 0054 --fake
# 即可把本迁移标记为已应用而不重复建表（避免 "relation already exists"）。

from django.db import migrations, models
import django.db.models.deletion


class Migration(migrations.Migration):

    dependencies = [
        ('agent', '0053_chatsession_redmine_issue_id_webhookrule'),
    ]

    operations = [
        migrations.CreateModel(
            name='SessionRedmineTicket',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('host', models.CharField(blank=True, default='', max_length=128)),
                ('issue_id', models.CharField(max_length=32)),
                ('source', models.CharField(default='url', max_length=16)),
                ('source_url', models.URLField(blank=True, default='')),
                ('title', models.CharField(blank=True, default='', max_length=255)),
                ('members', models.JSONField(default=list)),
                ('enrichment_status', models.CharField(
                    choices=[('pending', '待拉取'), ('enriched', '已拉取'), ('failed', '失败')],
                    default='pending', max_length=16)),
                ('enrichment_error', models.TextField(blank=True, default='')),
                ('created_at', models.DateTimeField(auto_now_add=True)),
                ('updated_at', models.DateTimeField(auto_now=True)),
                ('session', models.ForeignKey(
                    on_delete=django.db.models.deletion.CASCADE,
                    related_name='redmine_tickets', to='agent.chatsession')),
            ],
            options={
                'db_table': 'agent_session_redmine_ticket',
            },
        ),
        migrations.AddConstraint(
            model_name='sessionredmineticket',
            constraint=models.UniqueConstraint(
                fields=('session', 'host', 'issue_id'),
                name='unique_ticket_per_session'),
        ),
    ]
