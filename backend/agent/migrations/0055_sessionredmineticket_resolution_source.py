# Generated for redmine-implicit-capture (P2) spec.
#
# 新增 SessionRedmineTicket.resolution_source 字段（CharField, max_length=16,
# blank=True, default=''），记录 host 解析来源。P1 既有 URL 捕获记录默认值为空串
# （URL 自带 host，无需推断），语义正确、向后兼容。无破坏性变更。

from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('agent', '0054_session_redmine_ticket'),
    ]

    operations = [
        migrations.AddField(
            model_name='sessionredmineticket',
            name='resolution_source',
            field=models.CharField(
                blank=True, default='', max_length=16,
                help_text='host 解析来源：空=URL自带；group_config/history/agent/user_confirm'),
        ),
    ]
