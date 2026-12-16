"""仅交接卡片记录模型的迁移状态。

模型迁入 IM 集成应用。本迁移**只**从 api 的迁移状态里移除
模型：不 DROP TABLE、不搬数据、不删旧 ContentType/权限记录；数据库侧无任何操作
（``database_operations=[]``）。反向迁移同样只交接状态。
"""
from django.db import migrations


class Migration(migrations.Migration):

    dependencies = [
        ('api', '0028_redmine_pipeline_projects'),
    ]

    operations = [
        migrations.SeparateDatabaseAndState(
            state_operations=[
                migrations.DeleteModel(name='ImCardRecord'),
            ],
            database_operations=[],
        ),
    ]
