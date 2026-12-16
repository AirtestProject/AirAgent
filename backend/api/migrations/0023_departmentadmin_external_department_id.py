from django.conf import settings
from django.db import migrations, models


DEPT_NAME_TO_ID = getattr(settings, 'DEPT_NAME_TO_ID', {})


def backfill_external_department_ids(apps, schema_editor):
    """按部门名匹配回填部门ID，只更新已有行，不新增、不删除。

    表中尚未存在的部门由每日任务 refresh_all_qas 的同步逻辑负责新增。
    """
    DepartmentAdmin = apps.get_model('api', 'DepartmentAdmin')
    for name, dep_id in DEPT_NAME_TO_ID.items():
        DepartmentAdmin.objects.filter(department=name).update(
            external_department_id=dep_id)


class Migration(migrations.Migration):

    dependencies = [
        ('api', '0022_otherplatformgroupmapping'),
    ]

    operations = [
        migrations.AddField(
            model_name='departmentadmin',
            name='external_department_id',
            field=models.CharField(blank=True, default='', max_length=20),
        ),
        migrations.RunPython(backfill_external_department_ids, migrations.RunPython.noop),
    ]
