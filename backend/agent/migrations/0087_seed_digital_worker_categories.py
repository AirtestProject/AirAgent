from django.db import migrations

# 数字员工分类初始数据：(name, sort_order, is_active)
# 仅在首次建表（空表）时写入，已有数据（含用户自定义分类）保持原状。
INITIAL_CATEGORIES = [
    ('用例生成', 0, True),
    ('测试执行', 0, True),
    ('专项测试', 0, True),
    ('需求分析', 0, True),
    ('表格检查', 0, True),
    ('知识库管理', 0, True),
    ('问题定位', 0, True),
    ('其他', 99, True),
]


def seed_categories(apps, schema_editor):
    Category = apps.get_model('agent', 'DigitalWorkerCategory')
    if Category.objects.exists():
        return
    for name, sort_order, is_active in INITIAL_CATEGORIES:
        Category.objects.create(
            name=name,
            sort_order=sort_order,
            is_active=is_active,
        )


class Migration(migrations.Migration):

    dependencies = [
        ('agent', '0086_sessionreport_title'),
    ]

    operations = [
        # 不回滚：分类可能已被业务引用/修改
        migrations.RunPython(seed_categories, migrations.RunPython.noop),
    ]
