from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ('evaluate', '0022_l3monthlyrequirementtotal_and_more'),
    ]

    operations = [
        migrations.AddField(
            model_name='l3monthlyrequirementtotal',
            name='source',
            field=models.CharField(
                max_length=16, blank=True, default='',
                choices=[('', '未知'), ('qdc', 'QDC'), ('redmine', 'Redmine'), ('feishu', '飞书')],
                help_text='月度总量同步来源',
            ),
        ),
    ]
