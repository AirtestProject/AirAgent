from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('agent', '0087_seed_digital_worker_categories'),
    ]

    operations = [
        migrations.AddField(
            model_name='sessionreport',
            name='issue_id',
            field=models.CharField(blank=True, db_index=True, default='', max_length=32),
        ),
    ]
