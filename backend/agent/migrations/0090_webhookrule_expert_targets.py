from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('agent', '0089_expertteam_sessionfunction_expert_team_snapshot_and_more'),
    ]

    operations = [
        migrations.AddField(
            model_name='webhookrule',
            name='expert_targets',
            field=models.JSONField(blank=True, default=list),
        ),
    ]
