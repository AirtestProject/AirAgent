# Generated manually for user_mark on incident_case_draft

from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('incident_cases', '0001_initial'),
    ]

    operations = [
        migrations.AddField(
            model_name='incidentcasedraft',
            name='user_mark',
            field=models.CharField(
                blank=True,
                choices=[
                    ('resolved', 'resolved'),
                    ('unresolved_followup', 'unresolved_followup'),
                    ('unresolved_escalate', 'unresolved_escalate'),
                ],
                db_index=True,
                default='',
                help_text='普通用户 HITL：resolved / unresolved_followup / unresolved_escalate',
                max_length=32,
            ),
        ),
    ]
