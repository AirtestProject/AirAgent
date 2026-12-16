from django.core.management.base import BaseCommand
from agent.models import ChatSession
from agent.utils.session_commons import extract_agent_names


class Command(BaseCommand):
    help = 'Backfill agent_names from last_activity for existing ChatSession rows'

    def add_arguments(self, parser):
        parser.add_argument('--batch-size', type=int, default=2000)

    def handle(self, *args, **options):
        batch_size = options['batch_size']
        qs = ChatSession.objects.exclude(last_activity={}).filter(agent_names=[])
        total = qs.count()
        self.stdout.write(f'Found {total} sessions to backfill')

        updated = 0
        batch = []
        for session in qs.iterator(chunk_size=batch_size):
            names = extract_agent_names(session.last_activity)
            if names:
                session.agent_names = list(names)
                batch.append(session)
            if len(batch) >= batch_size:
                ChatSession.objects.bulk_update(batch, ['agent_names'])
                updated += len(batch)
                batch = []
                self.stdout.write(f'  Progress: {updated}/{total}')

        if batch:
            ChatSession.objects.bulk_update(batch, ['agent_names'])
            updated += len(batch)

        self.stdout.write(self.style.SUCCESS(f'Backfilled {updated} sessions'))
