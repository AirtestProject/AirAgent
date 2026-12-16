import uuid
import logging
import time
from datetime import datetime, timezone

from django.db import connections, transaction
from psycopg2.extras import execute_batch
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status
from rest_framework.permissions import IsAuthenticated
from api.permissions import InGroupPermission, SystemAdminPermission, TestAgentSessionPermission
from api.models import Group
from agent.models import ExternalSessionReport

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = ['session_id', 'group_name', 'agent_id', 'user_email', 'status']

METRICS_REQUIRED_FIELDS = [
    'model_id', 'input_tokens', 'output_tokens', 'total_tokens',
    'cache_read_tokens', 'cache_write_tokens', 'reasoning_tokens',
]

BATCH_LIMIT = 100

INSERT_SQL = """
    INSERT INTO token_usage_log
        (run_id, scope, agent_id, session_id, workflow_run_id, model_id,
         input_tokens, output_tokens, total_tokens,
         cache_read_tokens, cache_write_tokens, reasoning_tokens,
         cost, project, email, created_at)
    VALUES
        (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

DELETE_BY_SESSION_SQL = """
    DELETE FROM token_usage_log WHERE session_id = ANY(%s) AND scope = 'remote_worker'
"""


def _parse_created_at(value):
    if not value:
        return datetime.now(timezone.utc)
    if isinstance(value, str):
        return datetime.fromisoformat(value)
    return datetime.now(timezone.utc)


def _build_token_row(record, metric):
    created_at = _parse_created_at(record.get('created_at'))
    return (
        metric.get('run_id') or str(uuid.uuid4()),
        'remote_worker',
        f'{record["group_name"]}-{record["agent_id"]}',
        record['session_id'],
        metric.get('workflow_run_id') or str(uuid.uuid4()),
        metric['model_id'],
        metric['input_tokens'],
        metric['output_tokens'],
        metric['total_tokens'],
        metric['cache_read_tokens'],
        metric['cache_write_tokens'],
        metric['reasoning_tokens'],
        metric.get('cost', 0.0),
        record['group_name'],
        record['user_email'],
        created_at,
    )


class ExternalSessionReportView(APIView):

    permission_classes = [
        IsAuthenticated,
        InGroupPermission | SystemAdminPermission | TestAgentSessionPermission]

    def post(self, request):
        body = request.data

        if isinstance(body, list):
            records = body
        elif isinstance(body, dict):
            records = [body]
        else:
            return Response({'error': 'invalid request format'}, status=status.HTTP_400_BAD_REQUEST)

        if not records or len(records) > BATCH_LIMIT:
            return Response({'error': f'records count must be 1~{BATCH_LIMIT}'}, status=status.HTTP_400_BAD_REQUEST)

        token_rows = []
        for idx, record in enumerate(records):
            for field in REQUIRED_FIELDS:
                if field not in record:
                    return Response({'error': f'record[{idx}]: missing required field: {field}'}, status=status.HTTP_400_BAD_REQUEST)

            metrics = record.get('metrics')
            if metrics:
                if not isinstance(metrics, list):
                    return Response({'error': f'record[{idx}]: metrics must be a list'}, status=status.HTTP_400_BAD_REQUEST)
                for mi, m in enumerate(metrics):
                    for mf in METRICS_REQUIRED_FIELDS:
                        if mf not in m:
                            return Response({'error': f'record[{idx}].metrics[{mi}]: missing required field: {mf}'}, status=status.HTTP_400_BAD_REQUEST)
                    token_rows.append(_build_token_row(record, m))

        # 写入 token 数据到 orchestrator 库
        token_inserted = 0
        if token_rows:
            for attempt in range(3):
                try:
                    with transaction.atomic(using='orchestrator'):
                        with connections['orchestrator'].cursor() as cursor:
                            # 一条语句删完整批：token_usage_log 没有 session_id 索引，
                            # 逐条 DELETE 会把全表 Seq Scan 重复 N 次
                            session_ids = list({row[3] for row in token_rows})
                            cursor.execute(DELETE_BY_SESSION_SQL, [session_ids])
                            # execute_batch 把多条 INSERT 拼进同一命令，减少往返
                            execute_batch(cursor, INSERT_SQL, token_rows, page_size=200)
                    token_inserted = len(token_rows)
                    break
                except Exception:
                    logger.warning('token_usage_log insert attempt %d failed', attempt + 1, exc_info=True)
                    if attempt < 2:
                        time.sleep(0.3)
            else:
                logger.error('token_usage_log insert failed after retries')
                return Response({'error': 'database write failed'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

        # 写入 session 数据到 default 库
        return self._upsert_sessions(records, token_inserted)

    @staticmethod
    def _upsert_sessions(records, token_inserted):
        valid_group_names = None
        session_warnings = []
        objects_to_upsert = []

        for idx, record in enumerate(records):
            group_name = record['group_name']
            if valid_group_names is None:
                valid_group_names = set(Group.objects.values_list('name', flat=True))

            if group_name not in valid_group_names:
                session_warnings.append(f'record[{idx}]: unknown group_name: {group_name}')
                continue

            objects_to_upsert.append(ExternalSessionReport(
                session_id=record['session_id'],
                group_name=group_name,
                agent_name=record['agent_id'],
                user_email=record.get('user_email', ''),
                status=record['status'],
                dialogue_rounds=record.get('dialogue_rounds', 1),
                created_at=_parse_created_at(record.get('created_at')),
            ))

        sessions_upserted = 0
        if objects_to_upsert:
            try:
                ExternalSessionReport.objects.bulk_create(
                    objects_to_upsert,
                    update_conflicts=True,
                    unique_fields=['session_id'],
                    update_fields=['group_name', 'agent_name', 'user_email',
                                   'status', 'dialogue_rounds', 'created_at'],
                )
                sessions_upserted = len(objects_to_upsert)
            except Exception:
                logger.warning('ExternalSessionReport bulk upsert failed', exc_info=True)
                session_warnings.append('session bulk upsert failed')

        resp = {'status': 'ok', 'sessions_upserted': sessions_upserted}
        if token_inserted:
            resp['token_inserted'] = token_inserted
        if session_warnings:
            resp['session_warnings'] = session_warnings
        return Response(resp)
