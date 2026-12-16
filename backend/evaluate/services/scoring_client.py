"""打分平台 HTTP 客户端。

请求参数：start/end（ISO str）/worker_id（int）/criteria（[{name, weight}] 评分细则）
响应字段：total_score（float|null）、item_scores（dict {name: avg}|null）、
         session_count（int）、sample_count（int）、report_html（str，可选）

地址与鉴权走环境变量 EVAL_SCORING_BASE_URL / EVAL_SCORING_TOKEN。
"""
import logging
import os
from datetime import datetime

import requests

from aiplatform import settings
from evaluate.utils.period import SHANGHAI_TZ

logger = logging.getLogger(__name__)

BASE_URL = settings.EVAL_SCORING_BASE_URL
TOKEN = settings.EVAL_SCORING_TOKEN
TIMEOUT = 30


def _headers():
    h = {'Content-Type': 'application/json'}
    if TOKEN:
        h['X-Api-Key'] = f'{TOKEN}'
    return h


def _iso(dt):
    if isinstance(dt, datetime):
        return dt.astimezone(SHANGHAI_TZ).isoformat()
    return str(dt)


def request_eval_async(worker_id, criteria, start, end, callback_url, period_type='week', period_key=None, report_id=None):
    """向评测平台发起异步评测请求（单个）。

    评测平台完成后 POST callback_url 回传结果，需携带 report_id。
    返回 (request_id_or_none, error_msg_or_none)。
    """
    if not BASE_URL:
        return None, 'scoring base url not set'
    payload = {
        'worker_id': worker_id,
        'start': _iso(start),
        'end': _iso(end),
        'criteria': criteria or [],
        'callback_url': callback_url,
        'period_type': period_type,
        'period_key': period_key,
        'report_id': report_id,
    }
    try:
        resp = requests.post(f'{BASE_URL}/api/v1/report-tasks', json=payload,
                             headers=_headers(), timeout=TIMEOUT)
        resp.raise_for_status()
        data = resp.json()
        return data.get('request_id'), None
    except Exception as exc:
        logger.warning('[EvalScoring] request_eval_async worker=%s failed: %s', worker_id, exc)
        return None, str(exc)


def request_eval_batch(workers, start, end, callback_url, period_type='week', period_key=None):
    """批量发起异步评测请求。

    workers: [{worker_id, config_snapshot, report_id, digital_worker, langfuse}]
    一次 POST，评测平台逐个完成后回调 callback_url。
    返回 (ok_bool, error_msg_or_none)。
    """
    if not BASE_URL:
        return False, 'scoring base url not set'
    if not workers:
        return True, None
    payload = {
        'start': _iso(start),
        'end': _iso(end),
        'callback_url': callback_url,
        'period_type': period_type,
        'period_key': period_key,
        'workers': [
            {'worker_id': w['worker_id'],
             'report_id': w.get('report_id'),
             'digital_worker': w.get('digital_worker') or {},
             'config_snapshot': w.get('config_snapshot') or [],
             'langfuse': w.get('langfuse') or {}}
            for w in workers
        ],
    }
    try:
        resp = requests.post(f'{BASE_URL}/api/v1/report-tasks', json=payload,
                             headers=_headers(), timeout=TIMEOUT * 3)
        resp.raise_for_status()
        return True, None
    except Exception as exc:
        logger.warning('[EvalScoring] request_eval_batch failed: %s', exc)
        return False, str(exc)
