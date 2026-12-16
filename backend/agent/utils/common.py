import hashlib
import logging
import re
from datetime import timedelta

import requests

from aiplatform import settings

logger = logging.getLogger(__name__)


def sanitize_channel_group_name(name: str) -> str:
    """Ensure channel layer group name is ASCII-safe (alnum/hyphen/underscore/period)
    and length < 100. Non-ASCII parts are replaced by a deterministic MD5 hash segment.

    This MUST be used on both the producer side (group_send) and the consumer side
    (group_add) to guarantee they join/send to the same channel group.
    """
    if re.fullmatch(r'[a-zA-Z0-9._\-]{1,99}', name):
        return name
    safe_part = re.sub(r'[^a-zA-Z0-9._\-]', '', name)[:60]
    hash_suffix = hashlib.md5(name.encode('utf-8')).hexdigest()[:16]
    return f"{safe_part}_{hash_suffix}"


# 处理用户名与邮箱的映射关系

def username2email(username: str) -> str:
    """将用户名转换为邮箱"""
    if '@' in username:
        return username
    domain = getattr(settings, 'USER_EMAIL_DOMAIN', '')
    if not domain:
        return f"{username}@example.com"
    if str(username).startswith(("wb.", "pb.")):
        return f"{username}@mesg.{domain}"
    return f"{username}@{domain}"


def clean_character_mixed(value, prefer="cn"):
    """
    清洗中英文混合字段，只保留纯中文或纯英文。
    prefer: "cn" 保留中文, "en" 保留英文
    """
    has_cn = bool(re.search(r'[\u4e00-\u9fff]', value))
    has_en = bool(re.search(r'[a-zA-Z]', value))

    if has_cn and has_en:  # 混合了才处理
        if prefer == "cn":
            return re.sub(r'[a-zA-Z]', '', value).strip()
        else:
            return re.sub(r'[\u4e00-\u9fff]', '', value).strip()
    return value


def match_hitl_config(review: dict, config, related_person=None) -> bool:
    """检查 session 的 review 内容是否与 HitlTimeoutConfig 的匹配规则命中。

    路径 A（hitl_id 非空）：
      选择题：review.user_feedback_schema 的 options label 与 config.match_option_values 有交集
      填空题：review.user_input_schema 的 field name 与 config.match_input_defaults 的 key 有交集
      工具确认：review.confirmation_requests 非空即命中

    路径 B（hitl_id 为空，step_requirements 非空）：
      从 step_requirements[-1].executor_requirements[-1] 提取 feedback/input schema 做同样匹配

    前置过滤：config.match_users 非空且 related_person 非空时，须匹配才继续。
    """
    # ── match_users 前置过滤（为空或关联人为空时跳过）──
    match_users = config.match_users or []
    if match_users and related_person:
        allowed = set()
        for item in match_users:
            if isinstance(item, dict):
                allowed.update(filter(None, [
                    str(item.get('username') or '').strip(),
                    str(item.get('last_name') or '').strip(),
                ]))
        if not (set(related_person) & allowed):
            logger.info('[match_hitl_config] match_users not hit, related_person=%s, allowed=%s',
                        related_person, allowed)
            return False

    user_feedback_schema = review.get('user_feedback_schema') or []
    user_input_schema = review.get('user_input_schema') or []
    confirmation_requests = review.get('confirmation_requests') or []

    # 路径 A: 顶层 schema
    if user_feedback_schema and isinstance(user_feedback_schema, list):
        first = user_feedback_schema[0] if isinstance(user_feedback_schema[0], dict) else {}
        options = first.get('options') or []
        labels = {str(o.get('label', '')) for o in options if isinstance(o, dict)}
        logger.info('[match_hitl_config] review feedback labels=%s, config.match_option_values=%s',
                    labels, config.match_option_values)
        matched = labels & set(config.match_option_values)
        if matched:
            logger.info('[match_hitl_config] matched options: %s', matched)
        return bool(matched)

    if user_input_schema and isinstance(user_input_schema, list):
        fields = set()
        for item in user_input_schema:
            if isinstance(item, dict):
                n = str(item.get('name') or item.get('id') or '').strip()
                if n:
                    fields.add(n)
        logger.info('[match_hitl_config] review input fields=%s, config.match_input_defaults keys=%s',
                    fields, list(config.match_input_defaults.keys()))
        matched = fields & set(config.match_input_defaults.keys())
        if matched:
            logger.info('[match_hitl_config] matched input fields: %s', matched)
        return bool(matched)

    if confirmation_requests:
        logger.info('[match_hitl_config] confirmation_requests found, count=%d, matched',
                    len(confirmation_requests))
        return True

    # 路径 B: step_requirements 内嵌 schema
    step_reqs = review.get('step_requirements') or []
    if step_reqs and isinstance(step_reqs, list):
        for req in reversed(step_reqs):
            if not isinstance(req, dict):
                continue
            executor_reqs = req.get('executor_requirements') or []
            if not executor_reqs or not isinstance(executor_reqs, list):
                continue
            er = executor_reqs[-1]
            if not isinstance(er, dict):
                continue
            tool_exec = er.get('tool_execution') or {}

            # 选择题
            er_feedback = (er.get('user_feedback_schema') or
                           (tool_exec.get('user_feedback_schema') if isinstance(tool_exec, dict) else None) or [])
            if er_feedback and isinstance(er_feedback, list):
                first = er_feedback[0] if isinstance(er_feedback[0], dict) else {}
                options = first.get('options') or []
                labels = {str(o.get('label', '')) for o in options if isinstance(o, dict)}
                logger.info('[match_hitl_config][step_req] feedback labels=%s, config.match_option_values=%s',
                            labels, config.match_option_values)
                matched = labels & set(config.match_option_values)
                if matched:
                    logger.info('[match_hitl_config][step_req] matched options: %s', matched)
                    return True

            # 填空题
            er_input = (er.get('user_input_schema') or
                        (tool_exec.get('user_input_schema') if isinstance(tool_exec, dict) else None) or [])
            if er_input and isinstance(er_input, list):
                fields = set()
                for item in er_input:
                    if isinstance(item, dict):
                        n = str(item.get('name') or item.get('id') or '').strip()
                        if n:
                            fields.add(n)
                logger.info('[match_hitl_config][step_req] input fields=%s, config.match_input_defaults keys=%s',
                            fields, list(config.match_input_defaults.keys()))
                matched = fields & set(config.match_input_defaults.keys())
                if matched:
                    logger.info('[match_hitl_config][step_req] matched input fields: %s', matched)
                    return True

    return False



def get_holidays():
    """拉取当年节假日安排，返回 ``(节假日集合, 补班日集合)``（``YYYYMMDD`` 字符串）。

    - 节假日：items 中 ``is_holiday=true``（法定放假，含调休连休）。
    - 补班日：items 中 ``is_holiday=false``（落在周末但需上班的调休补班）。

    普通周末不入集合，由 :func:`is_workday` 按 weekday 兜底判定，故天然支持跨年。

    接口返回格式::

        {"items": [{"date": "20260101", "type": 0,
                    "name": "元旦", "is_holiday": true}, ...]}
    """
    url = getattr(settings, 'HOLIDAY_API_URL', '')
    if not url:
        return set(), set()
    items = []
    try:
        response = requests.get(url, timeout=5)
        response.raise_for_status()
        items = response.json().get('items') or []
    except requests.RequestException as e:
        logger.error(f"Failed to fetch holidays: {e}")
        items = []

    holiday_dates = set()
    workday_overrides = set()
    for it in items:
        if not isinstance(it, dict):
            continue
        d = str(it.get('date') or '').strip()
        if not d:
            continue
        if it.get('is_holiday'):
            holiday_dates.add(d)
        else:
            workday_overrides.add(d)
    return holiday_dates, workday_overrides


def is_workday(dt, holiday_dates, workday_overrides=None) -> bool:
    """dt 是否为工作日：补班日→是，法定节假日→否，其余按周末（周六日为非工作日）。"""
    ds = dt.strftime('%Y%m%d')
    if workday_overrides and ds in workday_overrides:
        return True
    if ds in (holiday_dates or set()):
        return False
    return dt.weekday() < 5


def subtract_working_days(end_dt, days, holiday_dates, workday_overrides=None):
    """从 ``end_dt`` 往回数 ``days`` 个工作日，跳过周末与节假日，保留原时刻。"""
    cur = end_dt
    remaining = days
    step = timedelta(days=1)
    guard = days * 3 + 30  # 防节假日数据异常导致死循环
    while remaining > 0 and guard > 0:
        cur = cur - step
        guard -= 1
        if is_workday(cur, holiday_dates, workday_overrides):
            remaining -= 1
    if remaining > 0:
        logger.warning('[subtract_working_days] guard exhausted, remaining=%d days=%d',
                       remaining, days)
    return cur
