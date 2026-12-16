"""评测周期工具：按 Asia/Shanghai 周日 00:00 切分派生 week_index。

week_index = 自 2026-08-30（周日 epoch）起的周序号。
"""
from datetime import datetime, timedelta, timezone
from django.conf import settings

SHANGHAI_TZ = timezone(timedelta(hours=8))
# 2026-08-30 是周日，作为 week_index epoch
EPOCH_SUNDAY = datetime(2026, 8, 30, 0, 0, 0, tzinfo=SHANGHAI_TZ)
WEEKS_RETENTION = 26


def _to_shanghai(dt):
    if dt.tzinfo is None:
        return dt.replace(tzinfo=SHANGHAI_TZ)
    return dt.astimezone(SHANGHAI_TZ)


def week_index_from_ts(t):
    """按 Asia/Shanghai 派生整数 week_index。周日 00:00 切分，左闭右开。"""
    sh = _to_shanghai(t)
    # 调整到该周日 00:00：往前找到本周日
    days_since_sunday = (sh.weekday() + 1) % 7  # 周日=0, 周一=1 ... 周六=6
    week_start = (sh - timedelta(days=days_since_sunday)).replace(
        hour=0, minute=0, second=0, microsecond=0)
    delta = week_start - EPOCH_SUNDAY
    return delta.days // 7


def week_start_end(week_index):
    """返回 (start, end) datetime（Asia/Shanghai, 左闭右开）。周日 00:00 起。"""
    start = EPOCH_SUNDAY + timedelta(weeks=week_index)
    end = start + timedelta(weeks=1)
    return start, end


def get_current_period(now=None):
    """返回进行中周期 (week_index, start, end)。"""
    if now is None:
        now = datetime.now(tz=SHANGHAI_TZ)
    wi = week_index_from_ts(now)
    start, end = week_start_end(wi)
    return wi, start, end


def get_recent_n_periods(n, now=None):
    """返回近 N 个已完成周 [(week_index, start, end), ...]，最旧在前，最新在末。

    排除当前进行中周，末位为最近一个已完成周（其 end = 上个周日 00:00）。
    """
    if now is None:
        now = datetime.now(tz=SHANGHAI_TZ)
    last_completed_wi = week_index_from_ts(now) - 1
    result = []
    for i in range(n - 1, -1, -1):
        wi = last_completed_wi - i
        start, end = week_start_end(wi)
        result.append((wi, start, end))
    return result


def month_key_from_ts(t):
    """按 Asia/Shanghai 派生月 key，格式 YYYYMM（整数）。"""
    sh = _to_shanghai(t)
    return sh.year * 100 + sh.month


def month_start_end(month_key):
    """月 key（YYYYMM）→ (start, end) datetime（Asia/Shanghai，左闭右开）。"""
    year, month = divmod(month_key, 100)
    start = datetime(year, month, 1, 0, 0, 0, tzinfo=SHANGHAI_TZ)
    if month == 12:
        end = datetime(year + 1, 1, 1, 0, 0, 0, tzinfo=SHANGHAI_TZ)
    else:
        end = datetime(year, month + 1, 1, 0, 0, 0, tzinfo=SHANGHAI_TZ)
    return start, end


def period_start_end(period_type, period_key):
    """按 period_type 分派到 week/month 起止计算。"""
    if period_type == 'month':
        return month_start_end(period_key)
    return week_start_end(period_key)


def month_key_from_ts(t):
    """按 Asia/Shanghai 派生月 key（YYYYMM 整数）。"""
    sh = _to_shanghai(t)
    return sh.year * 100 + sh.month


def month_start_end(month_key):
    """month_key(YYYYMM) → (start, end) datetime（Asia/Shanghai, 左闭右开）。"""
    year, month = divmod(month_key, 100)
    start = datetime(year, month, 1, 0, 0, 0, tzinfo=SHANGHAI_TZ)
    if month == 12:
        end = datetime(year + 1, 1, 1, 0, 0, 0, tzinfo=SHANGHAI_TZ)
    else:
        end = datetime(year, month + 1, 1, 0, 0, 0, tzinfo=SHANGHAI_TZ)
    return start, end


def period_start_end(period_type, period_key):
    """按 period_type 分派：week→week_start_end，month→month_start_end，day→day_start_end。"""
    if period_type == 'month':
        return month_start_end(period_key)
    if period_type == 'day':
        return day_start_end(period_key)
    return week_start_end(period_key)


def day_key_from_ts(t):
    """按 Asia/Shanghai 派生日 key，格式 YYYYMMDD（整数）。"""
    sh = _to_shanghai(t)
    return sh.year * 10000 + sh.month * 100 + sh.day


def day_start_end(day_key):
    """day_key(YYYYMMDD) → (start, end) datetime（Asia/Shanghai，左闭右开）。"""
    year, rest = divmod(day_key, 10000)
    month, day = divmod(rest, 100)
    start = datetime(year, month, day, 0, 0, 0, tzinfo=SHANGHAI_TZ)
    end = start + timedelta(days=1)
    return start, end


def weeks_in_month(month_key):
    """返回起始日(周日)落在该自然月内的 week_index 列表（升序）。

    一个周只归属于其起始日所在的自然月。
    """
    m_start, m_end = month_start_end(month_key)
    result = []
    wi = week_index_from_ts(m_start)  # 含月初的那一周（起始日可能在上月）
    while True:
        start, _ = week_start_end(wi)
        if start >= m_end:
            break
        if start >= m_start:
            result.append(wi)
        wi += 1
    return result


def current_period_key(period_type, now=None):
    """返回当前周期 key（int）。"""
    if now is None:
        now = datetime.now(tz=SHANGHAI_TZ)
    if period_type == 'week':
        return week_index_from_ts(now)
    if period_type == 'month':
        return month_key_from_ts(now)
    return day_key_from_ts(now)
