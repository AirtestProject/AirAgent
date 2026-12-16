# coding=utf-8
"""计费日期类型（工作日 / 周末 / 法定节假日）判定模块。

供 ``daily_schedule_holiday`` 计费策略使用：该策略的档位用 ``days`` 字段声明其生效的日期
类型，本模块负责把日期串的 ``days`` 解析为合法取值，并把请求发生日判定为三种类型之一：

  - ``workday``：周一至周五且非法定节假日；
  - ``weekend``：周六、周日（**严格按星期几**判定，与是否放假无关——调休把周末改成上班日时
    仍判为 ``weekend``）；
  - ``statutory_holiday``：法定放假日（元旦、春节、中秋、国庆等）。

三种类型互斥且完备，任意一天恰好属于一种，因此选档无需定义类型之间的优先级。

法定节假日判定复用 ``utils.holiday_calendar``（本地配置覆盖周末规则）。注意该
模块的 ``is_holiday`` 把周末也判为"放假"，所以本模块
**先用星期几划出周末**，只在周一至周五内用 ``is_holiday`` 区分 ``statutory_holiday`` 与
``workday``。其直接结果是"落在周末的法定节假日"归为 ``weekend``：日历数据只提供"是否放假"
的布尔判定，无法区分"普通周末"与"假期中的周末"，而典型配置中两者本就同档同价
（``days: ["weekend", "statutory_holiday"]``）。

判定与解析均为纯同步函数，且不访问网络或文件：日历在模块导入时加载一次，
在线算费与离线回填使用相同的本地日历配置，无需额外预热。
"""

from __future__ import annotations

from datetime import date
from typing import Any

from utils.holiday_calendar import is_holiday

# 计费日期类型取值（与上游 ``days`` 字段字面量一致）。
DAY_TYPE_WORKDAY = "workday"
DAY_TYPE_WEEKEND = "weekend"
DAY_TYPE_STATUTORY_HOLIDAY = "statutory_holiday"

# 合法取值集合（解析时用于过滤未知取值；顺序仅用于文档展示，不参与判定）。
DAY_TYPES: tuple[str, ...] = (
    DAY_TYPE_WORKDAY,
    DAY_TYPE_WEEKEND,
    DAY_TYPE_STATUTORY_HOLIDAY,
)

_DAY_TYPE_SET = frozenset(DAY_TYPES)


def parse_day_types(days_data: Any) -> list[str]:
    """解析档位的 ``days`` 字段为合法日期类型列表。

    days 形如 ``["workday"]`` / ``["weekend", "statutory_holiday"]``。取值按去首尾空格并
    忽略大小写解释（兼容上游 ``"Workday"`` 一类写法）；未知取值、非字符串取值（含
    ``None``、数字、布尔）与空串一律跳过，重复取值去重并保留上游顺序。

    Args:
        days_data: 上游档位中的 days 字段。

    Returns:
        list[str]：去重后的日期类型列表；非法输入返回空列表
            （语义为"不受日期类型限制"）。
    """
    if not isinstance(days_data, list):
        return []
    result: list[str] = []
    for item in days_data:
        if not isinstance(item, str):
            continue
        day_type = item.strip().lower()
        if day_type in _DAY_TYPE_SET and day_type not in result:
            result.append(day_type)
    return result


def classify_day(day: date) -> str:
    """判定某个日历日期的计费日期类型（Asia/Shanghai 口径由调用方换算）。

    判定顺序：先按星期几划出周末，再在周一至周五内用 ``holiday_calendar.is_holiday``
    区分法定节假日与工作日（``is_holiday`` 把周末也视为放假，故不能作为唯一判据）。

    Args:
        day: 请求发生日的日历日期（调用方已换算到 ``Asia/Shanghai`` 时区）。

    Returns:
        str: ``workday`` / ``weekend`` / ``statutory_holiday`` 三者之一。
    """
    if day.isoweekday() >= 6:
        return DAY_TYPE_WEEKEND
    return DAY_TYPE_STATUTORY_HOLIDAY if is_holiday(day) else DAY_TYPE_WORKDAY


__all__ = [
    "DAY_TYPE_WORKDAY",
    "DAY_TYPE_WEEKEND",
    "DAY_TYPE_STATUTORY_HOLIDAY",
    "DAY_TYPES",
    "parse_day_types",
    "classify_day",
]
