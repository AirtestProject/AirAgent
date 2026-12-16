"""演示智能体的部署配置，与公开配置 schema 分离。"""

from settings import get_module_settings
from settings.schema import SettingsSection


class AsyncTaskSettings(SettingsSection):
    """独立运行异步任务演示时使用的项目组。"""

    group_name: str = ""


def get_async_task_settings() -> AsyncTaskSettings:
    """读取异步任务演示配置。"""
    return get_module_settings("async_task", AsyncTaskSettings, {
        "group_name": "ASYNC_TASK_AGENT_GROUP_NAME",
    })
