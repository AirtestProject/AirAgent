"""技能员工专属的沙箱镜像配置。"""

from settings import get_module_settings
from settings.schema import SettingsSection


class SkillWorkerSettings(SettingsSection):
    """技能员工镜像，缺省为空以触发降级。"""

    image: str = ""


def get_skill_worker_settings() -> SkillWorkerSettings:
    """读取技能员工集成配置，兼容既有镜像环境变量。"""
    return get_module_settings("skill_worker", SkillWorkerSettings, {
        "image": "CLOUD_AGENT_SANDBOX_IMAGE",
    })
