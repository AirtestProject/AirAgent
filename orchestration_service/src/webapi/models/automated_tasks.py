# coding=utf-8
"""自动化定时任务（``/agent/automated-tasks-api``）相关 DTO。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class AutomatedTaskNotifyTarget(BaseModel):
    """定时任务通知目标（notify_config.targets 单项）。"""

    target_type: str
    target_id: str = ""
    display_name: str = ""


class AutomatedTaskNotifyConfig(BaseModel):
    """定时任务通知设置（notify_config）。

    ``notify_mode`` 为 ``custom`` 时需提供至少一个 ``targets``；``timeout_minutes``
    仅 ``custom`` 模式有效。通知开关（on_*）缺省关闭，由后端按 enabled 语义处理。
    """

    notify_mode: Literal["off", "follow_global", "custom"] = "off"
    enabled: bool = True
    on_start: bool = False
    on_success: bool = False
    on_failure: bool = False
    on_timeout: bool = False
    on_hitl: bool = False
    targets: list[AutomatedTaskNotifyTarget] = Field(default_factory=list)
    timeout_minutes: int | None = None


class AutomatedTaskResultNotifyTarget(BaseModel):
    """定时任务结果推送目标（result_notify_config.targets 单项）。

    ``target_type`` 无需 LLM 传入：群聊 / 单聊目标由渠道适配器根据 ``target_id``
    判定，LLM 即便传了也会
    被推断结果覆盖，避免把推送打到错误的目标类型上。

    只有 ``task_creator``（推送给任务创建者）无法由 id 表达，必须显式传入；该类型下
    ``target_id`` 无意义，传空串即可。
    """

    target_type: str | None = None
    target_id: str = ""
    display_name: str = ""


class AutomatedTaskResultNotifyConfig(BaseModel):
    """定时任务结果推送设置（result_notify_config）。

    ``enabled=True`` 时 ``targets`` 至少需要 1 项，该跨字段约束由调用方（工具层）
    校验并给出面向 LLM 的错误提示，不在模型内做 validator：后端对非法组合的报文
    同样会拒绝，本地提前拦截只是为了给出更清晰的失败原因。

    ``at_all`` / ``at_uids`` 仅对 IM 群聊目标生效。
    """

    enabled: bool = True
    targets: list[AutomatedTaskResultNotifyTarget] = Field(default_factory=list)
    at_all: bool = False
    at_uids: list[str] = Field(default_factory=list)


class AutomatedTaskDigitalWorker(BaseModel):
    """定时任务绑定的数字员工（digital_workers 列表单项）。

    ``name`` 为网页上显示的 ID（如 ``project-hackernews-chat``）。
    """

    name: str


class AutomatedTaskCreateRequest(BaseModel):
    """创建自动化定时任务的请求体（POST /agent/automated-tasks-api）。

    ``source`` 由接口自动标记为 ``agent``，无需显式传入。
    """

    name: str = Field(..., max_length=128, description="任务名称，最大 128 字符")
    prompt: str = Field(..., description="执行提示词")
    group_name: str = Field(..., description="所属项目组名称（自动转小写）")
    create_user_email: str = Field(
        default="",
        description="任务创建者邮箱（当前登录用户），由调用方从会话状态注入",
    )
    frequency_type: Literal["daily", "interval", "once"] = "daily"
    exec_time: str | None = None
    interval_value: int | None = None
    interval_unit: Literal["minutes", "hours"] | None = None
    weekdays: list[int] = Field(default_factory=list)
    start_date: str | None = None
    end_date: str | None = None
    skills: list[str] = Field(default_factory=list)
    docsets: list[dict] = Field(default_factory=list)
    digital_workers: list[AutomatedTaskDigitalWorker] = Field(default_factory=list)
    model: str = "auto"
    scope: Literal["private", "project"] = "private"
    notify_config: AutomatedTaskNotifyConfig | None = None
    result_notify_config: AutomatedTaskResultNotifyConfig | None = None
    source_session_id: str = Field(
        ...,
        description=(
            "创建该定时任务的会话 session_id（外层工作流会话，不含 :loop / :direct 等"
            "子会话后缀），由调用方从 run_context 注入"
        ),
    )


class AutomatedTaskCreateResponse(BaseModel):
    """创建自动化定时任务的响应体。"""

    id: int
    name: str = ""
    prompt: str = ""
    frequency_type: str = ""
    exec_time: str | None = None
    weekdays: list[int] = Field(default_factory=list)
    start_date: str | None = None
    end_date: str | None = None
    skills: list[str] = Field(default_factory=list)
    docsets: list[dict] = Field(default_factory=list)
    digital_workers: list[dict] = Field(default_factory=list)
    model: str = "auto"
    source: str = "agent"
    scope: str = "private"
    group: int | None = None
    user: int | None = None
    user_username: str = ""
    is_enabled: bool = True
    last_run_at: str | None = None
    next_run_at: str | None = None
    frequency_display: str = ""
    created_at: str = ""
    updated_at: str = ""
