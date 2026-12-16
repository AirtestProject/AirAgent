# coding=utf-8
"""数字员工 DTO：会话下发的员工引用与站点员工记录。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, field_validator, model_validator

from webapi.models.skills import SkillsResponse
from schema.agent_info import (
    AgentInfo, DigitalWorkerSigningKey, normalize_output_contract,
)


def _build_group_agent_id(group_name: str, name: str) -> str:
    """根据项目组和数字员工名称生成 Agent ID。

    Args:
        group_name: 数字员工所属项目组名称。
        name: 数字员工原始名称。

    Returns:
        str: 由项目组和原始名称组成的 Agent ID。
    """
    if not group_name:
        return name
    return f"{group_name}-{name}"


class DigitalWorkerModel(BaseModel):
    """数字员工引用 DTO，表示用户指定的子 Agent。

    与执行对象 ``digital_worker.DigitalWorker`` 区分：本类只承载员工引用信息，
    不提供执行能力。
    """

    name: str
    agent_url: str
    description: str = ""
    display_name: str = ""
    group_name: str = ""
    agent_id: str = ""
    visibility: list[str] = Field(default_factory=list)

    def model_post_init(self, __context) -> None:
        """实例化后处理：补齐 Agent ID 和默认可见范围。"""
        if not self.agent_id:
            self.agent_id = _build_group_agent_id(self.group_name, self.name)
        if not self.visibility:
            self.visibility = ["public"]


class DigitalWorkerResponse(BaseModel):
    agent_url: str
    group_name: str
    name: str
    # 数字员工展示名（站点侧对用户可见的名称）。旧响应缺该字段时为空串，
    # 与 AgentInfo 的同名字段一致（见 schema.agent_info.AgentInfo）。
    display_name: str = ""
    description: str
    scope: list[str]
    is_online: bool
    auth_enabled: bool
    signing_key: DigitalWorkerSigningKey | None = None
    category_name: str = ""  # 数字员工所属类别，主Agent自动上传L3报告时使用
    # 数字员工声明的输入契约（JSON Schema 形态字典），由站点透传。
    # 站点未设置时该字段为 None（缺字段、显式 null、空字典均归一为 None），
    # 表示该员工接受普通文本输入。编排侧据此判断跨员工历史上下文能否拼进本轮输入。
    input_schema: dict[str, Any] | None = None
    # 输出契约参与自报准入；不能在转换时丢弃而把结构化员工当成自由文本员工。
    output_schema: dict[str, Any] = Field(default_factory=dict)

    output_schema_invalid: bool = False

    @model_validator(mode="before")
    @classmethod
    def _normalize_output_contract(cls, data: Any) -> Any:
        """异常输出契约不丢弃员工，仅保留禁止自报的事实。"""
        return normalize_output_contract(data)

    @field_validator("display_name", mode="before")
    @classmethod
    def _normalize_display_name(cls, value: Any) -> str:
        """把展示名归一为字符串，脏值一律降级为空串。

        展示名只用于清单展示与"名称→agent_id"指代消解，属"有则更好"的可选信息，
        因此 ``null`` / 数字 / 布尔 / 容器等任何非字符串取值（站点字段刚上线、
        库列可空时很常见）都视为"未提供"，不得让它把整条员工判为非法——
        ``get_all_online_agents`` 是逐条容错跳过（见该方法），一条坏数据会让该员工
        不进 agent_store，用户点名它的任务最终以 DIGITAL_WORKER_UNAVAILABLE 失败。
        字符串取值去首尾空白，保证 name 属性不带空白且纯空白视为未提供。
        """
        if not isinstance(value, str):
            return ""
        return value.strip()

    @field_validator("input_schema", mode="before")
    @classmethod
    def _normalize_input_schema(cls, value: Any) -> dict[str, Any] | None:
        """把输入契约归一为字典或 None，脏值降级为 None。

        与展示名同一条容错思路：契约只服务"本轮输入能否拼接"这一判断，站点字段
        刚上线、库列可空、或取值形态漂移（字符串/列表）时，都按"未声明"处理，
        不得让 ``model_validate`` 抛错把整条员工记录丢掉（逐条容错见
        ``WorkersResource.get_all_online_agents``）。空字典同样表示未声明。
        """
        if not isinstance(value, dict):
            return None
        return value or None

    # 云端数字员工使用
    worker_type: str = ""
    sandbox_id: str = ""
    skills: list[SkillsResponse] = Field(default_factory=list)
    # 数字员工使用的 coding agent cli，执行期预检恢复时
    # 据此选沙箱内启动命令与 agent_url 路径。
    cli: str = "claudecode"
    # 后置串跑（follow-up）配置，站点侧排期中：旧响应缺省这两个字段时按
    # "无 follow_up" 处理（默认值），保证对旧响应完全兼容。
    # follow_up_worker_id 约定为后置员工可被注册表解析的 agent_id（即
    # _build_group_agent_id 形态的 "{group}-{name}"），空串视为未配置。
    follow_up_worker_id: str = ""
    follow_up_trigger: str = "completed"

    def to_AgentInfo(self) -> AgentInfo:
        agent_id = _build_group_agent_id(self.group_name, self.name)

        return AgentInfo(
            agent_id=agent_id,
            name=agent_id,
            # 平台裸名原样保留：IM 记忆提供链的 agent_key 恰为站点下发的
            # ``name``（大小写敏感、不带组前缀、不经任何 pk）。上面的 name 已是
            # ``{group}-{name}`` 前缀形态，裸名会在这一步丢失，故必须单独赋值；
            # 不得从 agent_id 反推剥前缀——员工名里本身就可能含连字符。
            platform_agent_key=self.name,
            # 展示名透传：渲染进 available_agents 的 name 属性，使用户以数字员工
            # 名称指定员工时，编排器能据此把名称对应到 agent_id。取值已在
            # _normalize_display_name 归一（非字符串/纯空白 → 空串，表示站点未提供）。
            display_name=self.display_name,
            description=self.description,
            version="1.0",
            endpoint=self.agent_url,
            visible_scope=self.scope if self.scope else ["public"],
            need_auth=self.auth_enabled,
            # 透传 signing_key 密文载体（kid + private_key_encrypted），
            # 供运行时 acquire_signing_key Fernet 解密取私钥。exclude=True 保证
            # 其不进 AgentInfo 序列化态（to_internal_state / model_dump），
            # 绝不落库或进入 session_state / step 输出。
            signing_key=self.signing_key,
            # 输入契约透传：编排侧据此判断跨员工历史上下文能否拼进本轮员工输入。
            # None 表示员工未声明契约（接受普通文本输入）。
            input_schema=self.input_schema,
            output_schema=self.output_schema,
            output_schema_invalid=self.output_schema_invalid,
            category_name=self.category_name,
            # 云端数字员工：透传沙箱信息供执行前沙箱预检使用。
            # skills 转 dict 列表（AgentInfo 字段类型为 list[dict]，避免循环依赖）。
            worker_type=self.worker_type,
            sandbox_id=self.sandbox_id,
            skills=[s.model_dump() for s in self.skills],
            cli=self.cli,
            # follow_up 映射：空串归一为 None（未配置）；trigger 白名单外
            # 回落默认 completed，避免站点侧脏值让整条员工在转换期抛错。
            follow_up_worker_id=self.follow_up_worker_id or None,
            follow_up_trigger=(
                "always" if self.follow_up_trigger == "always" else "completed"
            ),
        )
