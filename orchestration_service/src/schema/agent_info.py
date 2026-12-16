from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator


class AgentProto(StrEnum):
    A2A = "a2a"
    AGNO = "agno"
    LOCAL = "local"


class DigitalWorkerSigningKey(BaseModel):
    """数字员工 JWT 签名密钥的密文载体（随"获取数字员工信息"接口返回）。

    ``kid``：JWKS key id，非可选（pydantic 校验保证非空），签发时写入 JWT
    JOSE header 供 AgentOS 侧 jwks_file 验签按 kid 路由选钥。
    ``private_key_encrypted``：Fernet 加密后的 RS256 私钥 PEM 密文。
    ``private_key``：**不来自接口返回**，默认空串，仅用于在进程内存中缓存
    解密后的私钥（当前实现中解密结果缓存于请求级 ContextVar，本字段保留兼容）。
    """

    kid: str
    private_key_encrypted: str
    private_key: str = ""


def is_sandbox_worker(worker_type: Any, sandbox_id: Any = None) -> bool:
    """按员工类型或非空沙箱标识判断执行环境；空值不视为沙箱。"""
    kind = str(worker_type).strip() if worker_type is not None else ""
    identifier = str(sandbox_id).strip() if sandbox_id is not None else ""
    return kind == "skills" or bool(identifier)


def normalize_output_contract(data: Any) -> Any:
    """归一输出契约，保留异常事实而不拒绝整条员工；不修改调用方数据。"""
    if not isinstance(data, Mapping):
        return data
    normalized = dict(data)
    schema = normalized.get("output_schema")
    invalid = normalized.get("output_schema_invalid", False) is not False
    if schema is not None and not isinstance(schema, dict):
        invalid = True
    normalized["output_schema"] = schema if isinstance(schema, dict) else {}
    normalized["output_schema_invalid"] = invalid
    return normalized


class AgentInfo(BaseModel):
    agent_id: str = ""
    name: str

    # 数字员工的展示名（站点侧 ``display_name``，用户可见的友好名称）。
    # 仅用于"展示 + 指代消解"：渲染进 available_agents 的 ``name`` 属性，使用户在
    # 对话中用展示名指定员工时，编排 LLM 能把它对应回同一 ``<agent>`` 的 ``id``。
    # 不参与任何 ID 语义——agent_id 仍由 group_name + name 拼装
    # （见 ``webapi.models.digital_worker._build_group_agent_id``）；空串表示站点未提供，
    # 此时清单不输出该属性。
    display_name: str = ""

    # 平台协议使用的员工裸名（IM 记忆提供链的 ``agent_key``）。
    #
    # 取值必须是站点下发的**原始裸 name**：大小写敏感、不去首尾空白、不剥组前缀、
    # 不换成任一仓库的 worker 主键。它与 ``name`` 不同——``name`` 是内部解析用的
    # ``{group}-{name}`` 前缀形态，而平台侧只认裸名，两者混用会让 prepare 因
    # 身份不符被拒（或更糟：匹配到别的员工）。
    #
    # 空串表示"本实例未提供裸名"：本地测试员工、旧序列化快照、非常规构造路径都是这种
    # 情况。此时普通任务照常运行，但记忆提供**拒用**（不猜名、不用 display_name 或
    # pk 顶替），等待正常同步拿到真实字段。
    platform_agent_key: str = ""

    @field_validator("display_name", mode="before")
    @classmethod
    def normalize_display_name(cls, v: Any) -> str:
        """归一展示名：非字符串（含 None）视为未提供，字符串去首尾空白。

        展示名是可选展示信息，缺失/脏值一律降级为空串（渲染 available_agents 时省略
        ``name`` 属性），绝不因它让员工解析失败。放在 AgentInfo 这一层是因为构造点
        不止站点响应一处：历史序列化态、follow-up 配置、本地测试员工、agent_store
        回源等都会反序列化本模型，统一在此归一可避免各处重复处理。归一结果幂等，
        故序列化态里始终是字符串。
        """
        if not isinstance(v, str):
            return ""
        return v.strip()

    description: str = Field(
        default="",
        description="自然语言描述 agent 的职责和擅长领域，帮助编排器准确选择 agent",
    )
    version: str
    proto: AgentProto = Field(default=AgentProto.AGNO)
    endpoint: str
    # 数字员工声明的输入契约（站点下发的 JSON Schema 形态字典）。
    #
    # 取值语义：None 表示员工未声明契约，即该员工接受普通文本输入。
    #
    # 用途：编排侧据此判断"跨员工历史上下文能否拼进本轮员工的输入"。声明了契约的
    # 员工，其侧（agno Agent/Workflow 的 ``input_schema``）会对收到的输入做
    # ``validate_input`` 校验——字符串必须先能 ``json.loads`` 成契约对象，否则在
    # 模型看到输入之前就报错。因此有契约时禁止拼接自由文本。
    input_schema: dict[str, Any] | None = Field(
        default=None,
        description=(
            "数字员工声明的输入契约（JSON Schema 字典）。None 表示未声明，"
            "该员工接受普通文本输入。"
        ),
    )
    output_schema: dict[str, Any] = Field(default_factory=dict)
    # 异常契约不影响员工可用性，但不能当作已确认自由文本；必须随内部态保留。
    output_schema_invalid: bool = False

    @model_validator(mode="before")
    @classmethod
    def normalize_output_contract(cls, data: Any) -> Any:
        """统一直接构造及历史态回读的输出契约兼容策略。"""
        return normalize_output_contract(data)

    @field_validator("input_schema", mode="before")
    @classmethod
    def normalize_input_schema(cls, v: Any) -> dict[str, Any] | None:
        """归一输入契约：非字典取值与空字典一律降级为 None。

        契约字段只服务"本轮输入能否拼接"这一判断，属"有则更好"的信息。站点字段
        刚上线、序列化态为旧版本、或取值形态漂移（字符串/列表）时，不得让整条员工
        记录在校验期抛错——``get_all_online_agents`` 逐条容错，一条坏数据会让该
        员工不进 agent_store，用户点名它的任务最终以 DIGITAL_WORKER_UNAVAILABLE
        失败，代价远大于丢失一份契约。归一结果幂等，故序列化态里只可能是字典或 None。
        """
        if not isinstance(v, dict):
            return None
        return v or None

    status: Literal["ENABLED", "DISABLED", "DEPRECATED"] = "ENABLED"

    visible_scope: list[str] = Field(
        description=(
            "Agent 可见范围列表，支持三种类型的条目："
            "（1）'public'：保留值，表示所有用户可见；"
            "（2）项目名（不含 '@'）：表示该项目的所有成员可见；"
            "（3）用户标识（含 '@'，如 'user@example.com'）：表示仅该用户可见，匹配时大小写不敏感。"
            "'public' 不可与其他条目混合使用。"
        ),
    )

    @field_validator("visible_scope")
    @classmethod
    def validate_visible_scope(cls, v: list[str]) -> list[str]:
        """校验 visible_scope 合法性。

        规则：
        1. 列表不能为空
        2. 条目不能重复（用户标识含 '@' 时大小写不敏感去重）
        3. 'public' 不能与其他条目混合使用
        """
        if not v:
            raise ValueError("visible_scope 不能为空列表")
        # 大小写不敏感去重：用户标识（含 '@'）统一转小写后比较
        normalized = [entry.lower() if "@" in entry else entry for entry in v]
        if len(normalized) != len(set(normalized)):
            raise ValueError("visible_scope 中存在重复的条目（用户标识比较时大小写不敏感）")
        if "public" in v and len(v) > 1:
            raise ValueError(
                '"public" 不能与其他条目混合使用，'
                '["public"] 表示对所有用户可见'
            )
        return v

    need_auth: bool = Field(
        default=False,
        description=(
            "该数字员工是否要求鉴权。为 True 时编排方用自身 RS256 私钥签发 JWT，"
            "经 agno 标准接口(arun/acontinue_run/cancel)的 auth_token 下发；"
            "为 False 时不添加认证头。"
        ),
    )

    signing_key: DigitalWorkerSigningKey | None = Field(
        default=None,
        exclude=True,
        repr=False,
        description=(
            "数字员工 JWT 签名密钥的密文载体（kid + private_key_encrypted），随"
            "获取数字员工信息接口返回透传。仅作进程内存透传，供 acquire_signing_key "
            "运行时 Fernet 解密取私钥——exclude=True 保证不进 to_internal_state / "
            "model_dump 等序列化态，绝不落库或进入 session_state / step 输出。"
            "解密后的私钥仅缓存于请求级 ContextVar（见 digital_worker/jwt_token_issuer.py）。"
        ),
    )

    # 云端数字员工（沙箱预加载 skill）执行前沙箱预检使用。
    # skills 以 dict 形式携带（结构与 SkillsResponse 对齐），避免 schema.agent_info
    # 引用 webapi 造成循环依赖（webapi.resources.workers 顶部已 import 前者）；
    # provision 原生接受 list[SkillsResponse | dict]，dict 可直接透传。
    worker_type: str = ""
    sandbox_id: str = ""
    skills: list[dict[str, Any]] = Field(default_factory=list)
    # 数字员工使用的 coding agent cli：决定沙箱预置时启动哪个 agno agent wrapper，以及
    # agent_url 的路径段（对应各 wrapper 内 AgentOS agent 的 id）。未知值在预置
    # 侧回落字段默认值。
    cli: str = "claudecode"

    # 数字员工所属类别（站点侧的员工分类名，如「用例生成」）。仅作元数据透传：
    # 请求方未下发 L3 报告的 ``stage`` 时，按该类别推导 stage，
    # 故必须随 AgentInfo 走到数字员工执行处与 session_state。
    # 空串表示未分类（如本地测试 workflow 与旧序列化态），不参与推导。
    # 注意：该字段不进渲染给 LLM 的 agent 清单（见 utils/render.py 的字段白名单），
    # 因此不影响提示词体积与 KV-cache 前缀。
    category_name: str = ""

    # ── 后置串跑（follow-up）配置 ──
    # follow_up_worker_id：后置数字员工的 agent_id。该员工执行完成（succeeded）后，
    # 系统在编排计划/直连步骤列表于其后单跳追加一个由后置员工执行的合成步骤；
    # 默认 None 即无 follow_up，行为与引入本能力前完全一致。单跳语义：由展开引入
    # 的后置员工自身的 follow_up 配置不再递归展开（见 digital_worker.followup）。
    # follow_up_trigger：串跑准入条件；首期仅 "completed"（前置成功才串跑）生效，
    # "always" 已定义接口形状但按 completed 处理并告警（二期落地准入放宽）。
    follow_up_worker_id: Optional[str] = Field(
        default=None,
        description="后置串跑数字员工的 agent_id；该员工执行成功后自动追加执行其后置员工。None 表示无后置。",
    )
    follow_up_trigger: Literal["completed", "always"] = Field(
        default="completed",
        description="后置串跑触发条件：completed=前置成功后串跑（默认）；always=暂按 completed 处理（二期实现）。",
    )

    def to_internal_state(self) -> dict[str, Any]:
        """序列化为服务端内部运行态。

        ``need_auth`` 是普通布尔字段，可随 ``model_dump`` 正常序列化与持久化，
        无敏感信息保护需求（旧 ``auth_token`` 的 exclude/补回逻辑已随字段移除）。
        """
        return self.model_dump(mode="json")
