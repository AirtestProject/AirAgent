# coding=utf-8
"""创建平台定时任务工具集。

供主 Agent 按用户意图在 QA Agent 平台创建自动化定时任务：
  - ``create_scheduled_task``：调用平台 ``POST /agent/automated-tasks-api`` 接口，
    创建一个按天 / 按间隔 / 单次触发的定时任务（source 由接口自动标记为 agent）。

设计考量：
- 独立小模块而非并入现有 Toolkit：定时任务创建与"计划编排 / 子 Agent 调用 /
  平台知识"职责无耦合，保持模块内聚（遵循 AGENTS.md「优先添加新模块」）。
- ``group_name`` 不从工具入参取、而从 ``run_context.session_state["_project"]`` 推导
  （读取口径统一在 ``utils.session_state.resolve_project``）：
  用户所属项目名已由编排流程注入会话状态，工具无需让 LLM 猜测或重复传参，也避免
  LLM 编造 / 越权指定他人项目组；缺失时作为校验错误返回，不静默兜底。
- ``create_user_email`` 同理从 ``run_context.session_state["_user_email"]`` 推导
  （即当前登录用户邮箱），作为任务创建者提交给后端；缺失时同样作为校验错误返回，
  避免把任务归属记到空用户上。
- ``source_session_id`` 从 ``run_context.session_id`` 推导（外层工作流会话 id，
  剥离 ``:loop`` 等子会话后缀），后端据此回溯任务的创建来源；缺失时同样前置拦截。
- ``result_notify_config``（结果推送设置）只在两种情况下提交：LLM 按用户明确要求
  显式传入；或本次会话由 IM 触发时自动推回 ``session_state["trigger_source"]``
  （需来源渠道支持结果推送）。其余情况省略该字段，避免给未关注
  结果的任务制造噪音推送。
  判定逻辑收敛在 ``_resolve_result_notify_config``，工具主体只负责前置校验与组装。
- 推送目标的群聊 / 单聊区分由渠道适配器按 ``target_id`` 判断，
  LLM 无需传 ``target_type``，传了也会被推断结果覆盖——通知对象是邮箱还是群号是
  客观事实，没必要让 LLM 重复判断并承担判错的风险。
- 「只有用户明确要求通知任务执行结果时才设置 ``result_notify_config``」是 LLM 侧的
  硬约束，靠工具 ``instructions`` 与参数 docstring 双重强调：IM 那条分支是**系统侧**
  行为（LLM 无需传参、也无从判断），二者不要混为一谈——LLM 未传时该字段只可能来自
  系统自动补齐，绝不会来自 LLM 的"顺手开启"。
- 请求体组装在 client 层用 ``exclude_none=True`` 省略未设置字段，本工具只负责把
  LLM 提供的结构化参数收敛为合法请求体，不做后端业务规则校验（如 interval 必填性
  由后端按 frequency_type 判定）。
- 工具调用规则由 Toolkit 自带 ``instructions`` 承载（``add_instructions=True``），
  不修改主 Agent 的 ``_INSTRUCTIONS_BASE``，保护 KV-cache 稳定前缀。
"""

from __future__ import annotations

from typing import Literal

from agno.run import RunContext
from agno.tools.toolkit import Toolkit
from agno.utils.log import log_info, log_warning

from channel import resolve_result_target_type
from webapi import get_webapi_client
from webapi.models import (
    AutomatedTaskCreateRequest,
    AutomatedTaskCreateResponse,
    AutomatedTaskDigitalWorker,
    AutomatedTaskNotifyConfig,
    AutomatedTaskResultNotifyConfig,
    AutomatedTaskResultNotifyTarget,
)
from utils.session_state import resolve_project, resolve_user_email

_TARGET_TASK_CREATOR: Literal["task_creator"] = "task_creator"


def _success_message(resp: AutomatedTaskCreateResponse) -> str:
    """将创建结果格式化为简洁的成功提示文本。

    Args:
        resp: 后端返回的已创建任务信息。

    Returns:
        面向 LLM 的结构化成功文本，含任务 ID 与频率描述。
    """
    lines = [
        f"已成功创建定时任务（id={resp.id}）。",
        f"- 任务名称：{resp.name or ''}",
    ]
    if resp.frequency_display:
        lines.append(f"- 执行频率：{resp.frequency_display}")
    if resp.next_run_at:
        lines.append(f"- 下次执行：{resp.next_run_at}")
    return "\n".join(lines)


def _strip_group_prefix(worker_name: str, group_name: str) -> str:
    """移除数字员工名称中多余的 ``{group_name}-`` 前缀。

    数字员工网页显示 ID 可能带 ``{group_name}-`` 前缀（如 group_name=top 时
    ``top-top-worker``），而定时任务接口期望的是去掉该前缀后的名称
    （``top-worker``）。仅当名称以 ``{group_name}-`` 开头时移除最左侧的
    一次前缀（``removeprefix``/startswith + 切片语义均为单次匹配），
    不会重复移除；``worker_name`` 为空时原样返回。

    前缀匹配大小写不敏感：``group_name`` 后端会转小写，但数字员工名称中
    的前缀部分大小写可能与项目名一致，统一按小写比较，避免 ``TOP-worker``
    这种形态漏剥。

    Args:
        worker_name: 待处理的数字员工名称（网页显示 ID）。
        group_name: 当前用户所属项目组名称。

    Returns:
        移除前缀后的名称；不满足前缀条件时返回原名称。
    """
    if not worker_name or not group_name:
        return worker_name
    prefix = f"{group_name}-"
    if worker_name.lower().startswith(prefix.lower()):
        return worker_name[len(prefix):]
    return worker_name


def _failure_message(exc: Exception) -> str:
    """将接口异常格式化为失败提示文本，明确告知未创建成功。

    Args:
        exc: 创建过程中抛出的异常。

    Returns:
        面向 LLM 的失败提示，禁止其将失败表述为成功。
    """
    return (
        f"[创建定时任务失败] 调用平台接口异常：{exc}。"
        "定时任务未创建，请勿向用户声称创建成功。"
    )


def _normalize_notify_target(
    target: AutomatedTaskResultNotifyTarget,
    trigger: str,
) -> tuple[AutomatedTaskResultNotifyTarget | None, str | None]:
    """归一化单个结果推送目标，回填 ``target_type``。

    群聊 / 单聊目标类型的区分完全由 ``target_id`` 形态决定，不依赖 LLM：
    即使 LLM 传了 ``target_type`` 也只作参考，与推断结果不一致时以推断结果为准并记
    warning——否则 LLM 把邮箱目标标成群聊，结果就会被推到一个不存在的群。
    ``task_creator`` 无法由 id 表达，原样保留。

    Args:
        target: 校验后的原始推送目标。
        trigger: 会话触发来源。

    Returns:
        ``(target, error)`` 二元组：归一化成功时 ``error`` 为 ``None``；非
        ``task_creator`` 目标缺少 ``target_id`` 时返回 ``(None, 错误提示文本)``——
        没有通知对象的推送目标无从投递，属于必须拦截的无效配置。
    """
    display_name = target.display_name or ""
    if target.target_type == _TARGET_TASK_CREATOR:
        return (
            AutomatedTaskResultNotifyTarget(
                target_type=_TARGET_TASK_CREATOR,
                target_id=(target.target_id or "").strip(),
                display_name=display_name,
            ),
            None,
        )

    target_id = (target.target_id or "").strip()
    if not target_id:
        return None, (
            "[创建定时任务失败] result_notify_config.targets 中缺少通知对象"
            "（target_id 需填接收人或群聊标识）。任务未创建。"
        )

    inferred = resolve_result_target_type(trigger, target_id, explicit=True)
    if inferred is None:
        return None, "[创建定时任务失败] 无法确定可用的 IM 结果推送渠道。任务未创建。"
    if target.target_type and target.target_type != inferred:
        log_warning(
            f"create_scheduled_task: target_type={target.target_type} 与 target_id="
            f"{target_id!r} 的推断结果 {inferred} 不一致，按推断结果提交"
        )
    return (
        AutomatedTaskResultNotifyTarget(
            target_type=inferred,
            target_id=target_id,
            display_name=display_name,
        ),
        None,
    )


def _strip_sub_session_suffix(session_id: str | None) -> str:
    """剥离 ``{外层会话}:{子会话后缀}`` 中的子会话后缀，回到外层工作流会话 id。

    与 ``session_tools.get_current_session_id``、``digital_worker.ids.
    extract_parent_session_id`` 同口径。此处不直接复用后者：``digital_worker`` 包在
    导入期会预加载沙箱连接配置并可能因配置缺失抛错，而本模块只需要一行字符串处理，
    不值得因此把整套沙箱依赖拉进导入链。

    Args:
        session_id: ``run_context.session_id``，形如 ``ws-1:loop``。

    Returns:
        外层会话 id；入参为空时返回空串。
    """
    if not session_id:
        return ""
    return str(session_id).split(":", maxsplit=1)[0]


def _resolve_result_notify_config(
    raw_config: dict | None,
    session_state: dict,
) -> tuple[AutomatedTaskResultNotifyConfig | None, str | None]:
    """解析本次定时任务的结果推送设置。

    优先级（高到低）：
    1. LLM 显式传入的 ``raw_config``——**前提是用户明确要求通知任务执行结果**；
    2. 会话来源渠道支持结果推送时，自动把结果推回
       ``session_state["trigger_source"]``——IM 会话中的用户看不到本轮会话的最终
       产出，不设置推送等于任务结果无人在意；
    3. 其余情况不设置（``None``，请求体省略该字段）。

    分支 1 的"用户是否真的要求过"只存在于对话上下文里，工具侧无从判定，因此该约束
    靠 ToolKit ``instructions`` 与参数 docstring 对 LLM 形成硬约束；本函数不、也无法
    再做二次校验。分支 2 是系统侧兜底，与分支 1 相互独立：LLM 未传参不等于"不推送"，
    IM 会话下仍会自动补齐。

    Args:
        raw_config: LLM 传入的 ``result_notify_config`` 原始字典；未传入为 ``None``。
        session_state: 当前会话状态，用于读取 ``trigger`` / ``trigger_source``。

    Returns:
        ``(config, error)`` 二元组：解析成功时 ``error`` 为 ``None``；解析失败时
        ``config`` 为 ``None`` 且 ``error`` 为面向 LLM 的失败提示文本。
    """
    trigger = str(session_state.get("trigger", "") or "").strip()
    if raw_config is not None:
        if not isinstance(raw_config, dict):
            return None, (
                "[创建定时任务失败] result_notify_config 必须是对象（包含 enabled / "
                "targets 等字段）。任务未创建。"
            )
        try:
            config = AutomatedTaskResultNotifyConfig.model_validate(raw_config)
        except Exception as exc:  # noqa: BLE001
            log_warning(f"create_scheduled_task: result_notify_config 解析失败: {exc}")
            return None, (
                f"[创建定时任务失败] result_notify_config 不合法：{exc}。任务未创建。"
            )
        # 回填 target_type：群聊 / 单聊目标由 target_id 形态推断，不信 LLM。
        normalized_targets: list[AutomatedTaskResultNotifyTarget] = []
        for target in config.targets:
            fixed_target, target_error = _normalize_notify_target(target, trigger)
            if target_error is not None:
                return None, target_error
            normalized_targets.append(fixed_target)
        config = AutomatedTaskResultNotifyConfig(
            enabled=config.enabled,
            targets=normalized_targets,
            at_all=config.at_all,
            at_uids=config.at_uids,
        )
        # enabled=true 却没有任何推送目标属于自相矛盾的配置，本地拦截以避免创建一个
        # "看起来开了推送却谁都不通知"的任务。
        if config.enabled and not config.targets:
            return None, (
                "[创建定时任务失败] result_notify_config.enabled=true 时 targets 至少需要 "
                "1 个推送目标。任务未创建。"
            )
        return config, None

    trigger_source = str(session_state.get("trigger_source", "") or "").strip()
    if not trigger_source:
        return None, None
    target_type = resolve_result_target_type(trigger, trigger_source)
    if target_type is None:
        return None, None
    return (
        AutomatedTaskResultNotifyConfig(
            enabled=True,
            targets=[AutomatedTaskResultNotifyTarget(target_type=target_type, target_id=trigger_source)],
        ),
        None,
    )


_SCHEDULED_TASK_INSTRUCTIONS = """\
## 定时任务创建工具规范

本工具集用于在 QA Agent 平台创建自动化定时任务（按天 / 按间隔 / 单次触发）。

**应当调用的时机：** 用户明确要求或确认由平台定期、定时或在指定时点独立执行任务时，调用 `create_scheduled_task`。
- 定时任务在新会话运行，不继承当前会话的上下文和执行进度。需要在原会话继续当前流程时，
  不得用定时任务代替续跑。

**frequency_type 与时间参数配合规则：** 每次调用都要显式传入 `frequency_type`，不要使用默认值。
- `once`：用户指定一个执行时点，如“半小时后执行”，只执行一次。用 `exec_time`（"YYYY-MM-DD HH:MM"）指定时点。
- `daily`：仅在用户明确要求每天或每周指定日期重复执行时使用。用 `exec_time`（"HH:MM"）指定时刻；
  `weekdays` 为空数组表示每天，否则传 [1..7]（1=周一 ~ 7=周日）限定星期。
- `interval`：仅在用户明确要求按间隔重复执行时使用，如“每隔半小时执行”。必填
  `interval_value` 与 `interval_unit`（"minutes"/"hours"）。
- `start_date` / `end_date` 为可选生效区间（"YYYY-MM-DD"）。

**参数来源与默认值：**
- `group_name` 由系统自动填入当前用户所属项目组，无需传参。
- `create_user_email`（任务创建者）由系统自动填入当前登录用户邮箱，无需传参。
- `source_session_id`（创建任务的会话）由系统自动填入当前会话，无需传参。
- `scope` 缺省 `private`（个人可见），要求组内可见时传 `project`。
- `digital_worker_names` 传数字员工网页上显示的 ID（如 `project-hackernews-chat`）列表；
  未指定时任务默认不绑定数字员工。
- `notify_config` 缺省关闭通知；需要通知时传结构化配置（`notify_mode`=`custom` 时至少 1 个
  `targets`，且可设置 `timeout_minutes`）。

**结果推送（result_notify_config）：唯一触发条件是「用户明确要求通知任务执行结果」。**
- **硬约束：只有用户明确提出"任务执行完成后通知 / 推送结果"（如"做完发我""完成后通知我"
  "结果推给 xx 群"）时，才传 `result_notify_config`。
  用户不要求通知结果时，不传该字段，任务即不推送结果，这是正常且期望的行为。
- 仅在有可用 IM 渠道时支持指定接收人 / 群。只填 `target_id`（渠道中的接收人或群聊标识），
  `display_name` 可选；**不要传 `target_type`**，由渠道自动判断。
- **只有"通知我"这类推送给任务创建者的目标**无法用 id 表达，此时才传
  `targets=[{"target_type": "task_creator"}]`（无需 `target_id`）。
- 结构：`{"enabled": true, "targets": [{"target_id": "someone@example.com"}, ...],
  "at_all": false, "at_uids": [...]}`；`at_all` / `at_uids` 仅对群聊目标生效，
  且只在用户要求 @所有人 / @某人时设置。
- `enabled=true` 时 `targets` 至少 1 个，否则任务创建会被拒绝。

**禁止：** 编造不存在的 `group_name` 或 `digital_worker_names`；用户已明确要创建定时任务，
但频率或时间仍不清楚时，先通过交互工具确认，不要自行猜测；**用户未要求通知任务执行结果时，禁止传
`result_notify_config`**（不要替用户"顺手"打开结果推送，也不要臆造推送对象）。
"""


class ScheduledTaskTools(Toolkit):
    """创建平台定时任务的工具集，供主 Agent（LoopOrchestrationAgent）挂载。"""

    def __init__(self) -> None:
        """初始化工具集并注册工具。"""
        super().__init__(
            name="scheduled_task_tools",
            instructions=_SCHEDULED_TASK_INSTRUCTIONS,
            add_instructions=True,
            requires_confirmation_tools=["create_scheduled_task"],
            tools=[self.create_scheduled_task],
        )

    async def create_scheduled_task(
        self,
        run_context: RunContext,
        name: str,
        prompt: str,
        frequency_type: Literal["daily", "interval", "once"],
        exec_time: str | None = None,
        weekdays: list[int] | None = None,
        interval_value: int | None = None,
        interval_unit: Literal["minutes", "hours"] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        model: str = "auto",
        scope: Literal["private", "project"] = "private",
        skills: list[str] | None = None,
        docsets: list[dict] | None = None,
        digital_worker_names: list[str] | None = None,
        notify_config: dict | None = None,
        result_notify_config: dict | None = None,
    ) -> str:
        """在 QA Agent 平台创建一个自动化定时任务。

        仅在用户明确要求或确认创建独立定时任务时调用。任务在新会话运行，
        不能代替排队或续跑当前会话。
        任务所属项目组、创建者邮箱与来源会话由系统按当前会话自动填入；结果推送设置
        在用户要求时生效；任务创建成功后返回任务 ID 与执行频率描述。

        Args:
            name: 任务名称（最大 128 字符）。
            prompt: 任务执行提示词，描述每次触发时要完成的工作。
            frequency_type: 必须显式传入。指定一个执行时点用 once；仅用户明确要求
                重复执行时，才用 daily 或 interval。
            exec_time: 执行时间。daily 用 "HH:MM"，once 用 "YYYY-MM-DD HH:MM"。
            weekdays: 星期列表 [1..7]，1=周一 ~ 7=周日；空数组或缺省表示每天（仅 daily 有效）。
            interval_value: 间隔值（frequency_type=interval 时必填）。
            interval_unit: 间隔单位，minutes / hours。
            start_date: 生效开始日期 "YYYY-MM-DD"。
            end_date: 生效结束日期 "YYYY-MM-DD"。
            model: 大模型名称，默认 "auto"。
            scope: 可见范围，private（个人可见）/ project（组可见）。
            skills: 技能 ID 列表。
            docsets: 知识库列表（如 [{"docset_id": "...", "name": "...", "env": "..."}]）。
            digital_worker_names: 绑定的数字员工网页显示 ID 列表（如 ["project-xxx-chat"]）。
            notify_config: 通知设置字典，结构见平台接口文档（notify_mode/enabled/on_* 开关/
                targets/timeout_minutes）。
            result_notify_config: 结果推送设置字典（enabled/targets/at_all/at_uids）。
                **仅当用户明确要求"任务执行完成后通知 / 推送结果"时才传**；用户未提出该
                要求时一律不传（此时请求体省略该字段、任务不推送结果，属正常行为），
                不要替用户自动开启结果推送。
                指定接收人或群聊需有可用 IM 渠道，填渠道中的 target_id，
                目标类型由系统按 target_id 形态判断，**无需也不要传 target_type**；
                仅"通知我"（推送给任务创建者）需传 {"target_type": "task_creator"}。

        Returns:
            str: 创建结果提示（成功含 id 与频率描述；失败明确标志未创建）。
        """
        # 项目组名：由编排流程注入的会话状态推导（读取口径统一在 utils.session_state），
        # 为空视为校验失败。
        session_state = getattr(run_context, "session_state", None) or {}
        group_name = resolve_project(session_state)
        if not group_name:
            log_warning(
                "create_scheduled_task: session_state 缺少 _project，无法推导项目组"
            )
            return (
                "[创建定时任务失败] 无法从当前会话获取所属项目组（group_name），"
                "任务未创建。"
            )

        # 创建者邮箱：同样来自会话状态（当前登录用户），缺失时与 group_name 一致
        # 地前置拦截——后端以该字段记录任务归属，提交空值只会得到语义不明的接口错误。
        create_user_email = resolve_user_email(session_state)
        if not create_user_email:
            log_warning(
                "create_scheduled_task: session_state 缺少 _user_email，无法推导创建者邮箱"
            )
            return (
                "[创建定时任务失败] 无法从当前会话获取当前用户邮箱"
                "（create_user_email），任务未创建。"
            )

        # 来源会话：后端据此回溯任务是在哪次会话中被创建的。主 Agent 运行在
        # ``{外层工作流会话}:loop`` 子会话上，而平台侧识别的是外层会话，故剥离
        # 子会话后缀；缺失时与 group_name 同样前置拦截。
        source_session_id = _strip_sub_session_suffix(
            getattr(run_context, "session_id", None)
        )
        if not source_session_id:
            log_warning(
                "create_scheduled_task: run_context 缺少 session_id，无法推导来源会话"
            )
            return (
                "[创建定时任务失败] 无法从当前运行上下文获取会话 ID"
                "（source_session_id），任务未创建。"
            )

        notify = None
        if notify_config is not None and isinstance(notify_config, dict):
            try:
                notify = AutomatedTaskNotifyConfig.model_validate(notify_config)
            except Exception as exc:  # noqa: BLE001
                log_warning(f"create_scheduled_task: notify_config 解析失败: {exc}")
                return (
                    f"[创建定时任务失败] notify_config 不合法：{exc}。任务未创建。"
                )

        result_notify, result_notify_error = _resolve_result_notify_config(
            result_notify_config, session_state
        )
        if result_notify_error is not None:
            return result_notify_error

        request = AutomatedTaskCreateRequest(
            name=name,
            prompt=prompt,
            group_name=group_name,
            create_user_email=create_user_email,
            frequency_type=frequency_type,
            exec_time=exec_time,
            weekdays=weekdays or [],
            interval_value=interval_value,
            interval_unit=interval_unit,
            start_date=start_date,
            end_date=end_date,
            model=model,
            scope=scope,
            skills=skills or [],
            docsets=docsets or [],
            digital_workers=[
                AutomatedTaskDigitalWorker(
                    name=_strip_group_prefix(worker_name, group_name)
                )
                for worker_name in (digital_worker_names or [])
                if worker_name
            ],
            notify_config=notify,
            result_notify_config=result_notify,
            source_session_id=source_session_id,
        )

        try:
            client = get_webapi_client()
            response = await client.automated_tasks.create_automated_task(request)
            # 单参数 f-string 而非 "%s" 占位：agno 的 log_info 签名为
            # (msg, center=False, symbol="*", *args)，位置参数会被当成 center/symbol，
            # 传入非单字符名称时抛 TypeError，导致创建成功后误报失败。
            log_info(
                f"create_scheduled_task 成功: id={response.id} name={response.name}"
            )
            return _success_message(response)
        except Exception as exc:  # noqa: BLE001
            log_warning(
                "create_scheduled_task 调用接口失败: %s, 请求体: %s",
                exc,
                request.model_dump(mode="json", exclude_none=True),
            )
            return _failure_message(exc)
