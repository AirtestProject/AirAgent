# coding=utf-8
"""异步任务结果查询工具集（``get_async_job_result``）：供主 Agent 主动读取异步任务状态。

## 为什么需要本工具

异步任务的结果有两条通道，本工具补的是**第二条**：

1. **推送**：任务终态由 QA 平台以 ``source=async_task_callback`` 的邮件投递到会话
   mailbox，模型层 drain 在安全点注入上下文（``agent_mailbox.inject``）。它是"结果自己
   找上门"，内容由投递方裁剪，且可能丢失、迟到或因额度被拒。
2. **主动查询（本工具）**：校验会话注册通知中的 ``job_id`` 后向平台读事实源，拿到的状态与
   完整结果不依赖完成通知是否到达。协议文档已把这条路径写进设计（"按需查询由主 Agent 自行完成"，
   ``docs/async-digital-worker-protocol.md``），但此前本仓没有任何调用方。

与 ``tools/wait_tools.py`` 的区别：``wait`` 是"留一个有界窗口等邮件进来"，本工具是
"立刻去读一次"。二者互补，不可互替，故本工具单次调用只查询一次、**不轮询**。

## 关键设计取舍

- **``group_name`` 不从工具入参取**，而由 ``run_context.session_state["_project"]`` 推导
  （读取口径统一在 ``utils.session_state.resolve_project``，与 ``tools/scheduled_task_tools.py``、
  异步任务通知的处理回报同一实现）：项目组是会话的客观属性，交给 LLM 填只会引入编造与
  越权查询两个风险。
- **状态判定只固化两个白名单**（非终态 / 成功终态），其余取值一律走保守分支。平台只承诺
  ``registered`` / ``running`` 非终态、``succeeded`` 成功终态；替平台猜"失败/取消/超时"
  叫什么，猜错就会出现"平台说失败、工具说未知"甚至"平台说未知、工具当成功"。保守分支
  原样回显状态并明确"不能认为任务成功完成"，代价是模型可能多查一次——远比谎报成功便宜。
- **超长结果落沙箱临时文件**：结果动辄几十 KB，直接进上下文会挤占窗口、并随会话写进
  ``agno_sessions`` 造成持久化膨胀（``docs/reports/2026-09-11-async-digital-worker-protocol-review.md``
  的 P1-6 记录了同类事故）。落盘后只回截断片段 + 路径，模型需要全文时用沙箱读文件工具取。
- **落盘只走 ``mkdir -p`` + ``files.write_file``**：目录不用 ``files.create_directories``
  （它对每个路径做 chmod，而 geesefs 挂载根不支持 chmod——同 ``SandboxSession.ensure_dir``
  的既有结论）；文件写入用 SDK 原生方法而非 shell heredoc，内容不经 shell、无转义与命令
  长度问题，超阈值时 SDK 自动分块上传。
- **工具恒不抛异常**：agno 的工具异常会中断 run，而"查询失败/落盘失败"都是业务常态。
  两类失败分别降级为明确文本：查询失败说"状态未获取到"，落盘失败仍返回结果但说明无法
  读取全文且**不给出文件路径**。
- **规则走 Toolkit ``instructions``**（``add_instructions=True``），不改主 Agent 的稳定
  提示词前缀，保护 KV-cache（沿用 ``tools/scheduled_task_tools.py`` 的既定做法）。
- **模型可见文本有两处，都要守**：工具集 ``instructions``，以及 agno 从本方法 docstring
  抽取的 ``description``（``get_entrypoint_docstring`` 只取 short + long description，
  ``Args:`` 段不参与）。二者都 MUST NOT 描述系统注入的参数（``group_name`` /
  ``run_context``）——它们不在暴露给模型的参数 schema 里，写进提示词只白占上下文预算；
  而返回语义（非终态＝尚无结果、超长结果被截断并给出沙箱路径）由**返回文本**在该出现的
  时候自描述，不在提示词里重复一份。
"""

from __future__ import annotations

import re
from typing import Optional

import httpx
from agno.run import RunContext
from agno.tools.toolkit import Toolkit
from agno.utils.log import log_warning
from sqlalchemy.exc import SQLAlchemyError

from agent_mailbox import store as mailbox_store
from agent_mailbox.schema import mailbox_session_id
from webapi import get_webapi_client
from webapi.models.async_jobs import AsyncJobResultResponse
from utils.session_state import resolve_project

# 结果落盘阈值（按字符数）。超过它才落沙箱文件并只回截断片段；恰好等于阈值不落盘。
# 收敛为模块级常量而非配置项：当前没有按环境差异化阈值的需求，多一个配置面只多一份
# 出错的地方。
_RESULT_TRUNCATE_THRESHOLD = 5000

# 沙箱内落盘位置。目录取工作区下的临时目录，避免污染工作区根目录（模型后续列目录时
# 不会被无关结果文件干扰）。
_SANDBOX_RESULT_DIR = "/workspace/.tmp"
_SANDBOX_RESULT_FILENAME = "job-result-{job_id}.txt"

# job_id 进文件名前的字符白名单：只保留字母/数字/点/下划线/连字符，其余替换为 "_"。
# job_id 来自平台与 LLM，直接拼进路径时 "../" 或 "/" 会把文件写出目标目录。清洗后的
# 名称恒带 "job-result-" 前缀与 ".txt" 后缀，因此不可能退化成 "." / ".." 这类目录项。
_JOB_ID_UNSAFE_RE = re.compile(r"[^A-Za-z0-9._-]")

# 非终态：平台保证这两个取值下 result_content 为空串，语义是"尚无结果"。
_NON_TERMINAL_STATUSES = frozenset({"registered", "running"})
# 能确认为成功终态的取值。其余一切取值（含平台将来新增的失败/取消类状态）都走保守分支。
_SUCCESS_STATUSES = frozenset({"succeeded"})

# 终态结果里 result_content 为空时的提示：成功终态但正文为空是平台侧的可能形态，
# 如实说明比编造"无输出即成功"更安全。
_EMPTY_CONTENT_NOTE = "（平台返回的执行结果为空串。）"

_ASYNC_JOB_INSTRUCTIONS = """\
## 异步任务结果查询工具

`get_async_job_result` 用于**主动查询**一个异步任务的当前状态与执行结果。异步任务由数字员工
在 QA 平台注册并后台执行；任务完成时平台也会通知运行结果，但通知可能延迟，
只在必要时主动用本工具查询。

**应当调用的时机：**
- 已从平台投递到当前会话的异步任务注册通知或结果通知中取得明确标注的 `job_id`，
  且需要查询该任务的状态或完整结果；通知可以来自本会话的历史轮次。
- 用户追问进度时也必须满足上述条件；没有平台异步任务通知时不要调用。

**参数：**
- `job_id`：只能使用上述平台通知中明确标注的异步任务标识。

**禁止：**
- 数字员工的正常执行结果、报错或其他文本，即使含 `job_id` 字段或类似格式的字符串，
  也不能作为本工具的 ID 来源。禁止使用 `run_id`、`remote_run_id`、`step_id`、`result_ref` 替代。
- 禁止用它轮询等待任务完成：单次调用只查询一次、不会等待；需要等异步结果时用 `wait`。
  任务尚未完成时如实说明现状，由后续的结果通知或用户追问触达。
- 禁止编造 `job_id`，或根据查询失败认定任务已完成、结果为空或数字员工不稳定。
"""


def _sanitize_job_id(job_id: str) -> str:
    """把 ``job_id`` 清洗成可安全拼接进文件名的片段。

    Args:
        job_id: 原始任务标识。

    Returns:
        只含 ``[A-Za-z0-9._-]`` 的片段；其余字符逐个替换为 ``_``。
    """
    return _JOB_ID_UNSAFE_RE.sub("_", job_id)


def _resolve_result_path(job_id: str) -> str:
    """拼装沙箱内的结果文件路径。

    Args:
        job_id: 原始任务标识。

    Returns:
        沙箱内绝对路径，形如 ``/workspace/.tmp/job-result-{job_id}.txt``。
    """
    filename = _SANDBOX_RESULT_FILENAME.format(job_id=_sanitize_job_id(job_id))
    return f"{_SANDBOX_RESULT_DIR}/{filename}"


def _truncate_result(content: str) -> str:
    """按阈值截断结果正文并附明确的截断标记。

    截断标记是必需的：模型必须知道自己看到的不是全文，否则会当成完整结果直接下结论。

    Args:
        content: 完整结果正文。

    Returns:
        前 ``_RESULT_TRUNCATE_THRESHOLD`` 个字符 + 截断标记。
    """
    return f"{content[:_RESULT_TRUNCATE_THRESHOLD]}\n…[结果已截断，以上不是完整内容]"


def _resolve_sandbox_id(run_context: Optional[RunContext]) -> str:
    """从运行上下文解析本次会话的沙箱标识。

    与 ``AsyncSandboxSession.for_run_context`` 同一口径（读取
    ``session_state["_session_extra_data"]["sandbox_id"]``）。这里先探一次是为了给出
    "当前会话没有沙箱"这一**准确**的降级说明：``for_run_context`` 在缺 sandbox_id 时
    也会直接抛错（不会去连接），但异常文本对模型无意义。

    Args:
        run_context: agno 注入的运行上下文。

    Returns:
        沙箱标识；会话无沙箱时返回空串。
    """
    if run_context is None:
        return ""
    session_state = getattr(run_context, "session_state", None) or {}
    extra = session_state.get("_session_extra_data")
    if not isinstance(extra, dict):
        return ""
    return str(extra.get("sandbox_id") or "").strip()


class AsyncJobTools(Toolkit):
    """异步任务结果查询工具集，供主 Agent（``LoopOrchestrationAgent``）挂载。

    工具所需的项目组、沙箱标识等 per-run 数据全部从 ``run_context`` 解析，不使用任何
    Agent 实例字段——AgentOS 下 ``/runs`` 每请求都会 ``deep_copy`` 重建 Agent 副本，
    实例字段会跨请求串扰（AGENTS.md 硬约束）。
    """

    def __init__(self) -> None:
        """初始化工具集并注册工具。"""
        super().__init__(
            name="async_job_tools",
            instructions=_ASYNC_JOB_INSTRUCTIONS,
            add_instructions=True,
            async_tools=[(self.get_async_job_result, "get_async_job_result")],
        )

    async def get_async_job_result(
        self, job_id: str, run_context: Optional[RunContext] = None
    ) -> str:
        """查询当前会话已注册异步任务的状态与执行结果，支持本会话所有历史轮次。

        job_id 只能取自平台投递到当前会话的异步任务注册通知或结果通知。
        数字员工正常执行结果或报错中的标识即使名为 job_id 也不可使用；
        run_id、remote_run_id、step_id、result_ref 均不可替代。没有平台通知时不要调用。

        Args:
            job_id: 平台异步任务通知中明确标注、属于当前会话的任务标识。
            run_context: agno 注入的运行上下文（提供会话状态）。

        Returns:
            str: 任务状态与执行结果的可读文本；查询或落盘失败时返回明确的失败/降级说明，
                恒不抛异常。
        """
        job_id = str(job_id or "").strip()
        if not job_id:
            return "[查询异步任务失败] 未提供有效的 job_id，任务状态未查询。"

        session_id = mailbox_session_id(getattr(run_context, "session_id", None))
        if not session_id:
            return "[查询异步任务失败] 无法获取当前会话标识，任务状态未查询。"
        try:
            registered_ids = await mailbox_store.registered_job_ids(session_id)
        except (mailbox_store.MailboxUnavailableError, SQLAlchemyError) as exc:
            log_warning(
                "get_async_job_result 读取注册记录失败: session_id=%s error=%s",
                session_id, exc,
            )
            return (
                "[查询异步任务失败] 无法读取当前会话的异步任务注册记录，"
                "暂时无法核实任务归属，未向平台发起查询。"
            )
        if not registered_ids:
            return (
                "[无需查询] 当前会话没有关联的异步任务（尚未收到平台注册通知），"
                "不应调用 get_async_job_result，未向平台发起查询。"
            )
        if job_id not in registered_ids:
            return (
                "[参数错误] 该 job_id 不属于当前会话已登记的异步任务，未向平台发起查询。"
                "请仅使用平台异步任务通知中的 job_id，"
                "不要使用数字员工正常执行结果或报错中的标识。"
            )

        # 项目组名：由编排流程注入的会话状态推导（读取口径统一在 utils.session_state），
        # 为空视为校验失败。必须在调用平台接口**之前**拦截——否则会带着空 group_name
        # 发出一次必然失败的请求。
        group_name = resolve_project(getattr(run_context, "session_state", None))
        if not group_name:
            log_warning(
                "get_async_job_result: session_state 缺少 _project，无法推导项目组"
            )
            return (
                "[查询异步任务失败] 无法从当前会话获取所属项目组（group_name），"
                "任务状态未查询。"
            )

        # 单次调用只查询一次：不做重试轮询、不等待状态变化（等待语义不属于本工具）。
        try:
            client = get_webapi_client()
            result = await client.async_jobs.get_async_job_result(job_id, group_name)
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code
            if status_code == 404:
                reason = "平台未找到该异步任务（HTTP 404）"
            else:
                log_warning(
                    "get_async_job_result 平台请求未成功: job_id=%s status=%s",
                    job_id, status_code,
                )
                reason = (
                    f"平台未允许访问该异步任务（HTTP {status_code}）"
                    if status_code in {401, 403}
                    else f"平台查询请求未成功（HTTP {status_code}）"
                )
        except httpx.RequestError as exc:
            log_warning(
                "get_async_job_result 平台连接失败: job_id=%s error=%s", job_id, exc
            )
            reason = "无法连接平台或查询请求超时"
        except Exception as exc:  # noqa: BLE001
            log_warning(
                "get_async_job_result 调用平台接口失败: job_id=%s error=%s", job_id, exc
            )
            reason = "平台查询未能完成"
        else:
            return await self._render_result(result, run_context)

        return (
            f"[查询异步任务失败] {reason}。"
            "任务状态未获取到，请勿据此判断任务已完成、结果为空或数字员工不稳定。"
        )

    async def _render_result(
        self, result: AsyncJobResultResponse, run_context: Optional[RunContext]
    ) -> str:
        """把查询结果渲染成面向 LLM 的文本（状态判定与超长落盘在此发生）。

        Args:
            result: 平台返回的任务状态与结果。
            run_context: 运行上下文（落盘时需要解析沙箱）。

        Returns:
            str: 面向 LLM 的结果文本。
        """
        status = str(result.status or "").strip()
        # 返回文本只含两部分：任务当前状态与执行结果。平台响应里的其它字段（所属会话
        # session_id、结果版本 result_version、产物引用 result_artifacts）一律不渲染——
        # 模型已按 job_id 定位到任务，这些字段不改变它的下一步判断，只占上下文预算。
        lines = [f"异步任务 {result.job_id} 当前状态：{status}"]

        if status in _NON_TERMINAL_STATUSES:
            # 非终态：result_content 必为空串，语义是"尚无结果"。这里必须把话说满，
            # 否则模型容易把空串读成"结果为空"或"任务失败"。
            lines.extend(
                [
                    "",
                    "任务仍在执行，当前没有结果可读（平台在任务未到终态时不提供结果，"
                    "空内容表示“尚无结果”，不是“结果为空”或“任务失败”）。",
                    "请勿据此判断任务已完成或失败；需要时稍后再查，或由结果通知触达。",
                ]
            )
            return "\n".join(lines)

        if status in _SUCCESS_STATUSES:
            content = result.result_content or ""
            lines.append("")
            lines.extend(await self._render_content(result.job_id, content, run_context))
            return "\n".join(lines)

        # 保守分支：未能识别为成功终态的取值（含平台将来新增的失败/取消类状态）。
        # 原样回显状态是刻意的——替平台猜词表会在猜错时把未知当成已知。
        lines.extend(
            [
                "",
                "该状态未被识别为成功终态，不能认为任务已成功完成，也不能据此判断"
                f"任务是否失败（平台状态取值 {status} 未在本工具的已知集合内）。",
            ]
        )
        content = result.result_content or ""
        if content:
            # 非成功终态仍带回正文时也一并呈现，但必须标注它不构成"任务成功"的证据。
            lines.extend(["", "平台同时返回了以下内容（仅供参考，不代表任务成功）：", content])
        return "\n".join(lines)

    async def _render_content(
        self, job_id: str, content: str, run_context: Optional[RunContext]
    ) -> list[str]:
        """渲染成功终态的结果正文；超长时落盘并只回截断片段与文件路径。

        Args:
            job_id: 任务标识（用于命名结果文件）。
            content: 完整结果正文。
            run_context: 运行上下文（落盘时需要解析沙箱）。

        Returns:
            list[str]: 待追加到返回文本的行。
        """
        if len(content) <= _RESULT_TRUNCATE_THRESHOLD:
            return ["执行结果：", content or _EMPTY_CONTENT_NOTE]

        save_note = await self._save_result_to_sandbox(job_id, content, run_context)
        lines = [
            f"执行结果（共 {len(content)} 字，以下为前 {_RESULT_TRUNCATE_THRESHOLD} 字的"
            "截断内容）：",
            _truncate_result(content),
            "",
            save_note,
        ]
        return lines

    async def _save_result_to_sandbox(
        self, job_id: str, content: str, run_context: Optional[RunContext]
    ) -> str:
        """把完整结果写入用户沙箱的临时文件，返回面向 LLM 的说明文本。

        降级语义（两条硬约束）：① 任何失败都只体现在返回文本里，**绝不抛出**——查询本身
        已经成功，落盘失败不该连带丢掉已取得的结果；② 失败时**不给出任何文件路径**、不
        声称已落盘，否则模型会去读一个不存在的文件。

        Args:
            job_id: 任务标识（用于命名结果文件）。
            content: 完整结果正文。
            run_context: 运行上下文（解析沙箱标识与连接）。

        Returns:
            str: 成功时是"已写入 + 路径 + 读文件提示"；失败时是"未能落盘 + 仅截断内容"。
        """
        from sandbox.availability import get_run_sandbox_availability

        availability = get_run_sandbox_availability(run_context)
        if not availability.enabled:
            return f"（完整结果未能写入沙箱：{availability.reason}仅保留截断内容。）"
        if not _resolve_sandbox_id(run_context):
            log_warning(
                "get_async_job_result: 会话无沙箱，超长结果未能落盘 job_id=%s", job_id
            )
            return (
                "（完整结果未能写入沙箱：当前会话没有可用沙箱，无法读取完整内容，"
                "以上截断内容即为本次可获得的结果。）"
            )

        path = _resolve_result_path(job_id)
        try:
            # 沙箱依赖延迟到真正需要落盘时再导入：``sandbox`` 包在**导入期**就会预加载
            # 沙箱连接配置并在配置缺失时抛错，而本模块只有"结果超过阈值"这一条路径需要
            # 沙箱。放在模块顶部会让整个工具模块（乃至主 Agent）在无沙箱配置时无法导入
            # ——同 ``tools/scheduled_task_tools.py`` 里"不把沙箱依赖拉进导入链"的结论。
            from sandbox.sandbox_session import AsyncSandboxSession

            async with await AsyncSandboxSession.for_run_context(run_context) as session:
                # 目录用 mkdir -p 而非 files.create_directories：后者对每个路径 chmod，
                # 而 geesefs 挂载根不支持 chmod（同 SandboxSession.ensure_dir 的既有结论）。
                execution = await session.commands.run(f'mkdir -p -- "{_SANDBOX_RESULT_DIR}"')
                if getattr(execution, "exit_code", None) not in (0, None):
                    raise RuntimeError(
                        f"创建沙箱目录失败 exit_code={getattr(execution, 'exit_code', None)}"
                    )
                await session.files.write_file(path, content)
        except Exception as exc:  # noqa: BLE001
            log_warning(
                "get_async_job_result: 结果落盘失败 job_id=%s error=%s", job_id, exc
            )
            return (
                f"（完整结果未能写入沙箱：{exc}。无法读取完整内容，"
                "以上截断内容即为本次可获得的结果。）"
            )

        return (
            f"完整结果已写入沙箱文件：{path}\n"
            "可使用沙箱读文件工具（sandbox_read）读取完整内容。"
        )
