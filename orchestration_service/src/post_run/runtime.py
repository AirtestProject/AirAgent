# coding=utf-8
"""会话 post-run run 的运行期上下文。

post-run 的执行方式是"在当前 run 结束处，用同一会话、同一 ``OrchestrationWorkflow``
实例内联驱动一轮新的 run"（design D1）。新一轮 run 会照常走完整管道
（``_prepare_session_data`` → ``_resolve_digital_workers`` → ``_prepare_loop_agent_input``
→ …），因此这些步骤必须能识别"我现在是 post-run run"，才能做三件事：路由覆盖到
后置员工（D2）、用物化好的输入作为直连 instruction（D5）、以及防递归（D7）。

**为什么用 ContextVar 而不是 session_state**：session_state 会被 agno 的
``_load_session_state`` 跨 run 合并回来，把"本轮是 post-run"写进去等于跨轮泄漏
（下一轮用户消息可能误触发）。运行期上下文只描述"当前正在跑的这轮 run"，随驱动的
调用栈存在与消亡，天然不外泄。

本模块同时提供 post-run 需要的一次"per-run 暂存复位"（token 请求暂存），避免外层
run 已算费的 per-request 数据被 post-run run 重复计费（见 design D11/D13）。
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Iterator

from agno.utils.log import log_warning

from billing.service import clear_usage

# 会话 post-run 计划展示的固定回退文案（上游未下发提示词时用）。
# 计划视图需要一个非空文本，不能呈现空白的计划内容。
POST_RUN_PLAN_DISPLAY_FALLBACK = "会话后置处理"



@dataclass(frozen=True)
class PostRunRuntime:
    """一轮 post-run run 的运行期上下文（仅存活于当前请求的调用栈）。

    Attributes:
        agent_id: 后置数字员工的 agent_id（注册表可解析形态）。
        instruction: 已物化的执行输入（``[历史上下文]`` + 可选 ``[当前任务]``）。
        plan_display: 计划展示文本（只用上游提示词 ``post_hook.prompt``；为空时为固定回退文案）。
        parent_run_id: 触发 post-run 的外层 run_id（取消级联与事件归属用）。
        session_id: 当前会话 id（post-run run 与父 run 同会话）。
        source: 触发挂载点标识（``runs`` / ``continue``），仅用于日志与排障。
        metadata: 其他排障用字段（不参与判定）。
    """

    agent_id: str
    instruction: str = ""
    plan_display: str = POST_RUN_PLAN_DISPLAY_FALLBACK
    parent_run_id: str = ""
    session_id: str = ""
    source: str = "runs"
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def has_instruction(self) -> bool:
        """上游是否下发了非空指令（供计划展示与日志区分）。"""
        return bool(self.plan_display and self.plan_display != POST_RUN_PLAN_DISPLAY_FALLBACK)


@dataclass
class _RuntimeHolder:
    """运行期上下文的可失效载体（跨上下文共享同一对象）。

    为什么不让 ContextVar 直接持有 ``PostRunRuntime``：``ContextVar.reset`` 只能在
    **设置它的那个上下文**里成功。消费方停止消费时，退出阶段可能运行在事件循环
    asyncgen 最终化钩子**复制的上下文**里，此时 reset 必然失败，而值会永远留在原
    上下文里——后续所有 ``is_post_run_run()`` 判定都会错误为真（任务状态上报、标题
    门禁、防递归判据被静默跳过）。改成共享载体后，退出时无论 reset 成败都先把
    ``active`` 置假，原上下文里的残留载体随即失效。
    """

    runtime: PostRunRuntime
    active: bool = True


_POST_RUN_RUNTIME: ContextVar[_RuntimeHolder | None] = ContextVar(
    "post_run_runtime", default=None
)


def current_post_run_runtime() -> PostRunRuntime | None:
    """返回当前调用栈中的 post-run 运行期上下文；非 post-run run 返回 ``None``。"""
    holder = _POST_RUN_RUNTIME.get()
    if holder is None or not holder.active:
        return None
    return holder.runtime


def is_post_run_run() -> bool:
    """当前是否正驱动一轮 post-run run（防递归的第一重判据）。"""
    return current_post_run_runtime() is not None


@contextmanager
def post_run_runtime(runtime: PostRunRuntime) -> Iterator[PostRunRuntime]:
    """在上下文中驱动一轮 post-run run，退出时无条件失效并复位。

    post-run run 是内联驱动的（非 background task），上下文随调用栈生效；无论其
    成功、失败还是异常中断，本上下文 MUST NOT 残留，否则外层生成器后续的判定会
    误以为"自己也是 post-run run"而静默跳过。

    退出时先置 ``holder.active = False``（共享对象，跨上下文立即生效），再尝试
    ``reset``；reset 失败必须吞掉（只记 warning）：消费方停止消费时，本生成器可能由
    事件循环的 asyncgen 最终化钩子关闭，退出阶段运行在**复制的上下文**里，``reset``
    会抛 "Token was created in a different Context"。若让它抛出，它会**替换掉正在
    传播的 ``GeneratorExit``**——调用方就进不了 ``except GeneratorExit`` 分支、
    生成器的 ``finally`` 也不执行（收口写库与取消级联注销统统失效），并留下
    "async generator ignored GeneratorExit" 的噪声异常。

    Args:
        runtime: 本轮 post-run run 的运行期上下文。

    Yields:
        PostRunRuntime: 传入的运行期上下文。
    """
    holder = _RuntimeHolder(runtime=runtime)
    token = _POST_RUN_RUNTIME.set(holder)
    try:
        yield runtime
    finally:
        # 失效先行：即使下面的 reset 因跨上下文失败被吞掉，原上下文里的残留载体
        # 也已经不 active，`is_post_run_run()` 不会再错误为真。
        holder.active = False
        try:
            _POST_RUN_RUNTIME.reset(token)
        except (ValueError, RuntimeError) as exc:
            log_warning(
                f"post-run 运行期上下文复位失败（载体已失效，不阻断关闭语义）error={exc}"
            )


def reset_token_staging(session_state: dict[str, Any] | None) -> None:
    """复位本轮 run 的 token 用量暂存（billing 自己的键）。

    为什么 post-run 驱动前必须复位：外层 run 的算费步骤消费后只清理**活字典**里的
    run 分组，而异常失败分支会从 DB 另读一份会话副本落库（design D13 第 2 步），该副本的
    ``session_state`` 里可能仍留着外层 run 的 per-request 记录；post-run run 从 DB 加载
    session_state 后，若沿用旧记录会被当成自己的用量再落一次账。

    billing 的账本已按 run 分组、结算只读本 run 分组，所以即便漏了本复位也不会
    重复落账；本函数是**副本级**兜底清理，会连同其它 run 尚未结算的暂存一起清掉，
    因此只在"外层 run 已结算 + 明确要丢弃其残留副本"的场景调用（当前唯一调用点见
    ``orchestration_workflow._aself_persist_current_run``）。

    Args:
        session_state: 待复位的 session_state；``None`` 时无操作。
    """
    clear_usage(session_state)
