# coding=utf-8
"""``prepare_session_data`` 步骤结果的形状契约与统一读取门面。

工作流首步有两种结果形态，且**成功形态必须保持与引入失败形态之前逐字一致**（它随
``step_results`` 落库、经 SSE 推给前端"运行数据"、并被 post-run 配置读取消费）：

- **成功**：平台下发的会话额外数据 dict（含 ``user_input``；并入请求方下发的 L3 字段；
  检查点恢复路径额外带 ``checkpoint_restore``）；
- **失败**：``{"prepare_session_data_failed": true, "error": {"type": ..., "detail": ...}}``
  （判别键 + :func:`webapi.response_parsing.describe_api_failure` 产出的结构化摘要）。
  失败时**不并入 L3 字段**——与"失败返回空串"时代的既有行为一致（那时 ``ret`` 不是 dict，
  并入分支本就跳过）。

判别键用固定常量而不是"有没有某个平台字段"：平台字段由上游控制，靠字段有无判断会把
"平台本轮没下发附件"误判成失败。判别时要求取值**严格为 True**，把与平台字段撞名的概率
再降一档（上游真要下发同名真值字段才会撞上，且语义恰好也是"失败"）。

本模块同时提供下游统一入口 :func:`resolve_run_session_extra_data`：本轮拉取失败时**绝不**
把上一轮残留在 ``session_data["extra_data"]`` 里的平台字段当成本轮数据用（历史行为是沿用
残留，且没有任何信号能区分），但保留本 run 自己写入的键（``sandbox_id`` /
``group_sandbox_id`` 由 ``_prepare_sandbox`` 在本轮写入，不是残留）——否则 loop Agent 的
沙箱工具会因为"本轮平台接口失败"而失去可用的沙箱标识。这两个键的**权威位置是会话态顶层**
（``session_data["sandbox_id"]`` 恒被写入），``extra_data`` 里的同名键只在"本轮或历史某轮
成功拉取过"时才存在，故失败分支两处都读，使"全新会话首轮就失败"同样拿得到沙箱标识。

已知取舍（评审提出、产品侧待确认）：``/agent/session/data?session_id=…`` 是**会话级**数据源，
同会话多轮的"残留"通常就是本轮会拿到的同一份数据（真正按轮变化的只有 ``attachments`` 与我们
注入的 ``user_input``）。因此"失败轮一律丢弃平台字段"会让一轮会话从"直连某数字员工"静默变成
"主 Agent 编排全部可见员工 + 不装技能 / 无知识库 / 无模型覆盖"，且 run 仍算成功。当前实现按
"fail-closed + 失败原因进步骤结果与日志"落地（运行数据里能看到失败形态），若产品要求保留会话级
快照或加用户可见提示，按此处的边界调整即可。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

# 步骤名：定义在本模块（而不是 ``orchestration_workflow``）以避免"读取方 → 工作流模块"
# 的反向依赖；``orchestration_workflow`` 从这里导入并继续对外暴露同名常量。
STEP_PREPARE_SESSION_DATA = "prepare_session_data"

# 失败形态的判别键
SESSION_DATA_FAILED_KEY = "prepare_session_data_failed"

# 本 run 自己写入 ``session_data["extra_data"]`` 的键（非平台下发）：本轮平台接口失败时
# 也要保留，见模块 docstring。
_RUN_LOCAL_KEYS = ("sandbox_id", "group_sandbox_id")


@dataclass(frozen=True)
class SessionDataStepResult:
    """``prepare_session_data`` 步骤结果的归一形态。

    Attributes:
        ok: 本轮会话数据是否可用（成功形态为 True；失败形态与旧空串降级都是 False）。
        extra_data: ``ok=True`` 时为平台数据 dict；否则为空 dict（调用方无需再判 None）。
        error: 失败时的结构化摘要（``{"type", "detail"}``）；旧空串降级与脏数据没有摘要，
            此时为 None——两者对调用方是同一语义（本轮无额外数据）。
    """

    ok: bool
    extra_data: dict[str, Any] = field(default_factory=dict)
    error: dict[str, Any] | None = None

    def get(self, key: str, default: Any = None) -> Any:
        """读平台数据里的键（失败形态下恒为 ``default``）。"""
        return self.extra_data.get(key, default)


def build_failure_content(error: Mapping[str, Any]) -> dict[str, Any]:
    """构造失败形态的步骤结果 content。

    Args:
        error: 结构化错误摘要（见 ``describe_api_failure``）。

    Returns:
        dict[str, Any]: ``{"prepare_session_data_failed": True, "error": {...}}``。
    """
    return {SESSION_DATA_FAILED_KEY: True, "error": dict(error)}


def parse_session_data_step_result(content: Any) -> SessionDataStepResult:
    """把任意形态的步骤结果 content 归一为 :class:`SessionDataStepResult`。

    兼容四种形态：成功 dict、失败 dict（判别键为真）、旧格式空串（``""``）、其它脏值
    （``None`` / 非映射）。后两者按"本轮无额外数据"处理——空串正是引入失败形态之前的
    降级输出，历史落库的 run 与续跑读回的数据都会走到这一支。
    """
    if isinstance(content, Mapping):
        if content.get(SESSION_DATA_FAILED_KEY) is True:
            raw_error = content.get("error")
            return SessionDataStepResult(
                ok=False,
                error=dict(raw_error) if isinstance(raw_error, Mapping) else None,
            )
        return SessionDataStepResult(ok=True, extra_data=dict(content))
    return SessionDataStepResult(ok=False)


def read_session_data_step_result(step_input: Any) -> SessionDataStepResult | None:
    """读取本轮 ``prepare_session_data`` 的步骤结果；步骤无输出时返回 None。

    返回 None 只表示"拿不到步骤输出"（非步骤路径、或该步骤尚未执行/未落库），与
    "本轮拉取失败"（``ok=False``）是两件事，调用方据此决定是否回退到会话态。
    """
    getter = getattr(step_input, "get_step_output", None)
    if getter is None:
        return None
    output = getter(STEP_PREPARE_SESSION_DATA)
    if output is None:
        return None
    return parse_session_data_step_result(getattr(output, "content", None))


def resolve_run_session_extra_data(step_input: Any) -> dict[str, Any]:
    """取**本轮**可用的会话额外数据（供各准备步骤读取平台字段）。

    规则：

    - 本轮拉取成功（或拿不到步骤输出：非步骤路径 / 历史路径）→ 返回会话态里的
      ``session_data["extra_data"]`` **原对象**。用会话态而不是步骤结果的副本是有意的：
      本 run 后续写入的键（``sandbox_id`` 等）只在会话态里，步骤结果是拉取当时的快照；
      原样返回（不复制）也保持"调用方就地修改会落进会话态"的既有行为。
    - 本轮拉取失败（含旧格式空串）→ **只保留本 run 本地写入的键**，平台字段一律丢弃。
      历史行为是继续用会话态里上一轮的残留平台字段（技能 / 知识库 / 附件 / 模型 / 员工
      清单 / post_hook），调用方无从分辨，会把上一轮的配置用到本轮。run-local 键先在
      ``extra_data`` 里找、找不到再读会话态顶层：``sandbox_id`` / ``group_sandbox_id`` 的
      权威位置是顶层（``_prepare_sandbox`` 恒写），``extra_data`` 里那份只在成功拉取过时
      才存在——两条都读才能覆盖"全新会话首轮就失败"。
    """
    session_data = getattr(getattr(step_input, "workflow_session", None), "session_data", None) or {}
    raw_stored = session_data.get("extra_data")
    stored: dict[str, Any] = (
        raw_stored if isinstance(raw_stored, dict) else dict(raw_stored) if isinstance(raw_stored, Mapping) else {}
    )

    result = read_session_data_step_result(step_input)
    if result is None or result.ok:
        return stored
    return {
        key: stored[key] if key in stored else session_data[key]
        for key in _RUN_LOCAL_KEYS
        if key in stored or key in session_data
    }
