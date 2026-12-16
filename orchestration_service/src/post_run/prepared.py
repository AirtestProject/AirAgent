# coding=utf-8
"""会话后置员工在准备步骤中的"已准备"记录（引用消解 + 会话态快照）。

为什么需要这一层——上游只在会话数据里下发一个**引用**（``post_hook.digital_worker``），
而"这个引用是谁"从注册表里未必查得到，已知两类独立成因都会让运行结束处的 hook 得到
``reason=not_found`` 而静默跳过整个会话后置处理：

1. **引用形态**：上游下发的是站点侧标识（如 ``hackernews-chat``，与 ``/agent/session/data``
   的 ``digital_workers`` 条目同一形态，不含项目组前缀），而注册表条目的 ``agent_id`` 是
   ``webapi.models.digital_worker._build_group_agent_id`` 拼出的 ``{group_name}-{name}`` 形态。
   按字符串直接回源注册表必然查不到。
2. **时序**：``agent_store`` 由 ``AgentSyncScheduler`` 每 60 秒**全量替换**，长 run 期间
   可能瞬时缺条（员工掉线重部署、站点接口响应残缺）；hook 在 run 结束处现取注册表，
   会把"本轮准备时还在"的员工误判成不可用。

故 ``_prepare_session_agents`` 在本轮把引用解析成注册表条目（``agent_id`` 是后续执行
唯一采用的权威形态）、连同原始引用一起写进会话态快照；运行结束处的 hook 与 post-run run
的准备步骤都以**注册表为权威来源、该快照兜底**（注册表能如实反映状态变化——下线、禁用、
可见范围回收；快照只补"注册表给不出答案"的上面两类情形）。

可选方案与取舍：

- 把已准备员工并入 ``SessionAgents.agents``（主 Agent 可见的候选清单）→ **否决**：会让主
  Agent 把"仅用于会话后置处理"的员工当成可派单员工（会话限定员工时候选被放宽），与
  "post-run 不影响会话已指定的数字员工"相悖；故单列字段 + 单列会话态键。
- 名称消解做模糊匹配（包含、编辑距离等）→ **否决**：只接受**唯一**匹配（精确 ``agent_id``
  → 唯一 ``-{引用}`` 后缀），歧义一律不猜（保持降级 + 日志）——猜错等于把会话终稿发给
  一个无关的数字员工。
- 消解再加一级 ``display_name`` 匹配 → **否决**：现有证据只支持"上游下发裸名"，展示名一
  级属未验证的假设（同名展示名还要另定优先级），按"不为假想需求写代码"删除；若上游真的
  下发展示名，行为是可解释的降级（提示 + 告警日志），不是静默失效。
- 快照只存 ``agent_id`` 字符串 → **否决**：执行侧需要完整 ``AgentInfo``（endpoint、
  need_auth 等），且按引用匹配要求把"上游引用"与"解析结果"一起存下来。
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping, MutableMapping

from pydantic import BaseModel

from digital_worker.availability import check_worker_availability
from schema.agent_info import AgentInfo

# 会话态键：本轮准备好的后置员工（``PreparedPostRunWorker`` 的序列化形态）。
# 放 session_state 的理由：hook 的续跑挂载点拿不到本轮内存 session_state（agno 的
# ``acontinue_run`` 内部自建 run_context），只能读会话快照；post-run run 同样是先从 DB
# 加载 session_state 才跑准备步骤。键名带下划线前缀，与 ``_session_agents`` 等同族。
POST_RUN_PREPARED_WORKER_KEY = "_session_post_run_worker"


class PreparedPostRunWorker(BaseModel):
    """一次"上游引用 → 注册表条目"的解析结果。

    Attributes:
        reference: 上游下发的原始引用（``post_hook.digital_worker``，已裁剪空白）。
            快照按它匹配（唯一身份），使"引用形态"（裸名 / 全 id）与解析结果解耦。
        worker: 解析到的注册表条目；其 ``agent_id`` 是后续路由与执行唯一采用的形态。
    """

    reference: str
    worker: AgentInfo


def resolve_worker_reference(
    reference: str,
    agents: Iterable[AgentInfo],
) -> AgentInfo | None:
    """把上游下发的员工引用解析为注册表条目（仅在唯一命中时返回）。

    匹配顺序（首个命中即返回）：

    1. ``agent_id`` 精确相等——引用已是 ``{group}-{name}`` 形态，或本地员工的自定义 id；
    2. ``agent_id`` 以 ``-{引用}`` 结尾——引用是站点侧裸名，注册表 id 带项目组前缀。

    第 2 级按 ``casefold`` 比较：站点 id 由 ``group_name``（接口侧自动转小写）与名称拼装，
    历史数据里可能有大小写混用；"名称"本身不是身份，大小写不该让整个会话后置处理静默失效。
    多命中（例如两个项目组下的同名员工）视为不可判定 → 返回 ``None``：宁可降级并把原因写进
    日志，也绝不猜一个员工去跑。

    Args:
        reference: 上游下发的员工引用（调用方已完成空白裁剪）。
        agents: 候选注册表条目；调用方按其语义过滤（如只给 ENABLED + 当前用户可见的）。

    Returns:
        AgentInfo | None: 命中的注册表条目；解析不到或存在歧义时为 None。
    """
    if not reference:
        return None
    candidates = list(agents)
    for agent in candidates:
        if agent.agent_id == reference:
            return agent

    suffix = f"-{reference.casefold()}"
    by_name = [a for a in candidates if a.agent_id.casefold().endswith(suffix)]
    if len(by_name) == 1:
        return by_name[0]
    return None


def prepare_post_run_worker(
    reference: str,
    *,
    agents: Iterable[AgentInfo],
    previous_state: Mapping[str, Any] | None = None,
    project: str = "",
    user_identifier: str = "",
) -> PreparedPostRunWorker | None:
    """解析本轮要"准备好"的后置员工：注册表候选优先，会话态已准备快照兜底。

    两条来源都必须过统一的可执行性判定（``check_worker_availability``，与 hook 的降级
    判定是同一份实现）：注册表是权威来源——员工被禁用、下线、可见范围回收都会照实反映；
    快照只在注册表解析不到时兜底（成因 1/2），且仍要过同一判定，避免把已禁用/越权的陈旧
    记录当成可用（陈旧记录只在"注册表缺条"这类非状态性问题上被信任）。

    Args:
        reference: 上游下发的员工引用（``post_hook.digital_worker``）。
        agents: 注册表候选（调用方按本轮语义过滤，如 ENABLED + 当前用户可见）。
        previous_state: 本会话既有的 session_state（上一轮写入的快照来源）。
        project: 当前用户项目名（可见性判定用）。
        user_identifier: 当前用户邮箱标识（可见性判定用）。

    Returns:
        PreparedPostRunWorker | None: 解析结果；引用为空、两处都解析不到或都不可执行时为 None。
    """
    if not reference:
        return None

    registry_agent = resolve_worker_reference(reference, agents)
    if registry_agent is not None:
        availability = check_worker_availability(
            registry_agent, project=project, user_identifier=user_identifier
        )
        if availability.available:
            return PreparedPostRunWorker(reference=reference, worker=registry_agent)

    fallback = usable_prepared_worker(
        reference,
        previous_state=previous_state,
        project=project,
        user_identifier=user_identifier,
    )
    if fallback is not None:
        return PreparedPostRunWorker(reference=reference, worker=fallback)
    return None


def usable_prepared_worker(
    reference: str,
    *,
    previous_state: Mapping[str, Any] | None = None,
    project: str = "",
    user_identifier: str = "",
) -> AgentInfo | None:
    """取会话态里该引用已准备的后置员工（记录存在且判定可执行才返回）。

    Args:
        reference: 上游下发的员工引用（``post_hook.digital_worker``）。
        previous_state: 本会话既有的 session_state。
        project: 当前用户项目名（可见性判定用）。
        user_identifier: 当前用户邮箱标识（可见性判定用）。

    Returns:
        AgentInfo | None: 已准备的注册表条目；无记录或判定不可执行时为 None。
    """
    if not reference or not isinstance(previous_state, Mapping):
        return None
    prepared = match_prepared_worker(
        previous_state.get(POST_RUN_PREPARED_WORKER_KEY), reference
    )
    if prepared is None:
        return None
    availability = check_worker_availability(
        prepared.worker, project=project, user_identifier=user_identifier
    )
    if not availability.available:
        return None
    return prepared.worker


def store_prepared_worker(
    session_state: MutableMapping[str, Any] | None,
    prepared: PreparedPostRunWorker | None,
) -> None:
    """把本轮解析结果写入会话态；``None`` 表示清除（本会话已无后置配置或解析不到）。

    写与清除都是显式动作：上游撤销 ``post_hook`` 后会话态若残留旧快照，后续轮次的 hook
    仍可能按它启动一个不该跑的员工。写入的是 JSON 可序列化形态（session_state 随会话行
    整行落库）；``AgentInfo.signing_key`` 自身 ``exclude=True``，私钥密文不进会话态。

    Args:
        session_state: 目标会话态；非可变映射（含 None）时无操作。
        prepared: 本轮解析结果；``None`` 时清除既有键。
    """
    if not isinstance(session_state, MutableMapping):
        return
    if prepared is None:
        session_state.pop(POST_RUN_PREPARED_WORKER_KEY, None)
        return
    session_state[POST_RUN_PREPARED_WORKER_KEY] = prepared.model_dump(mode="json")


def read_prepared_worker(
    session_state: Mapping[str, Any] | None,
    reference: str,
) -> PreparedPostRunWorker | None:
    """从会话态读取该引用的已准备记录（键缺失、形状脏、引用不匹配时为 None）。

    Args:
        session_state: 会话态（内存增量或自会话快照读到的副本）。
        reference: 上游下发的员工引用。

    Returns:
        PreparedPostRunWorker | None: 匹配的已准备记录；不可用时为 None。
    """
    if not isinstance(session_state, Mapping):
        return None
    return match_prepared_worker(session_state.get(POST_RUN_PREPARED_WORKER_KEY), reference)


def match_prepared_worker(
    raw: Any,
    reference: str,
) -> PreparedPostRunWorker | None:
    """校验并归一一份已准备记录，且要求它属于给定引用。

    ``raw`` 可为 ``PreparedPostRunWorker``（内存态，如步骤输出）或其 dict/JSON 形态（步骤
    输出落库往返后的形态）。脏值（解析不出、引用不匹配、记录内员工 id 为空）一律按"无
    快照"处理（返回 ``None``），绝不抛穿到调用方——它只用于兜底，兜底失败应退化成既有的
    不可用降级，而不是让整轮会话的收尾判定异常。

    Args:
        raw: 待校验的记录形态。
        reference: 上游下发的员工引用（必须与记录一致）。

    Returns:
        PreparedPostRunWorker | None: 校验通过的记录；否则 None。
    """
    if raw is None or not reference:
        return None
    if isinstance(raw, PreparedPostRunWorker):
        prepared = raw
    elif isinstance(raw, Mapping):
        try:
            prepared = PreparedPostRunWorker.model_validate(raw)
        except Exception:  # noqa: BLE001 - 脏快照按"无快照"处理
            return None
    else:
        return None
    if not prepared.worker.agent_id or prepared.reference != reference:
        return None
    return prepared
