"""
Redis-backed events buffer for Agno AgentOS.
项目侧的 Redis 事件缓冲实现：由 ``RedisBufferEventStream`` 适配成 agno 3.x 的
``BaseEventStream`` 契约后经 ``AgentOS(event_stream=...)`` 安装，将所有 run 事件
持久化到 Redis Stream，支持长 run、跨进程重连、任意时刻历史查询。
``agno.os.managers.event_buffer`` 单例保持框架的内存实现不动（不再替换）。

策略:
• 运行中: add_event 每次写入活跃状态事件时滑动刷新兜底 TTL = MAX_TTL（25h），
  即 TTL 从最后一条事件起算，防止超长 run 中途 key 过期丢回放；同时防止进程崩溃或
  set_run_completed 未调用导致的永久泄漏（最后一次写入后 25h 自动清理）。
  刷新只延长不缩短，避免覆盖 paused 态调用方传入的更长 retention。
• 中间态 (paused): TTL = retention_sec（默认 26h），等 continue_run。取 26h 是为
  了覆盖整个 HITL 等待窗口：业务 deadline 默认 24h，reaper 判定超时 + 收尾最晚
  约 25h（与 hitl_registry pending 兜底 TTL 对齐），events key 必须活过 reaper
  完成清理，否则会出现 key 已过期但 run 尚未被判定超时的回放空窗。调用方传入更长
  retention（跨假期顺延）后，重复写 paused 终态只延长既有 TTL，不会把它缩短回 26h；
  该判定与 EXPIRE 在单次 Lua 内原子完成，并发收尾也不会把更长窗口覆盖成较短值。
• 终态 (completed/error/cancelled): TTL 60s 后 Redis 自动清理，期间走快路径，
  过期降级 DB。
• 终态哨兵: set_run_completed / aset_run_completed 在同一条 Lua 脚本内写状态、TTL，
  并追加一条 ``kind=__sentinel__`` 的 entry，用于立即唤醒所有阻塞在 XREAD 上的在线
  tail（否则只能等空闲探测周期）。读侧一律按 ``kind`` 过滤，且不计入事件数。

Keys:
• agno:events:{run_id}  Stream  字段: idx, kind, data(JSON)；终态哨兵只带 kind
• agno:run:{run_id}     Hash    字段: status, next_index, created_at, last_updated, completed_at
"""

import json
import time
import hashlib
import asyncio
from collections import OrderedDict
from functools import lru_cache
from settings import get_settings
from settings.schema import EventStorageSettings
from dataclasses import MISSING, fields as dataclass_fields, replace as dataclass_replace
from typing import Any, AsyncIterator, List, NamedTuple, Optional, Tuple, Union
import redis
import redis.asyncio as aioredis
from redis.cluster import RedisCluster
from redis.asyncio.cluster import RedisCluster as AsyncRedisCluster
from agno.os.managers import EventsBuffer
from agno.run.agent import (
    IntermediateRunContentEvent,
    RunContentEvent,
    RunOutputEvent,
    run_output_event_from_dict,
)
from agno.run.base import RunStatus
from agno.run.team import RunContentEvent as TeamRunContentEvent
from agno.run.team import TeamRunOutputEvent, team_run_output_event_from_dict
from agno.run.workflow import WorkflowRunOutputEvent, workflow_run_output_event_from_dict
from agno.utils.log import log_debug, log_warning
from agno.utils.serialize import json_serializer

# 客户端统一由项目全局工厂创建，本模块不再自行拼装连接参数。
from utils.redis_client import create_async_redis_client, create_sync_redis_client

# 事件载荷编码/转换：写入 Stream 与出帧共用同一套 orjson 编码与标量快路径。
from utils.json_codec import event_json_bytes
from utils.event_payload import event_to_dict


def _event_kind(event: Any) -> str:
    """Tag event 类型用于反序列化"""
    module = type(event).__module__
    if "workflow" in module:
        return "workflow"
    if "team" in module:
        return "team"
    return "agent"


def _drop_session_state(event_dict: dict) -> dict:
    """兜底摘除事件载荷里的 ``session_state`` 字段（见「远端回传的会话状态不外流」）。

    数字员工终态事件可能携带 ``session_state``，其内容是"本地会话状态 + 远端改写"的混合体
    （含 ``_session_agents`` / ``task_toolkit_state`` / ``l3_config`` 等本地内部状态）。主链路已在
    流边界（``digital_worker.streaming``）摘除该字段，再交观察者读取自报；
    这里对**写入载荷**再做一层兜底：其它事件来源（本地其它 run 的终态事件、
    后续新增的转发路径）也不会把它带进 Redis Stream、落库副本与 SSE 推送。

    异常只记告警：宁可外流一次，不可中断事件写入与业务执行。
    """
    if "session_state" not in event_dict:
        return event_dict
    try:
        event_dict.pop("session_state", None)
    except Exception as e:  # noqa: BLE001 - 摘除失败不得影响事件写入
        log_warning(f"Failed to drop session_state from event payload: {e}")
    return event_dict


def _deserialize_event(kind: str, payload: dict):
    """将 Redis Stream 中的 JSON 还原为 agno 事件对象。

    特殊处理 CustomEvent：agno 的 ``CustomEvent`` 使用动态 ``setattr`` 存放字段，
    但其继承自 ``BaseRunOutputEvent.to_dict()`` 走的是 ``dataclasses.asdict()``，
    后者只序列化类上声明的 dataclass 字段，会把所有动态字段丢掉。

    本项目 ``schema/task_events.py`` 里把字段显式声明为 dataclass 字段
    （``PlanUpdatedEvent`` / ``PlanStepStartedEvent`` 等），活路径上没问题；
    但反序列化时 ``run_output_event_from_dict`` 只能根据 ``event="CustomEvent"``
    退化构造通用的 ``agno.run.*.CustomEvent``，子类信息已丢失，再调用 ``to_dict()``
    就只剩基类字段。

    选择方案：在反序列化产物上 shadow ``to_dict()`` 直接返回原始 dict 拷贝。
    这样 SSE 重新格式化（``agno.os.utils.format_sse_event_with_index``）和 agno
    路由层（``buffered_event.to_dict()``）两个消费路径都能拿到完整字段，且不需要为
    每种自定义事件维护类型注册表。

    备选方案：维护 ``custom_event → 项目子类`` 的注册表，按 ``custom_event`` 字段
    还原成具体子类。改动面更大，且要求所有新增 CustomEvent 都注册一次，弃用。
    """
    # 必须在 from_dict 之前快照原始 payload。BaseRunOutputEvent.from_dict()
    # 会原地修改 payload 中的 tools 字段（list[dict] → list[ToolExecution]），
    # 后续事件编码（default=json_serializer）遇到 ToolExecution 对象时
    # 降级为 str(ToolExecution) 导致前端拿到不可用的字符串。
    raw_payload = dict(payload) if payload.get("event") == "CustomEvent" else None

    if kind == "workflow":
        event = workflow_run_output_event_from_dict(payload)
    elif kind == "team":
        event = team_run_output_event_from_dict(payload)
    else:
        event = run_output_event_from_dict(payload)

    if raw_payload is not None:
        # 用 from_dict 之前的原始快照构建 to_dict，确保全部字段
        # 维持存入 Redis 时的 JSON 形态（如 tools 保持 list[dict]）
        event.to_dict = lambda _raw=raw_payload: dict(_raw)
    return event


def _decode(v):
    return v.decode() if isinstance(v, bytes) else v


# 高频事件字段的缩写映射。统一加 @ 前缀，避免与自定义事件字段冲突。
# 该映射必须保持只增不改：一旦某个缩写被写入旧数据，就不能从反向映射中删除。
_KEY_ALIASES: dict[str, str] = {
    "created_at": "@t",
    "event": "@e",
    "run_id": "@r",
    "session_id": "@s",
    "agent_id": "@a",
    "agent_name": "@n",
    "team_id": "@ta",
    "team_name": "@tn",
    "workflow_id": "@w",
    "workflow_name": "@wn",
    "workflow_run_id": "@wr",
    "parent_run_id": "@pr",
    "parent_step_id": "@ps",
    "step_id": "@si",
    "step_name": "@sn",
    "step_index": "@sx",
    "nested_depth": "@nd",
    "content_type": "@ct",
    "reasoning_content": "@rc",
}
_LONG_KEY_NAMES: dict[str, str] = {v: k for k, v in _KEY_ALIASES.items()}


def _alias_keys(event_dict: dict) -> dict:
    """将事件字典中的高频 key 替换为缩写形式，减少 Redis 存储体积。

    只替换顶层 key，且统一使用 @ 前缀，避免与自定义事件字段冲突。
    """
    return {_KEY_ALIASES.get(k, k): v for k, v in event_dict.items()}


def _unalias_keys(stored_dict: dict) -> dict:
    """将 Redis 中存储的缩写 key 恢复为原始 key 名称，供 from_dict 使用。

    旧数据未经过缩写，会原样透传。
    """
    return {_LONG_KEY_NAMES.get(k, k): v for k, v in stored_dict.items()}


# 可提取到公共上下文字段的集合。这些字段在单个 run 内经常重复出现，
# 但不同事件（agent/team/workflow）或不同嵌套深度下它们的值可能不同，
# 因此使用上下文快照（ctx:<hash>）机制，而不是单个静态上下文。
_CONTEXT_FIELDS = frozenset({
    "run_id",
    "session_id",
    "agent_id",
    "agent_name",
    "team_id",
    "team_name",
    "workflow_id",
    "workflow_name",
    "workflow_run_id",
    "nested_depth",
    "parent_run_id",
})


def _extract_context(event_dict: dict) -> dict:
    """从事件字典中提取可放入公共上下文的字段。

    只包含事件 dict 中实际出现的字段；None 值在 ``to_dict()`` 阶段已被过滤。
    """
    return {k: event_dict[k] for k in _CONTEXT_FIELDS if k in event_dict}


@lru_cache(maxsize=4096)
def _cached_context_serialization(ctx_items: tuple) -> tuple[str, str]:
    """计算并缓存 ``(ctx_key, ctx_json)``，避免对重复上下文重复做 json.dumps + sha1。

    同一 run 内绝大多数事件的上下文快照相同（run_id / session_id 固定、
    agent_id 切换次数有限）。按内容做进程内缓存后，命中时零序列化/哈希开销。
    ``ctx_items`` 为 ``tuple(sorted(ctx.items()))``，相同内容必然命中同一缓存项；
    ``ctx_key`` 是内容寻址的（跨进程一致），缓存仅作提速，不改变任何语义。

    复用同一份 canonical JSON 同时承担“内容哈希”与“落库快照”两个用途，
    避免对同一 ctx 序列化两次（此前 ``_context_key`` 与调用方各序列化一次）。
    sort_keys 保证相同内容生成相同 canonical；consumer 端 ``json.loads`` 不依赖
    字段顺序，因此同一份 JSON 可直接用作 ctx_json 落库。

    Args:
        ctx_items: ``tuple(sorted(ctx.items()))``，要求值为可哈希标量（str/int）。

    Returns:
        (ctx_key, ctx_json) 二元组。
    """
    ctx = dict(ctx_items)
    canonical = json.dumps(ctx, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    ctx_key = "ctx:" + hashlib.sha1(canonical.encode("utf-8")).hexdigest()[:16]
    return ctx_key, canonical


def _strip_context(event_dict: dict, ctx: dict) -> dict:
    """从事件字典中移除已放入公共上下文的字段。"""
    return {k: v for k, v in event_dict.items() if k not in ctx}


def _merge_context(event_dict: dict, ctx: dict) -> dict:
    """读取时将公共上下文合并回事件字典；事件自身字段优先。"""
    merged = dict(ctx)
    merged.update(event_dict)
    return merged


# Stream 哨兵 entry 的 ``kind`` 字段值。由 :meth:`RedisEventsBuffer.set_run_completed`
# / :meth:`RedisEventsBuffer.aset_run_completed` 在写终态时一并写入，用于立即唤醒所有
# 在线 tail（否则只能等 XREAD 空闲一周期的状态兜底探测才收敛）；所有读 Stream 的代码
# （get_events / aget_events / aread_event_batch）必须按 ``kind`` 显式过滤。
# 哨兵 entry 只携带 ``kind`` 字段，不带 ``idx`` / ``data``，避免污染游标定位和反序列化。
_SENTINEL_KIND = "__sentinel__"

# add_event 的 Redis 写操作在单机或同 slot 的 key 上合并为一次 Lua 请求。
# 当前历史 key 模板没有真正保留 Redis Cluster hash tag；跨 slot 时由
# RedisEventsBuffer 回退到兼容路径，避免 Redis Cluster 抛出 CROSSSLOT。
_ADD_EVENT_LUA_SCRIPT = """
local meta_key = KEYS[1]
local stream_key = KEYS[2]
local now = ARGV[1]
local max_ttl = tonumber(ARGV[2])
local max_events = tonumber(ARGV[3])
local running_status = ARGV[4]
local paused_status = ARGV[5]
local ctx_key = ARGV[6]
local ctx_json = ARGV[7]
local event_kind = ARGV[8]
local event_data = ARGV[9]

local current_status = redis.call("HGET", meta_key, "status")
local is_new_meta = current_status == false

redis.call("HSETNX", meta_key, "created_at", now)
if is_new_meta then
    redis.call("HSET", meta_key, "status", running_status)
    -- Lua 出错不会回滚已写入的数据，先设置兜底 TTL，避免后续 XADD 失败留下永久元数据。
    redis.call("EXPIRE", meta_key, max_ttl)
elseif current_status == paused_status then
    redis.call("HSET", meta_key, "status", running_status)
end

local next_index = redis.call("HINCRBY", meta_key, "next_index", 1)
redis.call("HSET", meta_key, "last_updated", now)

if ctx_key ~= "" then
    redis.call("HSETNX", meta_key, ctx_key, ctx_json)
end

local xadd_args = {
    stream_key,
    "MAXLEN",
    "~",
    max_events,
    "*",
    "idx",
    next_index - 1,
    "kind",
    event_kind,
    "data",
    event_data,
}
if ctx_key ~= "" then
    table.insert(xadd_args, "ctx")
    table.insert(xadd_args, ctx_key)
end
redis.call("XADD", unpack(xadd_args))

-- TTL 滑动刷新：活跃状态（新建 / running / paused）下把兜底 TTL 刷新为事件写入
-- 时刻起 max_ttl，防止超长 run 中途 key 过期；进程崩溃后最后一次写入起 max_ttl
-- 仍会自动清理，无永久泄漏。
-- 只延长不缩短：剩余 TTL 已 >= max_ttl 时跳过，避免把 paused 态调用方传入的
-- 更长 retention（如跨假期顺延）覆盖回兜底值。PTTL 返回 -1（无 TTL，旧数据/
-- 无过期 key）或 -2（key 不存在，理论不发生）时按需要写入兜底 TTL 处理。
-- 抑制重复刷新：仅当剩余 TTL 落后目标超过 60 秒才发 EXPIRE。EXPIRE 是写操作、
-- 会进复制流量与 AOF，高频 add_event 下逐条刷新纯属浪费；该阈值把刷新频率封顶
-- 为每 key 每分钟至多一次，而 TTL 精度仅偏差 <= 60 秒（相对 25h 可忽略）。
-- 终态（completed/error/cancelled）不刷新，保留 set_run_completed 已设置的短
-- TTL（60s），让终态数据按时清理，也防止迟到事件"复活"已完成的 run。
if is_new_meta or current_status == running_status or current_status == paused_status then
    local refresh_floor = max_ttl * 1000 - 60000
    if redis.call("PTTL", meta_key) < refresh_floor then
        redis.call("EXPIRE", meta_key, max_ttl)
    end
    if redis.call("PTTL", stream_key) < refresh_floor then
        redis.call("EXPIRE", stream_key, max_ttl)
    end
end

return next_index - 1
"""

# reopen_run 的原子 check-and-flip 脚本：把 PAUSED（可选 ERROR）的 run 重开为
# PENDING。必须在单次 Lua 里完成"读状态 → 判定 → 写状态"，否则并发的终态写入
# 会被 PENDING 覆盖（基类实现刻意保持同步，正是同一原因）。
# KEYS[1] = meta_key
# ARGV[1] = now（秒）
# ARGV[2] = max_ttl
# ARGV[3] = pending 状态值
# ARGV[4] = 允许重开的状态值（逗号分隔）
# ARGV[5] = floor（空串表示不设）
# 返回 1 表示已重开、0 表示当前状态不允许重开。
_REOPEN_RUN_LUA_SCRIPT = """
local meta_key = KEYS[1]
local now = ARGV[1]
local max_ttl = tonumber(ARGV[2])
local pending = ARGV[3]
local floor_arg = ARGV[5]

local reopenable = {}
for token in string.gmatch(ARGV[4], "([^,]+)") do
    reopenable[token] = true
end

local current_status = redis.call("HGET", meta_key, "status")
if current_status == false then
    -- 状态已过期/丢失（重启）：视为执行前状态，直接重建为 PENDING。
    redis.call("HSET", meta_key, "status", pending, "created_at", now, "last_updated", now)
    redis.call("EXPIRE", meta_key, max_ttl)
    current_status = false
elseif not reopenable[current_status] then
    return 0
end

if current_status ~= false then
    redis.call("HSET", meta_key, "status", pending, "last_updated", now)
end
redis.call("HDEL", meta_key, "completed_at")
redis.call("EXPIRE", meta_key, max_ttl)

if floor_arg ~= "" then
    local floor = tonumber(floor_arg)
    local next_index = tonumber(redis.call("HGET", meta_key, "next_index") or "0")
    if floor + 1 > next_index then
        redis.call("HSET", meta_key, "next_index", floor + 1)
    end
end

return 1
"""

# set_run_completed / aset_run_completed 的原子终态脚本：状态、哨兵与 TTL 在单次 Lua
# 内完成。TTL 的比较与设置 MUST 在 Redis 侧原子执行：若先 PTTL、再在 Python 里判断、
# 最后 pipeline EXPIRE，两次暂停收尾并发时较短 retention 的调用会读到旧 TTL，并在较长者
# 落地之后再写回较短的 TTL（7 天窗口被重置为 26h）。脚本内"读 PTTL → 比较 → EXPIRE"
# 与其它客户端的脚本/命令互斥，因此最终 TTL 只会是各次写入目标值的最大值。
# 一次操作 meta / stream 两个 key，与 add_event 的多 key 脚本同一前提（非 Cluster 部署；
# 项目 Redis 为单实例，见 utils.redis_client 的 cluster 分支说明）。
# KEYS[1] = meta_key, KEYS[2] = stream_key
# ARGV[1] = status, ARGV[2] = completed_at, ARGV[3] = 目标 TTL（秒）,
# ARGV[4] = max_events, ARGV[5] = 哨兵 kind, ARGV[6] = 是否只延长（paused 为 1）
# 返回 1 表示已写终态；0 表示 run 未登记（不凭空建 key）。
_SET_RUN_COMPLETED_LUA_SCRIPT = """
local meta_key = KEYS[1]
local stream_key = KEYS[2]
local status = ARGV[1]
local completed_at = ARGV[2]
local target_ttl = tonumber(ARGV[3])
local max_events = tonumber(ARGV[4])
local sentinel_kind = ARGV[5]
local extend_only = tonumber(ARGV[6])

if redis.call("EXISTS", meta_key) == 0 then
    return 0
end

redis.call("HSET", meta_key, "status", status, "completed_at", completed_at)
redis.call("XADD", stream_key, "MAXLEN", "~", max_events, "*", "kind", sentinel_kind)

-- TTL 刷新的判定与写入都留在脚本内。PTTL 为 -1（无 TTL）/ -2（key 尚不存在，随后
-- 由上面的 XADD 建出）时直接写目标值；其余按秒向上取整比较，口径与旧 Python 实现一致
-- （剩余 60001ms 视为 61s），且只在现有窗口更短时续期。
local function apply_ttl(key)
    if extend_only == 0 then
        redis.call("EXPIRE", key, target_ttl)
        return
    end
    local remain = redis.call("PTTL", key)
    if remain < 0 or math.ceil(remain / 1000) < target_ttl then
        redis.call("EXPIRE", key, target_ttl)
    end
end

-- stream key 可能刚由 XADD 建出，TTL 设置因此必须排在 XADD 之后（先 expire 会落空，
-- 哨兵建出无 TTL 的 key 会永久泄漏）。
apply_ttl(meta_key)
apply_ttl(stream_key)
return 1
"""


# 可合并的 content 事件类型集合。其它任何 ``event`` 值（含
# ``RunContentCompleted`` 等同源但语义不同的事件）都会终结当前合并段。
# ``RunIntermediateContent`` 与 ``RunContent`` 因 event 类型不同各自成段、互不合并。
_MERGEABLE_CONTENT_EVENT_TYPES = frozenset({"RunContent", "RunIntermediateContent", "TeamRunContent"})


# ──────────────────────────────────────────────────────────────────────
# SSE 直出帧：跳过高频内容事件的对象反序列化
# ──────────────────────────────────────────────────────────────────────
# 消费端只需要 SSE 文本。对载荷简单的高频内容增量，直接用 Stream 里的字典出帧，
# 省掉 ``from_dict``（实测 8–12 us/条）；其它事件继续走对象路径。
#
# 等价性由每类事件的字段规则保证（``_DIRECT_FRAME_RULES``），而不是“键属于某个大集合”：
#   - allowed：该类声明的标量字段 ∪ {event_index}。出现其它键（子类新增字段、
#     citations/image 等嵌套字段）即回退，等价于旧路径 ``from_dict`` 的字段过滤；
#   - required：默认值非 None 或由 default_factory 生成的字段。旧路径会用构造默认值
#     补出这些字段，直出帧无法补，因此缺任一字段即回退。
# 规则在导入期从 agno 事件类派生。新增事件类型必须先登记，否则一律回退。
_DIRECT_FRAME_SAFE_KEYS: frozenset[str] = frozenset({
    "event",
    "content",
    "content_type",
    "reasoning_content",
    "created_at",
    "workflow_agent",
    "run_id",
    "parent_run_id",
    "session_id",
    "agent_id",
    "agent_name",
    "team_id",
    "team_name",
    "workflow_id",
    "workflow_name",
    "workflow_run_id",
    "step_id",
    "step_name",
    "step_index",
    "parent_step_id",
    "nested_depth",
    "event_index",
})


class _DirectFrameRule(NamedTuple):
    """单个事件类型的直出帧规则。

    Attributes:
        required: 旧路径必定补出的字段（构造默认值非 None，或由 default_factory 生成）。
        allowed: 允许出现在直出帧载荷里的键。
    """

    required: frozenset[str]
    allowed: frozenset[str]


def _build_direct_frame_rules() -> dict[tuple[str, str], _DirectFrameRule]:
    """按 (kind, 事件名) 派生直出帧规则。

    规则来自已安装 agno 版本的 dataclass 定义：``allowed`` 取事件类声明字段与
    ``_DIRECT_FRAME_SAFE_KEYS`` 的交集（排除嵌套字段），``required`` 取构造默认值
    非 None 或使用 default_factory 的字段。旧路径 ``from_dict`` 会为后者补上默认值，
    直出帧不会，因此要求载荷里已经存在。

    ``kind`` 参与键构造：事件名与来源注册表不匹配（脏数据）时不命中规则，回退对象路径。

    Returns:
        (kind, 事件名) → 规则 的映射；未登记的组合一律回退对象路径。
    """
    rules: dict[tuple[str, str], _DirectFrameRule] = {}
    for kind, event_name, event_cls in (
        ("agent", "RunContent", RunContentEvent),
        ("team", "TeamRunContent", TeamRunContentEvent),
        ("agent", "RunIntermediateContent", IntermediateRunContentEvent),
    ):
        cls_fields = dataclass_fields(event_cls)
        rules[(kind, event_name)] = _DirectFrameRule(
            required=frozenset(
                f.name
                for f in cls_fields
                if (f.default is not MISSING and f.default is not None)
                or f.default_factory is not MISSING
            ),
            allowed=(frozenset(f.name for f in cls_fields) & _DIRECT_FRAME_SAFE_KEYS)
            | {"event_index"},
        )
    return rules


_DIRECT_FRAME_RULES: dict[tuple[str, str], _DirectFrameRule] = _build_direct_frame_rules()


# 高频内容事件固定使用直出帧；字段守卫仍会将不安全的事件回退到对象路径。
_DIRECT_FRAME_EVENT_TYPES: frozenset[str] = _MERGEABLE_CONTENT_EVENT_TYPES

# 已告警过的“与对象路径不等价”事件名，最多记录 16 个。按事件名去重，避免逐事件
# 构造差异集合与刷日志；agno 新增字段这类变化仍能从日志看到。
_UNSAFE_DIRECT_FRAME_EVENTS: set[str] = set()

# 观测计数：命中直出帧 / 回退对象路径的累计条数（进程级、近似值，排查用）。
_DIRECT_FRAME_STATS: dict[str, int] = {"direct": 0, "fallback": 0}

# 直出帧自身失败（编码异常等）的累计次数；只记录前若干条日志，避免系统性失败刷屏。
_DIRECT_FRAME_ERRORS: int = 0
_DIRECT_FRAME_ERROR_LOG_LIMIT: int = 5


def _can_format_from_dict(event_dict: dict, kind: str) -> bool:
    """判断一条已还原上下文的事件能否跳过反序列化、直接从字典出帧。

    必须同时满足：事件名在白名单内、``(kind, 事件名)`` 已登记字段规则、键集合属于
    该事件的允许字段、且旧路径会用默认值补出的字段全部已存在。任一不满足即回退
    对象路径，保证输出与 ``from_dict`` + ``to_dict`` 等价。

    命中白名单但规则不满足时，会按事件名告警一次（每进程最多 16 个事件名）。

    Args:
        event_dict: 已执行 ``_unalias_keys`` 与 ``_merge_context`` 的事件字典。
        kind: 事件来源（agent / team / workflow），用于选择字段规则。

    Returns:
        True 表示可以直接出帧。
    """
    event_name = event_dict.get("event")
    if not isinstance(event_name, str) or not event_name:
        return False
    if event_name not in _DIRECT_FRAME_EVENT_TYPES:
        return False
    rule = _DIRECT_FRAME_RULES.get((kind, event_name))
    if rule is None:
        return False
    keys = event_dict.keys()
    if keys <= rule.allowed and rule.required <= keys:
        return True
    try:
        _note_unsafe_direct_frame_event(event_name, rule, keys)
    except Exception:  # noqa: BLE001 - 告警失败不得影响事件投递
        pass
    return False


def _note_unsafe_direct_frame_event(
    event_name: str, rule: "_DirectFrameRule", keys: Any, limit: int = 16
) -> None:
    """对“白名单事件但载荷与对象路径不等价”按事件名告警一次（上限 16 个事件名）。

    只在首次命中时计算差异键，避免热路径上逐事件构造集合与排序。
    记录用普通 set 保存；并发写入最多导致重复告警一次，不影响正确性。

    Args:
        event_name: 事件名。
        rule: 该事件的直出帧规则。
        keys: 事件字典的键视图。
        limit: 最多记录的事件名数量，防止无界增长。
    """
    if event_name in _UNSAFE_DIRECT_FRAME_EVENTS:
        return
    if len(_UNSAFE_DIRECT_FRAME_EVENTS) >= limit:
        return
    _UNSAFE_DIRECT_FRAME_EVENTS.add(event_name)
    log_warning(
        "SSE 直出帧跳过：事件 %s 的载荷与对象路径不等价（多余键 %s，缺失默认字段 %s）",
        event_name,
        sorted(str(key) for key in keys - rule.allowed),
        sorted(rule.required - keys),
    )


def _note_direct_frame_error(
    run_id: str, event_index: int, error: Exception
) -> None:
    """记录直出帧失败并累计次数；日志只记录前若干条，避免系统性失败刷屏。

    Args:
        run_id: 事件所属 run。
        event_index: 事件序号。
        error: 直出帧抛出的异常。
    """
    global _DIRECT_FRAME_ERRORS
    _DIRECT_FRAME_ERRORS += 1
    if _DIRECT_FRAME_ERRORS <= _DIRECT_FRAME_ERROR_LOG_LIMIT:
        try:
            log_warning(
                f"SSE 直出帧失败，回退反序列化 run={run_id} idx={event_index}: {error}"
            )
        except Exception:  # noqa: BLE001 - 日志失败不得影响回退
            pass


def _format_stored_event(event_dict: dict, event_index: int, run_id: str) -> str:
    """把 Stream 中存储的事件字典直接格式化为 SSE 帧。

    不构造 agno 事件对象。入参不被修改：内部复制一份再注入 ``event_index`` /
    ``run_id``，因此直出帧失败时可以安全回退到对象路径。

    Args:
        event_dict: 已还原上下文的事件字典。
        event_index: 事件序号，写入帧的 ``event_index`` 字段。
        run_id: 事件字典缺少 ``run_id`` 时的兜底值。

    Returns:
        形如 ``event: <type>\\ndata: <json>\\n\\n`` 的 SSE 帧。
    """
    out = dict(event_dict)
    out["event_index"] = event_index
    if "run_id" not in out:
        out["run_id"] = run_id
    payload = event_json_bytes(out, default=json_serializer).decode("utf-8")
    return f"event: {out.get('event') or 'message'}\ndata: {payload}\n\n"


def _format_sse(event: Any, event_index: int, run_id: str) -> str:
    """将事件对象格式化为 SSE 字符串（带 ``event_index`` / ``run_id`` 注入）。

    内联实现避免运行时反复 import ``agno.os.utils``，语义与
    ``format_sse_event_with_index`` 一致：输出 ``event: <type>\\ndata: <json>\\n\\n``。

    刻意不复用 :func:`_format_stored_event`：本函数是直出帧失败后的回退路径，
    保留独立实现可避免同一个缺陷同时打断两条路径；出错时按原语义降级为 error 帧。
    """
    try:
        event_type = getattr(event, "event", None) or "message"
        event_dict = event_to_dict(event)
        event_dict["event_index"] = event_index
        if "run_id" not in event_dict:
            event_dict["run_id"] = run_id
        payload = event_json_bytes(event_dict, default=json_serializer).decode("utf-8")
        return f"event: {event_type}\ndata: {payload}\n\n"
    except Exception as e:
        log_warning(f"Failed to format SSE for run {run_id} idx={event_index}: {e}")
        return f"event: error\ndata: {json.dumps({'error': str(e), 'run_id': run_id})}\n\n"


def _frame_event(event_dict: dict, kind: str, event_index: int, run_id: str) -> str:
    """把事件字典格式化为 SSE 帧：优先直出帧，失败或形状不符时回退对象路径。

    对象路径（``_deserialize_event`` + ``_format_sse``）的异常不在此处吞掉——
    由调用方按既有语义跳过该条事件（与改造前“解码失败则 continue”一致）。

    Args:
        event_dict: 已还原上下文的事件字典。
        kind: 事件来源（agent / team / workflow），对象路径反序列化需要。
        event_index: 事件序号。
        run_id: 帧内 ``run_id`` 的兜底值。

    Returns:
        SSE 帧字符串。
    """
    if _can_format_from_dict(event_dict, kind):
        try:
            frame = _format_stored_event(event_dict, event_index, run_id)
        except Exception as e:  # noqa: BLE001 - 直出帧失败不得丢事件，回退对象路径
            _note_direct_frame_error(run_id, event_index, e)
        else:
            _DIRECT_FRAME_STATS["direct"] += 1
            return frame
    _DIRECT_FRAME_STATS["fallback"] += 1
    event = _deserialize_event(kind, event_dict)
    return _format_sse(event, event_index, run_id)


# 单个合并段允许包含的最大原始RunContent/TeamRunContent事件数。
_MAX_MERGE_CONTENT_EVENT_BATCH_SIZE = 200

# 心跳事件合并仅保留最后一条（elapsed_seconds 最大），不设倒计数上限。
# 合并条件：custom_event == "RemoteAgentHITLHeartbeat" 且 hitl_id 相同。
_HEARTBEAT_CUSTOM_EVENT = "RemoteAgentHITLHeartbeat"

# get_events 单次 XRANGE 查询的批次大小，避免 Stream 中事件数量
# 过多时一次性拉取全部数据导致 Redis 阻塞和内存暴涨。
_GET_EVENTS_XRANGE_BATCH_SIZE = 10_000

# 分页回放（aiter_replay_pages）单页读取的原始事件条数。它决定"首帧之前最多处理
# 多少条事件"：页越小首帧越快，但 XRANGE 往返次数越多（9 万条约 90 次异步往返，
# 毫秒级）。1000 是与 master 分页回放实现一致的经验值。
_REPLAY_PAGE_SIZE = 1_000

# 单批 replay_events 打包的最大事件数。达到该上限后强制切段，
# 避免极长回放事件列表被塞进单条 SSE 消息导致客户端解析超时。
_MAX_REPLAY_BATCH_SIZE = 100

# 单批 replay_events payload 的最大字节数（900KB）。超过该阈值后即使
# 未达到 _MAX_REPLAY_BATCH_SIZE 也会强制切段，避免超大 SSE 消息。
_MAX_REPLAY_PAYLOAD_BYTES = 900 * 1024


# ──────────────────────────────────────────────────────────────────────
# 单条事件体积上限防御（防数字员工异常大事件撑爆单个 Stream key）
# ──────────────────────────────────────────────────────────────────────

# 单条事件写入 Redis Stream 的最大体积（字节），超过则截断结果/内容字段。
# 默认 256KB：高于正常事件(<8KB)与典型大工具结果(~200KB)，远低于病态事件(15-31MB)。
DEFAULT_MAX_EVENT_BYTES = EventStorageSettings().max_event_bytes

# 截断标识前缀，下游/前端据此识别被截断的载荷。
_TRUNCATION_MARKER_FMT = "\n\n[TRUNCATED: 原始 {orig} 字节，已截断至 {new} 字节]"


def _truncation_marker(orig_bytes: int, new_bytes: int) -> str:
    """构造截断显著标识，附原始与截断后字节数，便于定位异常大事件来源。"""
    return _TRUNCATION_MARKER_FMT.format(orig=orig_bytes, new=new_bytes)


# 第一层：显式白名单 —— 事件类型 → 待截断字段路径元组（支持嵌套，逐层 dict 下钻）。
# 只列"结果/内容类"事件的显示字段；新增事件默认不在白名单则走第二层通用兜底。
# 字段路径如 ("step_response", "content") 表示 event_dict["step_response"]["content"]。
_TRUNCATABLE_EVENT_FIELDS: dict[str, tuple[tuple[str, ...], ...]] = {
    "StepCompleted": (("content",), ("step_response", "content")),
    "LoopIterationCompleted": (("iteration_results",),),
    "ToolCallCompleted": (("tool", "result"), ("content",)),
    "TeamToolCallCompleted": (("tool", "result"), ("content",)),
    "RunContent": (("content",), ("reasoning_content",)),
    "RunIntermediateContent": (("content",), ("reasoning_content",)),
    "TeamRunContent": (("content",), ("reasoning_content",)),
    "RunCompleted": (("content",),),
    "WorkflowCompleted": (("content",),),
    "TeamRunCompleted": (("content",),),
}

# 绝不截断的事件类型集合：无论体积多大都原样写入。
# 这些事件承载 HITL 交互 / 暂停态 / 编排控制 / 错误排障信息，截断会破坏会话逻辑与流程。
_NEVER_TRUNCATE_EVENT_TYPES: frozenset[str] = frozenset({
    "ToolCallStarted",        # HITL：tool.arguments 是呈现给用户的提问/选项
    "TeamToolCallStarted",
    "RunPaused",              # HITL 暂停态，承载待答 schema
    "TeamRunPaused",
    "WorkflowPaused",
    "StepExecutorPaused",
    "CustomEvent",            # HITL Request/Heartbeat、Plan 事件——逻辑数据，且实测都小
    "RunError",               # 保留完整错误信息便于排障
    "TeamRunError",
    "ToolCallError",
    "TeamToolCallError",
    "WorkflowError",
    "RunStarted",             # 控制流标记
    "StepStarted",
    "TeamRunStarted",
    "WorkflowStarted",
    "LoopIterationStarted",
    "LoopExecutionStarted",
    "StepsExecutionStarted",
    "ConditionExecutionStarted",
    "ModelRequestStarted",
    "TeamModelRequestStarted",
    "PreHookStarted",
    "SessionSummaryStarted",
    "PlanExecutorStarted",
    "PlanExecutorNodeStarted",
})

# 第二层兜底用的"逻辑字段保护集"：兜底截断时跳过这些字段，确保不动逻辑/身份字段。
# 包含身份/上下文字段（复用 _CONTEXT_FIELDS，下方 _ensure_protected_fields 处合并）、
# HITL/工具控制字段、plan/编排控制字段、错误字段。
_PROTECTED_FIELDS_BASE: frozenset[str] = frozenset({
    # 事件类型与回放合并分组键
    "event", "kind", "idx",
    # step / 时间 / 类型
    "step_id", "step_name", "step_index", "content_type", "created_at",
    # HITL / 工具控制
    "tool_call_id", "arguments", "requirements", "hitl", "schema",
    "user_feedback", "custom_event", "pause", "pause_reason", "is_paused",
    # plan / 编排控制
    "plan", "steps", "executor_name", "executor_type", "step_type",
    "iteration", "parent_step_id", "parent_run_id",
    # 错误
    "error",
})


def _protected_fields() -> frozenset[str]:
    """合并 _CONTEXT_FIELDS 与基础保护集，返回完整逻辑字段保护集。"""
    return _PROTECTED_FIELDS_BASE | _CONTEXT_FIELDS


PROTECTED_EVENT_FIELDS = _protected_fields()
NEVER_TRUNCATE_EVENT_TYPES = _NEVER_TRUNCATE_EVENT_TYPES


def _serialized_size(event_dict: dict) -> int:
    """事件 dict 序列化为 UTF-8 JSON 的字节数（与写入 Stream 的 data 字段体积一致）。

    必须与写入共用 :func:`utils.json_codec.event_json_bytes`：量具与写入用两套
    编码器时，``max_event_bytes`` 的上限会在浮点、非 ASCII 等场景出现“量得过、
    写得超”。所有截断判定都经本函数，故这里换编码器即自动对齐。
    """
    return len(event_json_bytes(event_dict, default=json_serializer))


def _encode_event_payload(event_dict: dict) -> bytes:
    """按最终写入形态（key 缩写 + 紧凑 JSON）编码事件，只编码一次。

    体积判定不另做「估算」：调用方直接用返回值的长度判断是否超限。

    早期实现用 ``_cheap_upper_bound_bytes`` 逐字段估算上界来跳过精确判定，
    但那个估算要遍历全部字段并做类型分派，比真正编码一次还贵（实测 1.4 µs
    对 0.7 µs）。对小事件是净亏损，因此移除，改为「编码一次 + len 判定」。

    Args:
        event_dict: 已摘除上下文与无用字段的事件字典（尚未缩写 key）。

    Returns:
        可直接交给 redis-py 写入 Stream 的 UTF-8 JSON 字节。
    """
    return event_json_bytes(_alias_keys(event_dict), default=json_serializer)


def _truncate_and_encode_event_payload(event_dict: dict, max_bytes: int) -> bytes:
    """超限事件的截断 + 编码，仅在上面编码结果超限时调用。

    必须先截断后缩写：截断白名单按原始 key 名匹配，缩写后 key 名对不上。

    Args:
        event_dict: 未缩写的事件字典（会被就地截断）。
        max_bytes: 单条事件允许的最大字节数。

    Returns:
        截断后重新编码的字节。
    """
    truncated = _truncate_event_payload(event_dict, max_bytes)
    return event_json_bytes(_alias_keys(truncated), default=json_serializer)


def _truncate_str_value(value: str, target_bytes: int) -> str:
    """把字符串截断到约 target_bytes 字节（按 UTF-8 字符边界，不切断多字节字符）。

    保证返回非空字符串：即使 target_bytes 很小也至少保留 1 个字符，
    因为截断后 content/reasoning_content 必须保持非空以维持回放合并签名不变量
    （合并判定 has_content = content is not None and content != ""）。
    """
    if not isinstance(value, str) or target_bytes <= 0:
        return value
    encoded = value.encode("utf-8")
    if len(encoded) <= target_bytes:
        return value
    # 按字节截断后回退到最后一个完整 UTF-8 字符边界，避免产生非法 UTF-8。
    cut = target_bytes
    while cut > 0 and (encoded[cut] & 0xC0) == 0x80:
        cut -= 1
    if cut <= 0:
        cut = 1  # 至少保留 1 字节（ASCII 或多字节首字节），保证非空
    return encoded[:cut].decode("utf-8", errors="ignore")


def _get_nested(d: dict, path: tuple[str, ...]) -> Any:
    """沿字段路径逐层下钻取值；任一层非 dict 或键缺失返回 _MISSING。"""
    cur: Any = d
    for key in path:
        if not isinstance(cur, dict) or key not in cur:
            return _MISSING
        cur = cur[key]
    return cur


def _set_nested(d: dict, path: tuple[str, ...], value: Any) -> bool:
    """沿字段路径逐层下钻设值；任一层非 dict 返回 False 表示未设置。"""
    cur: Any = d
    for key in path[:-1]:
        if not isinstance(cur, dict) or key not in cur:
            return False
        cur = cur[key]
    if not isinstance(cur, dict) or path[-1] not in cur:
        return False
    cur[path[-1]] = value
    return True


def _truncatable_value_text(value: Any) -> str | None:
    """把白名单字段转换为可安全截断的文本。

    字符串保持原样；list/dict 等结构化结果使用与事件写入相同的 JSON 配置序列化。
    白名单路径明确表示这些字段属于可丢弃的展示/结果数据，因此超限时允许将结构化
    值替换为带截断标识的 JSON 文本，避免整份多 MB 结构原样进入 Redis。
    """
    if isinstance(value, str):
        return value or None
    if value is None:
        return None
    try:
        # 与事件写入共用同一编码器，保证截断文本与实际落库格式一致。
        return event_json_bytes(value, default=json_serializer).decode("utf-8")
    except (TypeError, ValueError):
        return None


def _truncate_path_to_serialized_limit(
    event_dict: dict,
    path: tuple[str, ...],
    source: str,
    max_bytes: int,
) -> bool:
    """截断一个字段，并按事件最终 JSON 字节数二分寻找最大可保留前缀。

    若仅截断当前字段不足以让事件达标，则先把该字段压到只剩标识，交由后续候选
    继续释放空间。所有判断都通过 :func:`_serialized_size` 完成，因此正确计入引号、
    反斜杠和控制字符的 JSON 转义开销。
    """
    original = _get_nested(event_dict, path)
    if original is _MISSING or not source:
        return False

    source_bytes = len(source.encode("utf-8"))
    current_size = _serialized_size(event_dict)

    def candidate(prefix_bytes: int) -> str:
        prefix = (
            _truncate_str_value(source, prefix_bytes)
            if prefix_bytes > 0
            else ""
        )
        kept_bytes = len(prefix.encode("utf-8"))
        return prefix + _truncation_marker(source_bytes, kept_bytes)

    # 先确认最小替换确实能缩小事件；短字段可能比截断标识本身还小。
    minimum = candidate(0)
    _set_nested(event_dict, path, minimum)
    minimum_size = _serialized_size(event_dict)
    if minimum_size >= current_size:
        _set_nested(event_dict, path, original)
        return False
    if minimum_size > max_bytes:
        return True

    # 当前字段足以解决超限时，按最终序列化体积找出可保留的最大 UTF-8 前缀。
    # 搜索上界按字节预算收紧：total(k) = minimum_size + 转义后 prefix 字节数
    # ≥ minimum_size + (k - 3)（prefix 经 UTF-8 边界回退最多少 3 字节，JSON 转义
    # 只增不减），故可行解必满足 k <= max_bytes - minimum_size + 3。不收紧时二分
    # 第一步会构造源串一半长度的候选并全量序列化——源串几十 MB 时单次探测就要
    # 上百毫秒；收紧后所有探测候选都落在预算邻域内。
    low = 0
    high = max(0, min(source_bytes - 1, max_bytes - minimum_size + 3))
    best = minimum
    while low <= high:
        middle = (low + high) // 2
        value = candidate(middle)
        _set_nested(event_dict, path, value)
        if _serialized_size(event_dict) <= max_bytes:
            best = value
            low = middle + 1
        else:
            high = middle - 1
    _set_nested(event_dict, path, best)
    return True


# 哨兵：表示字段路径不存在（区别于值为 None）。
_MISSING: Any = object()


def _truncate_whitelist_fields(
    event_dict: dict,
    event_type: str,
    max_bytes: int,
) -> list[str]:
    """第一层：按白名单截断已知结果/内容字段。

    就地修改 ``event_dict``。字符串直接截断，list/dict 等结构化结果先按事件
    JSON 配置序列化为文本后截断。候选按序列化体积降序处理，每次都根据整份事件
    的实际 JSON 字节数决定保留量。

    关键不变量：截断后字段必须仍是非空字符串（保留原文片段 + 标识），
    不得变 None/空串——否则会改变回放合并签名 has_content 布尔值、误切断合并段。

    Returns:
        被截断的字段路径列表（用于日志）。
    """
    paths = _TRUNCATABLE_EVENT_FIELDS.get(event_type)
    if not paths:
        return []
    candidates: list[tuple[int, tuple[str, ...], str]] = []
    for path in paths:
        value = _get_nested(event_dict, path)
        source = _truncatable_value_text(value)
        if source is None:
            continue
        candidates.append((len(source.encode("utf-8")), path, source))
    if not candidates:
        return []
    candidates.sort(key=lambda item: item[0], reverse=True)
    hit: list[str] = []
    for _, path, source in candidates:
        if _serialized_size(event_dict) <= max_bytes:
            break
        if _truncate_path_to_serialized_limit(event_dict, path, source, max_bytes):
            hit.append(".".join(path))
    return hit


def _truncate_unprotected_str_fields(event_dict: dict, max_bytes: int) -> list[str]:
    """第二层通用兜底：截断未受保护的顶层字符串字段。

    跳过 :func:`_protected_fields` 中的逻辑/身份字段与第一层已截断的字段（含标识），
    对其余顶层 str 字段按体积降序逐个截断（每个字段只处理一次保证收敛），
    截断到 ``max_bytes`` 以内并追加标识。每截断一个字段后重新检查总体积，达到阈值即停。

    不动 dict/list 容器类型字段的内部结构——病态容器字段应后续补进第一层白名单
    精确处理；兜底对未知结构保守不动，避免破坏未知结构。

    Returns:
        被截断的字段名列表（用于日志）。
    """
    protected = _protected_fields()
    marker_prefix = _TRUNCATION_MARKER_FMT.split("{", 1)[0]
    # 聚合超限可能由多个中等字段共同造成，因此所有可截断字符串都作为候选。
    candidates: list[tuple[int, str]] = []
    for k, v in event_dict.items():
        if not isinstance(v, str):
            continue
        if k in protected or marker_prefix in v:
            continue
        candidates.append((len(v.encode("utf-8")), k))
    if not candidates:
        return []
    # 按体积降序，优先截最大的字段。
    candidates.sort(key=lambda x: x[0], reverse=True)
    hit: list[str] = []
    for _, key in candidates:
        if _serialized_size(event_dict) <= max_bytes:
            break
        value = event_dict[key]
        if _truncate_path_to_serialized_limit(
            event_dict, (key,), value, max_bytes
        ):
            hit.append(key)
    return hit


def _truncate_event_payload(event_dict: dict, max_bytes: int) -> dict:
    """单条事件体积上限防御主入口。

    在 :meth:`RedisEventsBuffer.add_event` 写入 Redis Stream 前、``_alias_keys``
    之前调用。超阈值事件按两层防御截断后返回：

    1. 事件类型在 ``_NEVER_TRUNCATE_EVENT_TYPES`` 内 → 原样返回，绝不截断。
    2. 第一层：白名单截断已知结果/内容字段。
    3. 仍超阈值 → 第二层通用兜底截断未受保护顶层 str 字段。
    4. 仍超阈值 → 软上限：停止截断，保留剩余原样（受保护字段本身异常大时），
       宁可该条略超阈值也不破坏逻辑字段。

    就地修改并返回 ``event_dict``。截断时 ``log_warning`` 记录事件类型 / run_id /
    原始字节 / 截断后字节 / 命中字段路径 / 是否触发兜底，便于定位异常大事件来源。

    调用时机：只在按最终写入形态编码后判定超限时进入（见
    :func:`_truncate_and_encode_event_payload`），故这里不再做「快速放行」的
    体积估算——那层估算的成本高于它省下的编码。
    """
    if max_bytes <= 0:
        return event_dict
    orig_bytes = _serialized_size(event_dict)
    if orig_bytes <= max_bytes:
        return event_dict

    event_type = event_dict.get("event")
    if event_type in _NEVER_TRUNCATE_EVENT_TYPES:
        # 绝不截断的事件类型：HITL / 暂停 / 控制 / 错误——原样写入，宁可略大也不破坏流程。
        log_warning(
            f"event_buffer: oversized {event_type} event ({orig_bytes} bytes > {max_bytes}) "
            f"left untruncated (protected event type), run_id={event_dict.get('run_id')}"
        )
        return event_dict

    # 第一层：白名单精确截断
    hit = _truncate_whitelist_fields(event_dict, event_type, max_bytes)
    fallback_hit: list[str] = []
    if _serialized_size(event_dict) > max_bytes:
        # 第二层：通用兜底
        fallback_hit = _truncate_unprotected_str_fields(event_dict, max_bytes)

    new_bytes = _serialized_size(event_dict)
    if new_bytes != orig_bytes:
        log_warning(
            f"event_buffer: truncated oversized {event_type} event "
            f"{orig_bytes} -> {new_bytes} bytes (limit {max_bytes}), "
            f"run_id={event_dict.get('run_id')}, "
            f"whitelist_fields={hit}, fallback_fields={fallback_hit}"
        )
    return event_dict


def _replace_event_fields(event: Any, **changes: Any) -> Any:
    """对 dataclass 事件做字段替换，仅替换事件类实际声明的字段。

    agno 的 ``IntermediateRunContentEvent`` 没有 ``reasoning_content`` 字段，
    若无条件传 ``reasoning_content=`` 会让 ``dataclasses.replace`` 抛 TypeError，
    触发 ``_flush`` 兜底分支只发出段首事件而丢失后续增量。本函数先过滤未声明
    字段再替换，避免该问题；非 dataclass 原样返回。
    """
    try:
        valid_names = {f.name for f in dataclass_fields(event)}
    except TypeError:
        return event
    return dataclass_replace(
        event, **{k: v for k, v in changes.items() if k in valid_names}
    )


def _merge_consecutive_content_events(
    events: List[Tuple[int, Any]],
) -> List[Tuple[int, Any]]:
    """合并回放事件列表中连续的 ``RunContent`` / ``TeamRunContent`` 事件。

    仅作用于回放路径（:meth:`RedisEventsBuffer.get_events` 的返回值），实时 SSE 推送不受影响。

    合并条件（必须全部满足才合并相邻两条事件）：

    - ``event`` 字段同属 ``_MERGEABLE_CONTENT_EVENT_TYPES``（且彼此相同）；
    - 关键身份字段一致：``run_id`` / ``session_id`` / ``step_id`` / ``nested_depth`` / ``content_type``；
    - Agent 流要求 ``agent_id`` 一致，Team 流要求 ``team_id`` 一致；
    - 载荷形状一致：以 ``(content is not None and content != "", reasoning_content is not None and reasoning_content != "")``
      作为二元组，相邻事件该二元组必须完全相等。这样可避免「上一条只有 reasoning，
      下一条只有 content」被错误拼接成同一条；
    - 当前段累计数量未超过 :data:`_MAX_MERGE_CONTENT_EVENT_BATCH_SIZE`。

    合并行为：

    - ``content`` / ``reasoning_content`` 分别按出现顺序字符串拼接；某字段在整段中
      始终为空则保持 ``None``，不引入空字符串；
    - ``created_at`` 取该段最后一条；
    - 返回元组中的 ``event_index`` 取该段最后一条事件的 idx —— 客户端 ack 这条
      合并事件后，下次重连的 ``last_event_index`` 才能正确跳过整段。

    Args:
        events: ``get_events`` 反序列化后的 ``(event_index, event_obj)`` 列表。

    Returns:
        与输入同结构的列表，连续可合并段已被收敛为单条事件。
    """
    if not events:
        return events

    merged: List[Tuple[int, Any]] = []
    # 当前合并段的累积状态。``base_event`` 为段首事件（保留其余非 content 字段），
    # ``content_parts`` / ``reasoning_parts`` 用于按需拼接（None 字段保持 None）。
    base_event: Any = None
    base_signature: Optional[tuple] = None
    last_index: int = -1
    last_created_at: Any = None
    content_parts: List[str] = []
    reasoning_parts: List[str] = []
    content_seen: bool = False
    reasoning_seen: bool = False
    batch_count: int = 0

    def _flush() -> None:
        """落盘当前合并段：构造合并后的事件对象追加到 ``merged``。"""
        nonlocal base_event, base_signature, last_index, last_created_at
        nonlocal content_parts, reasoning_parts, content_seen, reasoning_seen, batch_count
        if base_event is None:
            return
        if batch_count == 1:
            # 段内仅 1 条事件，无需构造新对象，直接复用原事件。
            merged.append((last_index, base_event))
        else:
            # _replace_event_fields 仅替换事件类实际声明的字段：IntermediateRunContentEvent
            # 没有 reasoning_content 字段，无条件传会让 dataclass_replace 抛 TypeError 触发兜底丢数据。
            new_content = "".join(content_parts) if content_seen else None
            new_reasoning = "".join(reasoning_parts) if reasoning_seen else None
            try:
                merged_event = _replace_event_fields(
                    base_event,
                    content=new_content,
                    reasoning_content=new_reasoning,
                    created_at=last_created_at,
                )
            except TypeError:
                # 极端兜底：若事件对象不是预期 dataclass，退回逐条原样输出。
                # 此分支不应在正常 agno 版本中被触发。
                log_warning(
                    "merge fallback: event is not a dataclass; emitting unmerged copies"
                )
                merged.append((last_index, base_event))
                base_event = None
                return
            merged.append((last_index, merged_event))
        # 重置段状态
        base_event = None
        base_signature = None
        last_index = -1
        last_created_at = None
        content_parts = []
        reasoning_parts = []
        content_seen = False
        reasoning_seen = False
        batch_count = 0

    def _signature(ev: Any) -> Optional[tuple]:
        """提取参与"是否同段"判定的身份 + 载荷形状元组；非可合并事件返回 None。"""
        ev_type = getattr(ev, "event", None)
        if ev_type not in _MERGEABLE_CONTENT_EVENT_TYPES:
            return None
        content_val = getattr(ev, "content", None)
        reasoning_val = getattr(ev, "reasoning_content", None)
        # 把空串视同 None，避免某些上游把空 delta 写成 ""，造成形状不一致误判。
        has_content = content_val is not None and content_val != ""
        has_reasoning = reasoning_val is not None and reasoning_val != ""
        return (
            ev_type,
            getattr(ev, "run_id", None),
            getattr(ev, "session_id", None),
            getattr(ev, "step_id", None),
            getattr(ev, "nested_depth", None),
            getattr(ev, "content_type", None),
            # Agent / Team 二选一：另一个会取到 None，天然把 agent 流与 team 流隔开。
            getattr(ev, "agent_id", None),
            getattr(ev, "team_id", None),
            has_content,
            has_reasoning,
        )

    for idx, ev in events:
        sig = _signature(ev)
        if sig is None:
            # 非可合并事件 → 关闭当前段，原样输出。
            _flush()
            merged.append((idx, ev))
            continue

        # 可合并事件 —— 决定是续段还是开新段。
        # 续段条件：与当前段签名相同且段大小未达上限。
        if base_event is not None and sig == base_signature and batch_count < _MAX_MERGE_CONTENT_EVENT_BATCH_SIZE:
            content_val = getattr(ev, "content", None)
            reasoning_val = getattr(ev, "reasoning_content", None)
            if content_val is not None and content_val != "":
                content_parts.append(content_val if isinstance(content_val, str) else str(content_val))
                content_seen = True
            if reasoning_val is not None and reasoning_val != "":
                reasoning_parts.append(reasoning_val)
                reasoning_seen = True
            last_index = idx
            last_created_at = getattr(ev, "created_at", last_created_at)
            batch_count += 1
            continue

        # 不能续段：先冲刷已有段，再以当前事件开新段。
        _flush()
        base_event = ev
        base_signature = sig
        last_index = idx
        last_created_at = getattr(ev, "created_at", None)
        content_val = getattr(ev, "content", None)
        reasoning_val = getattr(ev, "reasoning_content", None)
        if content_val is not None and content_val != "":
            content_parts.append(content_val if isinstance(content_val, str) else str(content_val))
            content_seen = True
        if reasoning_val is not None and reasoning_val != "":
            reasoning_parts.append(reasoning_val)
            reasoning_seen = True
        batch_count = 1

    _flush()
    return merged


class _ReplayEventsWrapper:
    """回放事件打包包装器。

    将多条事件打包成一条 ``replay_events`` 事件，供前端一次性解析整批回放事件。
    ``to_dict()`` 返回的字典包含 ``event`` 字段，可被 SSE 格式化逻辑识别为
    ``event: replay_events`` 类型。

    Attributes:
        event: SSE 事件类型，固定为 ``"replay_events"``。
    """

    event = "replay_events"

    def __init__(self, payload: List[dict], session_id: str, created_at: Any) -> None:
        """初始化包装器。

        Args:
            payload: 已去除 ``session_id`` 和 ``created_at`` 字段的事件字典列表。
            session_id: 该批次事件所属的会话 ID。
            created_at: 批次中最后一条事件的创建时间。
        """
        self._payload = payload
        self._session_id = session_id
        self._created_at = created_at

    def to_dict(self) -> dict:
        """序列化为字典，供 SSE / WebSocket 序列化路径消费。"""
        return {
            "event": self.event,
            "payload": self._payload,
            "session_id": self._session_id,
            "created_at": self._created_at,
        }


def _extract_session_id(events: List[Tuple[int, Any]]) -> str:
    """从事件列表中提取 session_id。

    同一 run 内所有事件的 session_id 一致，取第一条有效值即可。

    Args:
        events: ``(event_index, event_obj)`` 列表。

    Returns:
        提取到的 session_id，若全为空则返回空字符串。
    """
    for _, ev in events:
        sid = getattr(ev, "session_id", None)
        if sid:
            return sid
    return ""


def _merge_consecutive_heartbeat_events(
    events: List[Tuple[int, Any]],
) -> List[Tuple[int, Any]]:
    """合并回放事件列表中连续的 ``RemoteAgentHITLHeartbeatEvent`` 事件。

    仅作用于回放路径（:meth:`RedisEventsBuffer.get_events` 的返回值），实时 SSE 推送不受影响。

    合并规则：

    - 连续的、``custom_event`` 为 ``"RemoteAgentHITLHeartbeat"`` 且 ``hitl_id`` 相同的
      心跳事件，仅保留最后一条（``elapsed_seconds`` 最大的那条）；
    - 返回元组的 ``event_index`` 取被合并段最后一条的 idx，确保客户端 ack 后下次重连
      能正确跳过整段。

    设计动机：
      当 HITL 等待持续数小时时，Stream 中会积累几十条心跳事件（每 60s 一条）。
      重连回放时将这些连续心跳合并为一条，可显著减少推送给客户端的事件数量，
      前端只需展示最终的已等待时长即可。

    Args:
        events: ``_merge_consecutive_content_events`` 处理后的
            ``(event_index, event_obj)`` 列表。

    Returns:
        与输入同结构的列表，连续心跳段已被收敛为单条事件。
    """
    if not events:
        return events

    merged: List[Tuple[int, Any]] = []
    # 当前收集中的连续心跳事件，按出现顺序缓存
    heartbeat_buffer: List[Tuple[int, Any]] = []

    def _flush_heartbeats() -> None:
        """落盘当前心跳段：仅保留最后一条（elapsed_seconds 最大）。"""
        if not heartbeat_buffer:
            return
        # 取最后一条（idx 最大，elapsed_seconds 最大），其余丢弃
        merged.append(heartbeat_buffer[-1])
        heartbeat_buffer.clear()

    for idx, ev in events:
        is_hitl_heartbeat = (
            getattr(ev, "event", None) == "CustomEvent"
            and getattr(ev, "custom_event", None) == _HEARTBEAT_CUSTOM_EVENT
        )
        if not is_hitl_heartbeat:
            # 非心跳事件 → 先落盘当前心跳段，再原样输出此事件
            _flush_heartbeats()
            merged.append((idx, ev))
            continue

        # 心跳事件 —— 检查是否与当前段连续（hitl_id 相同）
        hitl_id = getattr(ev, "hitl_id", None)
        if heartbeat_buffer:
            prev_hitl_id = getattr(heartbeat_buffer[-1][1], "hitl_id", None)
            if hitl_id == prev_hitl_id:
                # 同一 HITL 的连续心跳，续段
                heartbeat_buffer.append((idx, ev))
                continue
            # hitl_id 不同 → 落盘前一段，开新段
            _flush_heartbeats()
        heartbeat_buffer.append((idx, ev))

    _flush_heartbeats()
    return merged


def _pack_into_replay_events(
    events: List[Tuple[int, Any]],
    session_id: Optional[str] = None,
) -> List[Tuple[int, Any]]:
    """将回放事件列表打包成 ``replay_events`` 批次。

    在 :func:`_merge_consecutive_content_events` 之后调用，将已有事件按
    :data:`_MAX_REPLAY_BATCH_SIZE` 和 :data:`_MAX_REPLAY_PAYLOAD_BYTES`
    切分为多批，每批包装成一条 :class:`_ReplayEventsWrapper` 事件。

    打包规则：

    - 每条原始事件的 ``session_id``、``created_at`` 和 ``model_provider_data``
      字段被去除（包装器层面统一提供 session_id 和 created_at）；
    - 每批最多包含 100 条事件，超出自动切段；
    - 每批 payload 的累计 JSON 字节数不超过 900KB，超出自动切段；
    - 若单条事件的 JSON 字节数已超过 900KB，则该批次仅包含这一条事件；
    - 包装器的 ``session_id`` 优先取入参（分页回放跨页沿用上一页的值），未传入时
      取批次中第一条有效值；
    - 包装器的 ``created_at`` 取批次最后一条原始事件的 ``created_at``；
    - 返回元组的 ``event_index`` 取该批最后一条事件的 idx，确保客户端 ack
      该批后下次重连能正确跳过整批。

    Args:
        events: ``_merge_consecutive_content_events`` 处理后的
            ``(event_index, event_obj)`` 列表。
        session_id: 跨页沿用的包装器 session_id；None 时从本批事件提取。

    Returns:
        与输入同结构的列表，每个元素为一条 ``replay_events`` 包装器事件。
    """
    if not events:
        return events

    session_id = session_id or _extract_session_id(events)

    # 将事件对象转为 dict 并去除 session_id / created_at
    event_dicts: List[Tuple[int, dict]] = []
    for idx, ev in events:
        d = event_to_dict(ev)
        d.pop("session_id", None)
        d.pop("created_at", None)
        d.pop("model_provider_data", None)
        event_dicts.append((idx, d))

    packed: List[Tuple[int, Any]] = []
    n = len(event_dicts)
    pos = 0

    while pos < n:
        batch_start = pos

        # 第一条事件始终加入（包括超大单条事件）
        _, first_d = event_dicts[pos]
        # 体积判定与最终写入共用 event_json_bytes（orjson 优先）：两套编码器会在
        # 浮点/非 ASCII 等场景给出不同字节数，导致批次上限"量得过、写得超"。
        batch_bytes = len(event_json_bytes(first_d, default=json_serializer))
        pos += 1

        # 若单条就超过 900KB，不再继续追加，该批次仅此一条
        if batch_bytes <= _MAX_REPLAY_PAYLOAD_BYTES:
            while pos < n:
                _, next_d = event_dicts[pos]
                next_size = len(event_json_bytes(next_d, default=json_serializer))

                # 检查数量限制和字节限制（在添加前预判）
                if pos - batch_start >= _MAX_REPLAY_BATCH_SIZE:
                    break
                if batch_bytes + next_size > _MAX_REPLAY_PAYLOAD_BYTES:
                    break

                batch_bytes += next_size
                pos += 1

        # 当前批次: event_dicts[batch_start:pos]
        batch = event_dicts[batch_start:pos]
        last_idx = batch[-1][0]
        last_created_at = getattr(events[pos - 1][1], "created_at", None)

        payload = [d for _, d in batch]
        wrapper = _ReplayEventsWrapper(
            payload=payload,
            session_id=session_id,
            created_at=last_created_at,
        )
        packed.append((last_idx, wrapper))

    return packed


class _PackedEventList(List[Tuple[int, Any]]):
    """list 子类，将 ``len()`` 语义改写为返回打包后的实际事件总数。

    打包后列表中每个元素是一条 :class:`_ReplayEventsWrapper`，
    其 ``payload`` 包含一批原始事件。标准 ``len()`` 会返回批次数量，
    本类重写 ``__len__()`` 使其返回 payload 中所有原始事件的累计数量。

    迭代、下标访问等行为与普通 list 一致，确保所有消费方兼容。
    """

    def __len__(self) -> int:
        """返回实际包含的原始事件总数。"""
        total = 0
        for _, ev in self:
            if isinstance(ev, _ReplayEventsWrapper):
                total += len(ev._payload)
            else:
                total += 1
        return total


class StreamEventBatch(NamedTuple):
    """:meth:`RedisEventsBuffer.aread_event_batch` 的一次 XREAD 结果。

    Attributes:
        events: 待投递条目 ``(event_index, SSE 帧)`` 列表。帧由 :func:`_frame_event`
            产出：高频内容事件直接从字典出帧（跳过 from_dict + to_dict），其余事件
            先反序列化再格式化，两条路径都已是 ``event: ...\\ndata: ...\\n\\n`` 文本，
            消费方原样透传。
        saw_sentinel: 本批是否读到终态哨兵 entry；为 True 表示 run 已终态，调用方在
            产出本批事件后应结束 tail。
        last_redis_id: 本批最后一条 entry 的 Stream message id；调用方把它作为下一批
            的起始游标。无新条目时原样返回入参游标，据此可判定"本轮空闲"。
    """

    events: List[Tuple[int, Any]]
    saw_sentinel: bool
    last_redis_id: Optional[bytes | str]


class RedisEventsBuffer(EventsBuffer):
    EVENT_KEY = "agno:events:{run_id}"
    META_KEY = "agno:run:{run_id}"
    # 终态保留时长 — 给重连留快路径窗口
    COMPLETED_TTL = 60
    # 运行中 key 的兜底 TTL（25h），防止进程崩溃等场景下的永久泄漏。
    # add_event 在活跃状态下每次写入滑动刷新（TTL 从最后一条事件起算，只延长
    # 不缩短，终态不刷新）；set_run_completed 时按状态覆写为精确 TTL
    # （终态 60s / paused 26h 或更长的调用方 retention，且 paused 只延长不缩短）。
    MAX_TTL = 25 * 3600  # 25h
    # paused 状态 retention（26h）：覆盖 HITL 业务 deadline（默认 24h）+ reaper
    # 判定收尾窗口（pending 兜底 TTL 25h），避免 events key 先于 reaper 超时处理
    # 过期，导致回放空窗。跨假期顺延的 deadline 由调用方传 retention 进一步延长。
    DEFAULT_RETENTION_SEC = 26 * 3600   # 26h

    def __init__(
        self,
        redis_client: redis.Redis | RedisCluster,
        async_redis_client: aioredis.Redis | AsyncRedisCluster | None = None,
        max_events_per_run: int = 10_000_000,
        cleanup_interval: int = 1800,
        retention_sec: int = DEFAULT_RETENTION_SEC,
        completed_ttl: int = COMPLETED_TTL,
        max_ttl: int = MAX_TTL,
        max_event_bytes: int = DEFAULT_MAX_EVENT_BYTES,
    ):
        super().__init__(
            max_events_per_run=max_events_per_run,
            cleanup_interval=cleanup_interval,
        )
        self.r = redis_client
        # 异步客户端用于 XREAD BLOCK 与 add_event_async 的 Lua 写入，避免在
        # FastAPI 事件循环中执行同步阻塞调用。其余短耗时 sync 操作（XRANGE 等）
        # 继续走 self.r，既保留与 agno EventsBuffer 同步接口的兼容性，也避免到处 await。
        # redis_client / async_redis_client 既可以是单机 Redis，也可以是 RedisCluster。
        self.ar = async_redis_client
        # 仅注册脚本，不在构造阶段访问 Redis；首次调用时由 redis-py 负责加载。
        self._add_event_script = self.r.register_script(_ADD_EVENT_LUA_SCRIPT)
        # reopen_run 的原子重开脚本（单次 Lua 内完成状态 check-and-flip）。
        self._reopen_run_script = self.r.register_script(_REOPEN_RUN_LUA_SCRIPT)
        # 终态写入的原子脚本（状态 + 哨兵 + 只延长不缩短的 TTL）。
        self._set_run_completed_script = self.r.register_script(
            _SET_RUN_COMPLETED_LUA_SCRIPT
        )
        # 异步客户端的 Lua 写入脚本（add_event_async 使用）。register_script 仅构造
        # AsyncScript 对象并计算 SHA，不发起网络请求，可安全地在 __init__ 中执行。
        self._async_add_event_script = (
            self.ar.register_script(_ADD_EVENT_LUA_SCRIPT)
            if async_redis_client is not None
            else None
        )
        # reopen_run 的异步脚本（areopen_run 使用），与同步版共用同一份 Lua。
        self._async_reopen_run_script = (
            self.ar.register_script(_REOPEN_RUN_LUA_SCRIPT)
            if async_redis_client is not None
            else None
        )
        # 终态写入的异步脚本（aset_run_completed 使用），与同步版共用同一份 Lua。
        self._async_set_run_completed_script = (
            self.ar.register_script(_SET_RUN_COMPLETED_LUA_SCRIPT)
            if async_redis_client is not None
            else None
        )
        self.retention_sec = retention_sec
        self.completed_ttl = completed_ttl
        self.max_ttl = max_ttl
        # 单条事件写入 Stream 的最大体积（字节），超阈值截断结果/内容字段，
        # 防御数字员工异常大事件撑爆单个 Stream key。
        self.max_event_bytes = max_event_bytes
        # 进程内 last_index 缓存：``get_last_index`` 在事件流热路径（agno
        # ``_arun_background_stream`` producer / ``continue_background_mixin._publish_event``）
        # 每事件被调用一次，用于推导 SSE event_index。直接走同步 HGET 会冻结事件循环
        # （与同步 ``add_event`` 同样的病）。这里在 ``add_event`` / ``add_event_async``
        # 成功写入后更新缓存，``get_last_index`` 优先读缓存，缓存未命中才 HGET。
        # 一致性前提：单进程内一个 run 只有本进程在写（producer 即写入者）；跨进程
        # 续跑/接管时新进程缓存未命中走 HGET，天然正确。容量有上限，淘汰最旧条目
        # （仅让被淘汰的 run 后续多一次 HGET，不影响正确性）。
        self._last_index_cache: "OrderedDict[str, int]" = OrderedDict()
        self._last_index_cache_max = 200_000

    def _cache_last_index(self, run_id: str, index: int) -> None:
        """写入 ``run_id`` 的 last_index 进程内缓存（仅缓存有效索引，负数/失败不缓存）。

        ``index < 0``（写入失败或尚未有事件）不缓存，使后续 ``get_last_index``
        继续走 HGET 获取真实状态。超容量上限时按 FIFO 淘汰最旧条目。
        """
        if index < 0:
            return
        self._last_index_cache[run_id] = index
        self._last_index_cache.move_to_end(run_id)
        if len(self._last_index_cache) > self._last_index_cache_max:
            self._last_index_cache.popitem(last=False)

    def _drop_last_index_cache(self, run_id: str) -> None:
        """清除 ``run_id`` 的 last_index 缓存（终态/清理时调用）。

        终态后该 run 可能被其他进程接管续跑写入新事件，清掉缓存让后续读取回源，
        避免返回陈旧索引（仅影响多一次 HGET）。
        """
        self._last_index_cache.pop(run_id, None)

    def _can_use_add_event_script(self, meta_key: str, stream_key: str) -> bool:
        """判断当前 Redis 客户端能否对两个 key 执行多 key Lua 脚本。"""
        if not isinstance(self.r, RedisCluster):
            return True
        try:
            return self.r.keyslot(meta_key) == self.r.keyslot(stream_key)
        except Exception:
            return False

    def _add_event_legacy(
        self,
        run_id: str,
        event: Union[RunOutputEvent, TeamRunOutputEvent, WorkflowRunOutputEvent],
        meta_key: str,
        stream_key: str,
    ) -> int:
        """使用旧的多命令路径写入跨 slot 的 Redis Cluster key。"""
        now = time.time()
        try:
            current_b = self.r.hget(meta_key, "status")
            current = _decode(current_b) if current_b else None
            pipe = self.r.pipeline()
            pipe.hsetnx(meta_key, "created_at", now)
            if current is None:
                pipe.hset(meta_key, "status", RunStatus.running.value)
            elif current == RunStatus.paused.value:
                pipe.hset(meta_key, "status", RunStatus.running.value)
            else:
                pipe.hsetnx(meta_key, "status", RunStatus.running.value)
            pipe.hincrby(meta_key, "next_index", 1)
            pipe.hset(meta_key, "last_updated", now)
            if current is None:
                # 在序列化和 XADD 前设置兜底 TTL；追加命令以保持索引结果的位置不变。
                pipe.expire(meta_key, self.max_ttl)
            results = pipe.execute()
            event_index = int(results[2]) - 1
        except Exception as e:
            log_warning(f"Redis meta update failed for run {run_id}: {e}")
            return -1

        try:
            event_dict = event_to_dict(event)
            event_dict.pop("model_provider_data", None)
            event_dict.pop("additional_input", None)
            # 兜底摘除远端回传的会话状态（主链路已在采集侧摘除，见 _drop_session_state）。
            event_dict = _drop_session_state(event_dict)
            ctx = _extract_context(event_dict)
            ctx_key = None
            if ctx:
                ctx_key, ctx_json = _cached_context_serialization(tuple(sorted(ctx.items())))
                try:
                    self.r.hsetnx(meta_key, ctx_key, ctx_json)
                except Exception:
                    ctx_key = None
                else:
                    event_dict = _strip_context(event_dict, ctx)

            event_data = _encode_event_payload(event_dict)
            if self.max_event_bytes > 0 and len(event_data) > self.max_event_bytes:
                event_data = _truncate_and_encode_event_payload(
                    event_dict, self.max_event_bytes
                )
            fields = {
                "idx": event_index,
                "kind": _event_kind(event),
                "data": event_data,
            }
            if ctx_key:
                fields["ctx"] = ctx_key
            self.r.xadd(
                stream_key,
                fields,
                maxlen=self.max_events_per_run,
                approximate=True,
            )
            # TTL 滑动刷新：与 Lua 分支同语义——活跃状态刷新、终态不动、只延长不缩短。
            # current 为状态变更前快照：None(新建)/running/paused 均为活跃状态。
            if current is None or current in (
                RunStatus.running.value,
                RunStatus.paused.value,
            ):
                self._refresh_ttl(meta_key, stream_key)
        except Exception as e:
            log_warning(f"Redis xadd failed for run {run_id}: {e}")
        self._cache_last_index(run_id, event_index)
        return event_index

    def _refresh_ttl(self, meta_key: str, stream_key: str) -> None:
        """把两个 key 的 TTL 滑动延长到 ``max_ttl``（只延长不缩短）。

        与 Lua 脚本中的 TTL 刷新分支语义一致：剩余 TTL 落后目标不超过 60 秒时
        跳过（EXPIRE 是写操作，抑制高频路径的重复刷新）；PTTL 返回 -1（无 TTL）
        或 -2（key 不存在）视为需要写入兜底 TTL。
        仅用于跨 slot 的 legacy 写入路径——Lua 路径已在脚本内原子完成刷新。
        """
        refresh_floor_ms = self.max_ttl * 1000 - 60_000
        try:
            pipe = self.r.pipeline()
            pipe.pttl(meta_key)
            pipe.pttl(stream_key)
            meta_remain, stream_remain = pipe.execute()
            pipe = self.r.pipeline()
            need_expire = False
            if meta_remain is None or meta_remain < refresh_floor_ms:
                pipe.expire(meta_key, self.max_ttl)
                need_expire = True
            if stream_remain is None or stream_remain < refresh_floor_ms:
                pipe.expire(stream_key, self.max_ttl)
                need_expire = True
            if need_expire:
                pipe.execute()
        except Exception as e:
            log_warning(f"Redis TTL refresh failed for {meta_key}: {e}")

    # ---------- 写入 ----------
    def add_event(
        self,
        run_id: str,
        event: Union[RunOutputEvent, TeamRunOutputEvent, WorkflowRunOutputEvent],
    ) -> int:
        """通过一次 Lua 请求写入事件并更新元数据。

        活跃状态（新建 / running / paused）下每次写入滑动刷新 max_ttl 兜底 TTL，
        防止超长 run 中途 key 过期丢失事件回放；进程崩溃等场景下自最后一次写入
        起 max_ttl 后 Redis 自动清理，不会永久残留。终态 key 不刷新，保留
        set_run_completed 已设置的短 TTL。后续 set_run_completed 会按实际状态
        （终态 60s / paused 26h）重新覆写 TTL。
        """
        meta_key = self.META_KEY.format(run_id=run_id)
        stream_key = self.EVENT_KEY.format(run_id=run_id)
        now = time.time()
        if not self._can_use_add_event_script(meta_key, stream_key):
            return self._add_event_legacy(run_id, event, meta_key, stream_key)
        try:
            # 提取公共上下文快照，并写入 agno:run:{run_id} 的 ctx:<hash> 字段。
            event_dict = event_to_dict(event)
            # 移除 model_provider_data 和 additional_input 字段，
            # 这两个字段体积大且对回放/SSE 订阅没有意义，不写入 Redis Stream。
            event_dict.pop("model_provider_data", None)
            event_dict.pop("additional_input", None)
            # 兜底摘除远端回传的会话状态（主链路已在采集侧摘除，见 _drop_session_state）。
            event_dict = _drop_session_state(event_dict)
            ctx = _extract_context(event_dict)
            ctx_key = None
            ctx_json = ""
            if ctx:
                ctx_key, ctx_json = _cached_context_serialization(tuple(sorted(ctx.items())))
                event_dict = _strip_context(event_dict, ctx)

            # 体积上限防御：先按最终写入形态（缩写 + 紧凑 JSON）编码一次，
            # 用真实字节数判定；只有超限才截断重编码（低频路径）。
            # 截断必须在 _alias_keys 之前——白名单按原始 key 名匹配。
            event_data = _encode_event_payload(event_dict)
            if self.max_event_bytes > 0 and len(event_data) > self.max_event_bytes:
                event_data = _truncate_and_encode_event_payload(
                    event_dict, self.max_event_bytes
                )

            event_index = self._add_event_script(
                keys=[meta_key, stream_key],
                args=[
                    now,
                    self.max_ttl,
                    self.max_events_per_run,
                    RunStatus.running.value,
                    RunStatus.paused.value,
                    ctx_key or "",
                    ctx_json,
                    _event_kind(event),
                    event_data,
                ],
            )
            event_index = int(event_index)
            self._cache_last_index(run_id, event_index)
            return event_index
        except Exception as e:
            log_warning(f"Redis add_event script failed for run {run_id}: {e}")
            return -1

    async def add_event_async(
        self,
        run_id: str,
        event: Union[RunOutputEvent, TeamRunOutputEvent, WorkflowRunOutputEvent],
    ) -> int:
        """异步版本：使用异步 Redis 客户端 (self.ar) 执行 Lua 写入，不阻塞 event loop。

        语义与 ``add_event`` 完全一致（同一份 Lua 脚本、同一套事件预处理），
        仅把 Redis 网络 I/O 从同步客户端换到异步客户端，避免在 FastAPI 事件循环
        中执行同步阻塞调用。动机与 ``aget_events`` 相同：此前写侧漏了 async 版本，
        同步 ``add_event`` 的 Redis round-trip 会冻结事件循环，成为远端 SSE 断连
        （incomplete chunked read）的候选根因。

        ``self.ar`` 未配置时退回同步 ``add_event``（阻塞但保证不丢事件），
        与 ``aget_events`` 的降级策略一致。

        Returns:
            写入的 event_index；失败返回 -1（与 ``add_event`` 一致）。
        """
        meta_key = self.META_KEY.format(run_id=run_id)
        stream_key = self.EVENT_KEY.format(run_id=run_id)
        now = time.time()
        if self.ar is None:
            # 异步客户端未配置（极端情况），退回同步版本作为降级路径。
            return self.add_event(run_id, event)
        try:
            # 提取公共上下文快照，并写入 agno:run:{run_id} 的 ctx:<hash> 字段。
            event_dict = event_to_dict(event)
            # 移除 model_provider_data 和 additional_input 字段，
            # 这两个字段体积大且对回放/SSE 订阅没有意义，不写入 Redis Stream。
            event_dict.pop("model_provider_data", None)
            event_dict.pop("additional_input", None)
            # 兜底摘除远端回传的会话状态（主链路已在采集侧摘除，见 _drop_session_state）。
            event_dict = _drop_session_state(event_dict)
            ctx = _extract_context(event_dict)
            ctx_key = None
            ctx_json = ""
            if ctx:
                ctx_key, ctx_json = _cached_context_serialization(tuple(sorted(ctx.items())))
                event_dict = _strip_context(event_dict, ctx)

            # 体积上限防御：先按最终写入形态编码一次，用真实字节数判定；
            # 只有超限才截断重编码。截断与重编码是 CPU 密集操作（二分每步一次
            # 全量序列化），放线程执行避免冻结事件循环。
            # （同步 add_event 的调用方均为暂停/取消等低频路径，无需线程卸载。）
            event_data = _encode_event_payload(event_dict)
            if self.max_event_bytes > 0 and len(event_data) > self.max_event_bytes:
                event_data = await asyncio.to_thread(
                    _truncate_and_encode_event_payload,
                    event_dict,
                    self.max_event_bytes,
                )

            event_index = await self._async_add_event_script(
                keys=[meta_key, stream_key],
                args=[
                    now,
                    self.max_ttl,
                    self.max_events_per_run,
                    RunStatus.running.value,
                    RunStatus.paused.value,
                    ctx_key or "",
                    ctx_json,
                    _event_kind(event),
                    event_data,
                ],
            )
            event_index = int(event_index)
            self._cache_last_index(run_id, event_index)
            return event_index
        except Exception as e:
            log_warning(f"Redis add_event_async script failed for run {run_id}: {e}")
            return -1

    # ---------- 读取 ----------
    def get_events(
        self, run_id: str, last_event_index: Optional[int] = None
    ) -> List[Tuple[int, Any]]:
        """读取并返回回放事件。

        使用分批 XRANGE 逐批拉取事件，每批最多
        :data:`_GET_EVENTS_XRANGE_BATCH_SIZE` 条，避免 Stream 中事件
        数量过多时一次性拉取全部数据导致 Redis 阻塞和内存暴涨。

        返回列表中每个元素均为 :class:`_ReplayEventsWrapper` 打包对象
        （其 ``to_dict()`` 输出 ``event: replay_events``）。
        """
        stream_key = self.EVENT_KEY.format(run_id=run_id)
        start = (last_event_index + 1) if last_event_index is not None else 0
        out: List[Tuple[int, Any]] = []
        contexts: dict[str, dict] = {}

        # 分批 XRANGE 游标，"(" 前缀表示 exclusive，避免重复拉取上批最后一条
        cursor = "-"
        batch_size = _GET_EVENTS_XRANGE_BATCH_SIZE

        while True:
            try:
                entries = self.r.xrange(stream_key, min=cursor, count=batch_size)
            except Exception as e:
                log_warning(f"Redis xrange failed for run {run_id}: {e}")
                return _PackedEventList()
            if not entries:
                break

            # 先解码本批条目并收集需要的上下文快照 key
            decoded_entries: List[Tuple[Any, dict]] = []
            batch_ctx_keys: set[str] = set()
            for _msg_id, fields in entries:
                f = {_decode(k): _decode(v) for k, v in fields.items()}
                decoded_entries.append((_msg_id, f))
                if f.get("kind") == _SENTINEL_KIND:
                    continue
                ctx_key = f.get("ctx")
                if ctx_key and ctx_key not in contexts:
                    batch_ctx_keys.add(ctx_key)

            # 批量预取上下文快照
            if batch_ctx_keys:
                self._prefetch_contexts_sync(run_id, batch_ctx_keys, contexts)

            # 逐条反序列化
            for _msg_id, f in decoded_entries:
                # 跳过终态写入的哨兵 entry
                if f.get("kind") == _SENTINEL_KIND:
                    continue
                try:
                    idx = int(f["idx"])
                except (KeyError, ValueError):
                    continue
                if idx < start:
                    continue
                try:
                    event_dict = _unalias_keys(json.loads(f["data"]))
                    ctx_key = f.get("ctx")
                    if ctx_key:
                        ctx = self._get_context(run_id, ctx_key, contexts)
                        if ctx:
                            event_dict = _merge_context(event_dict, ctx)
                    event_obj = _deserialize_event(
                        f.get("kind", "agent"), event_dict
                    )
                except Exception as e:
                    log_warning(
                        f"Failed to deserialize event idx={idx} run={run_id}: {e}"
                    )
                    continue
                out.append((idx, event_obj))

            # 更新游标为当前批次最后一条的 message ID（exclusive），进入下一批
            last_id = entries[-1][0]
            cursor = f"({_decode(last_id)}"

            # 若本批返回量小于 batch_size，说明 Stream 已读完，退出循环
            if len(entries) < batch_size:
                break

        # 回放路径合并：对连续 RunContent / TeamRunContent 做收敛，
        # 显著减少跨进程重连时推送给客户端的事件条数。
        if out:
            out = _merge_consecutive_content_events(out)
        # 回放路径合并：对连续 RemoteAgentHITLHeartbeat 做收敛，
        # 避免长时间 HITL 等待后重连推送几十条无效心跳。
        if out:
            out = _merge_consecutive_heartbeat_events(out)
        # 回放路径打包：将合并后的事件按每 100 条一批包装成 replay_events 事件，
        # 去除冗余字段，减少 SSE/WebSocket 消息数量。
        if out:
            out = _pack_into_replay_events(out)
        return _PackedEventList(out)

    async def aget_events(
        self, run_id: str, last_event_index: Optional[int] = None
    ) -> List[Tuple[int, Any]]:
        """异步版本：使用异步 Redis 客户端 (self.ar) 执行 xrange 读取，不阻塞 event loop。

        设计考量：10 万+ 事件的 stream 全量读取可能耗时超过 1 秒。本方法把
        Redis 网络 I/O 放到异步 Redis 客户端，让出 event loop 给 SSE 推送、
        HTTP 请求和其他协程继续响应。反序列化 / 合并 / 打包步骤是 CPU bound，
        但在 10 万条量级下通常毫秒级完成，无需额外处理。

        与 ``get_events`` 的差异：
        - 使用 ``self.ar.xrange()``（异步 Redis 客户端）替代 ``self.r.xrange()``
        - 若 ``self.ar`` 未配置，退回同步 ``get_events`` 作为降级路径

        Returns:
            与 get_events 相同结构的 _PackedEventList。
        """
        events, _ = await self.aget_events_with_cursor(run_id, last_event_index)
        return events

    async def aiter_replay_pages(
        self,
        run_id: str,
        last_event_index: Optional[int] = None,
        page_size: int = _REPLAY_PAGE_SIZE,
    ) -> AsyncIterator["_PackedEventList"]:
        """按页读取回放事件：读一页、合并、打包、立即产出。

        与 :meth:`aget_events` 的事件内容、顺序与 ``event_index`` 语义一致，差别只在
        时机：本方法不把整个 Stream 处理完再返回，因此首个数据页的延迟只与**游标位置与
        页大小**有关，不与整段事件总量线性相关。这是 ``/resume`` 首帧延迟问题的根治点
        （全量回放在 54 万条事件时约 11 秒才开始发帧）。

        注意（不是"只与页大小有关"）：游标仍从 Stream 起点顺序推进（XRANGE 从 ``-``
        开始），客户端游标很靠后时仍要逐条解码并丢弃游标之前的条目，这部分成本仍是
        O(游标前的条目数)。

        合并边界：内容增量与心跳的合并在每页末尾冲刷。跨页的连续内容会拆成两条
        ``replay_events``（客户端按序拼接即可），段内 ``event_index`` 取该段最后一条。
        该差异只影响"合并后的条数"，不改变事件顺序，也不改变客户端 ack 语义：每条回放
        事件的 ``event_index`` 仍是其覆盖的最后一条原始事件的序号。

        代价：整段回放的 XRANGE 次数从 ``ceil(N/10000)`` 提到 ``ceil(N/1000)``
        （9 万条约多 80 次异步往返，毫秒级）。

        Args:
            run_id: run 标识。
            last_event_index: 客户端已收到的最大事件序号；None 表示从头回放。
            page_size: 单页读取的原始事件条数上限。

        Yields:
            ``_PackedEventList``：本页合并、打包后的事件列表（元素为
            ``replay_events`` 包装器），按事件顺序逐页产出。
        """
        if self.ar is None:
            # 异步客户端未配置（未启用 Redis 的降级形态）：退回同步一次性读取。
            packed = self.get_events(run_id, last_event_index)
            if packed:
                yield packed
            return

        stream_key = self.EVENT_KEY.format(run_id=run_id)
        start = (last_event_index + 1) if last_event_index is not None else 0
        contexts: dict[str, dict] = {}
        # 跨页沿用的包装器 session_id（见下方打包处说明）。
        last_session_id = ""
        # 分批 XRANGE 游标，"(" 前缀表示 exclusive，避免重复拉取上批最后一条。
        cursor_arg = "-"

        while True:
            try:
                entries = await self.ar.xrange(
                    stream_key, min=cursor_arg, count=page_size
                )
            except Exception as e:  # noqa: BLE001 - 单页失败即结束回放，已产出的页不受影响
                log_warning(f"Redis async xrange failed for run {run_id}: {e}")
                return
            if not entries:
                return

            # 先解码本页字段并预取缺失的上下文快照，再逐条反序列化。
            decoded_fields: List[dict] = []
            page_ctx_keys: set[str] = set()
            for _msg_id, fields in entries:
                f = {_decode(k): _decode(v) for k, v in fields.items()}
                if f.get("kind") == _SENTINEL_KIND:
                    continue
                decoded_fields.append(f)
                ctx_key = f.get("ctx")
                if ctx_key and ctx_key not in contexts:
                    page_ctx_keys.add(ctx_key)
            if page_ctx_keys:
                await self._aprefetch_contexts(run_id, page_ctx_keys, contexts)

            page_events: List[Tuple[int, Any]] = []
            for f in decoded_fields:
                try:
                    idx = int(f["idx"])
                except (KeyError, ValueError):
                    continue
                if idx < start:
                    continue
                try:
                    event_dict = _unalias_keys(json.loads(f["data"]))
                    ctx_key = f.get("ctx")
                    if ctx_key:
                        ctx = await self._aget_context(run_id, ctx_key, contexts)
                        if ctx:
                            event_dict = _merge_context(event_dict, ctx)
                    event_obj = _deserialize_event(
                        f.get("kind", "agent"), event_dict
                    )
                except Exception as e:  # noqa: BLE001 - 单条坏事件跳过，回放继续
                    log_warning(
                        f"Failed to deserialize event idx={idx} run={run_id}: {e}"
                    )
                    continue
                page_events.append((idx, event_obj))

            # 游标推进到本页最后一条（含哨兵），下一批从它之后继续。
            cursor_arg = f"({_decode(entries[-1][0])}"

            if page_events:
                # 合并与打包都只作用于本页：跨页边界会切开合并段，见 docstring。
                page_events = _merge_consecutive_content_events(page_events)
                page_events = _merge_consecutive_heartbeat_events(page_events)
                # 包装器 session_id 跨页沿用上一页的非空值：某一页的事件恰好都不带
                # session_id 时（身份字段被抽进 ctx 且 ctx 快照缺失），不会输出空串。
                page_session_id = _extract_session_id(page_events) or last_session_id
                if page_session_id:
                    last_session_id = page_session_id
                packed = _pack_into_replay_events(
                    page_events, session_id=page_session_id
                )
                if packed:
                    yield _PackedEventList(packed)

            # 本批返回量小于 page_size，说明 Stream 已读完。
            if len(entries) < page_size:
                return

    async def aget_events_with_cursor(
        self, run_id: str, last_event_index: Optional[int] = None
    ) -> Tuple[List[Tuple[int, Any]], Optional[bytes | str]]:
        """回放事件，并返回本次扫描结束时的 Stream 游标。

        游标（最后一条被扫描 entry 的 message id）用于把"回放快照"与"实时 XREAD"
        无缝接起来：:meth:`aread_event_batch` 从该 id 之后继续读，则"扫描结束 →
        实时读取开始"之间写入的事件既不会漏（id 之后写入的都被 XREAD 捕获）也
        不会重（回放前缀的重叠由 event_index 去重吸收）。这也是替代旧订阅管理器
        "``subscribe`` 用 XREVRANGE 解析 ``$``"的关键：游标来自同一次扫描，不再
        存在"先解析游标、后扫描"的窗口。

        Args:
            run_id: run 标识。
            last_event_index: 客户端已消费到的序号（回放下限）。

        Returns:
            ``(事件列表, 游标)``。游标为 ``None`` 表示 Stream 当前为空（或异步客户端
            不可用），调用方从 Stream 起点开始实时读取即可。
        """
        if self.ar is None:
            # 异步客户端未配置（极端情况），退回同步版本作为降级路径
            return self.get_events(run_id, last_event_index), None

        stream_key = self.EVENT_KEY.format(run_id=run_id)
        start = (last_event_index + 1) if last_event_index is not None else 0
        out: List[Tuple[int, Any]] = []
        contexts: dict[str, dict] = {}
        cursor: Optional[bytes | str] = None

        # 分批 XRANGE 游标，"(" 前缀表示 exclusive，避免重复拉取上批最后一条
        cursor_arg = "-"
        batch_size = _GET_EVENTS_XRANGE_BATCH_SIZE

        while True:
            try:
                entries = await self.ar.xrange(
                    stream_key, min=cursor_arg, count=batch_size
                )
            except Exception as e:
                log_warning(f"Redis async xrange failed for run {run_id}: {e}")
                return _PackedEventList(), cursor
            if not entries:
                break

            # 先解码本批条目并收集需要的上下文快照 key
            decoded_entries: List[Tuple[Any, dict]] = []
            batch_ctx_keys: set[str] = set()
            for _msg_id, fields in entries:
                f = {_decode(k): _decode(v) for k, v in fields.items()}
                decoded_entries.append((_msg_id, f))
                if f.get("kind") == _SENTINEL_KIND:
                    continue
                ctx_key = f.get("ctx")
                if ctx_key and ctx_key not in contexts:
                    batch_ctx_keys.add(ctx_key)

            # 批量预取上下文快照
            if batch_ctx_keys:
                await self._aprefetch_contexts(run_id, batch_ctx_keys, contexts)

            # 逐条反序列化
            for _msg_id, f in decoded_entries:
                # 跳过 set_run_completed 写入的哨兵 entry
                if f.get("kind") == _SENTINEL_KIND:
                    continue
                try:
                    idx = int(f["idx"])
                except (KeyError, ValueError):
                    continue
                if idx < start:
                    continue
                try:
                    event_dict = _unalias_keys(json.loads(f["data"]))
                    ctx_key = f.get("ctx")
                    if ctx_key:
                        ctx = await self._aget_context(run_id, ctx_key, contexts)
                        if ctx:
                            event_dict = _merge_context(event_dict, ctx)
                    event_obj = _deserialize_event(
                        f.get("kind", "agent"), event_dict
                    )
                except Exception as e:
                    log_warning(
                        f"Failed to deserialize event idx={idx} run={run_id}: {e}"
                    )
                    continue
                out.append((idx, event_obj))

            # 更新游标为当前批次最后一条的 message ID（exclusive），进入下一批
            last_id = entries[-1][0]
            cursor = last_id
            cursor_arg = f"({_decode(last_id)}"

            # 若本批返回量小于 batch_size，说明 Stream 已读完，退出循环
            if len(entries) < batch_size:
                break

        # 回放路径合并：对连续 RunContent / TeamRunContent 做收敛，
        # 显著减少跨进程重连时推送给客户端的事件条数。
        if out:
            out = _merge_consecutive_content_events(out)
        # 回放路径合并：对连续 RemoteAgentHITLHeartbeat 做收敛，
        # 避免长时间 HITL 等待后重连推送几十条无效心跳。
        if out:
            out = _merge_consecutive_heartbeat_events(out)
        # 回放路径打包：将合并后的事件按每 100 条一批包装成 replay_events 事件，
        # 去除冗余字段，减少 SSE/WebSocket 消息数量。
        if out:
            out = _pack_into_replay_events(out)
        return _PackedEventList(out), cursor

    async def aread_event_batch(
        self,
        run_id: str,
        start_redis_id: Optional[bytes | str],
        *,
        block_ms: Optional[int] = None,
        count: int = 100,
    ) -> "StreamEventBatch":
        """从 ``start_redis_id`` 之后读一批事件，供实时 tail 消费。

        读到的原始 entry 由本方法完成"别名键还原 + 上下文快照合并 + 反序列化"，
        即复用缓冲自身的载荷格式（这些私有实现不外露，故实时读取留在缓冲类上，
        而不是另起模块）。

        Args:
            run_id: run 标识。
            start_redis_id: 起始游标（exclusive）。``None`` 表示从 Stream 起点读。
                通常由 :meth:`aget_events_with_cursor` 的回放游标传入。
            block_ms: XREAD BLOCK 毫秒数；``None`` 为非阻塞读取（排空场景）。
            count: 单次最多读取的 entry 数。

        Returns:
            :class:`StreamEventBatch`：解码后的事件、是否读到终态哨兵、以及本批最后
            一条 entry 的 message id（无新条目时原样返回 ``start_redis_id``）。
        """
        if self.ar is None:
            return StreamEventBatch([], False, start_redis_id)
        stream_key = self.EVENT_KEY.format(run_id=run_id)
        # XREAD 不接受 None 作为 id：回放时 Stream 为空（游标 None）等价于"从起点读"。
        from_id: bytes | str = start_redis_id if start_redis_id is not None else "0"
        try:
            result = await self.ar.xread({stream_key: from_id}, block=block_ms, count=count)
        except Exception as e:  # noqa: BLE001 - 读失败按"本批无数据"处理，由调用方兜底
            log_warning(f"Redis xread failed for run {run_id}: {e}")
            return StreamEventBatch([], False, start_redis_id)
        return await self._adecode_stream_entries(run_id, result, start_redis_id)

    async def _adecode_stream_entries(
        self,
        run_id: str,
        result: Any,
        start_redis_id: Optional[bytes | str],
    ) -> "StreamEventBatch":
        """把一次 XREAD 结果解码成 :class:`StreamEventBatch`（含 ctx 快照合并）。"""
        if not result:
            return StreamEventBatch([], False, start_redis_id)

        decoded: List[dict] = []
        saw_sentinel = False
        last_id: Optional[bytes | str] = start_redis_id
        need_ctx: set[str] = set()
        for _stream_name, stream_entries in result:
            for msg_id, fields in stream_entries:
                last_id = msg_id
                f = {_decode(k): _decode(v) for k, v in fields.items()}
                decoded.append(f)
                if f.get("kind") == _SENTINEL_KIND:
                    saw_sentinel = True
                    continue
                ctx_key = f.get("ctx")
                if ctx_key:
                    need_ctx.add(ctx_key)

        contexts: dict[str, dict] = {}
        if need_ctx:
            await self._aprefetch_contexts(run_id, need_ctx, contexts)

        # 实时读取的消费方（``RedisBufferEventStream.tail``）最终只需要 SSE 文本：
        # 高频内容事件直接由字典出帧（``_frame_event``，跳过 from_dict + to_dict），
        # 其它事件与该函数内的回退分支仍产出事件对象，由 ``_to_sse`` 统一格式化。
        events: List[Tuple[int, Any]] = []
        for f in decoded:
            if f.get("kind") == _SENTINEL_KIND:
                continue
            try:
                idx = int(f["idx"])
            except (KeyError, ValueError):
                continue
            try:
                event_dict = _unalias_keys(json.loads(f["data"]))
                ctx_key = f.get("ctx")
                if ctx_key:
                    ctx = await self._aget_context(run_id, ctx_key, contexts)
                    if ctx:
                        event_dict = _merge_context(event_dict, ctx)
                payload = _frame_event(
                    event_dict, f.get("kind", "agent"), idx, run_id
                )
            except Exception as e:
                log_warning(
                    f"Failed to deserialize live event idx={idx} run={run_id}: {e}"
                )
                continue
            events.append((idx, payload))
        return StreamEventBatch(events, saw_sentinel, last_id)

    def get_event_count(self, run_id: str) -> int:
        """返回实际的非哨兵事件数量。

        使用 ``next_index`` 而非 ``xlen`` 计数，因为 ``xlen`` 会包含
        :meth:`RedisEventsBuffer.set_run_completed` 写入的哨兵条目，
        导致重连时前端看到的 ``current_event_count`` 比实际事件数多 1。
        """
        last = self.get_last_index(run_id)
        return last + 1 if last >= 0 else 0

    def get_last_index(self, run_id: str) -> int:
        # 热路径优先读进程内缓存，避免每事件一次同步 HGET 冻结事件循环。
        # 缓存仅由本进程的 add_event/add_event_async 成功写入时更新，与 Redis
        # 的 next_index 保持一致；跨进程续跑/接管时本进程缓存未命中走 HGET。
        cached = self._last_index_cache.get(run_id)
        if cached is not None:
            return cached
        try:
            v = self.r.hget(self.META_KEY.format(run_id=run_id), "next_index")
        except Exception:
            return -1
        if v is None:
            return -1
        n = int(_decode(v))
        index = n - 1 if n > 0 else -1
        # 仅缓存有效索引；-1（尚无事件）不缓存，下次仍走 HGET 获取真实状态。
        self._cache_last_index(run_id, index)
        return index

    def get_run_status(self, run_id: str) -> Optional[RunStatus]:
        try:
            s = self.r.hget(self.META_KEY.format(run_id=run_id), "status")
        except Exception:
            return None
        if s is None:
            return None
        try:
            return RunStatus(_decode(s))
        except ValueError:
            return None

    async def aget_run_status(self, run_id: str) -> Optional[RunStatus]:
        """``get_run_status`` 的异步孪生版本（``self.ar`` HGET）。

        与同步版一致：未知/无法解析/读取失败一律返回 None。框架的
        ``/resume`` 路径判定与实时 tail 的空闲终态探测都会 await 本方法。
        """
        if self.ar is None:
            return self.get_run_status(run_id)
        try:
            s = await self.ar.hget(self.META_KEY.format(run_id=run_id), "status")
        except Exception:
            return None
        if s is None:
            return None
        try:
            return RunStatus(_decode(s))
        except ValueError:
            return None

    async def aget_last_index(self, run_id: str) -> int:
        """``get_last_index`` 的异步孪生版本。

        进程内缓存（由本进程 add_event / add_event_async 写入时更新）优先，
        缓存未命中才走异步 HGET，避免热路径每事件一次 Redis 往返。
        """
        cached = self._last_index_cache.get(run_id)
        if cached is not None:
            return cached
        if self.ar is None:
            return self.get_last_index(run_id)
        try:
            v = await self.ar.hget(self.META_KEY.format(run_id=run_id), "next_index")
        except Exception:
            return -1
        if v is None:
            return -1
        n = int(_decode(v))
        index = n - 1 if n > 0 else -1
        self._cache_last_index(run_id, index)
        return index

    async def aget_event_count(self, run_id: str) -> int:
        """``get_event_count`` 的异步孪生版本（口径与同步版一致：next_index）。"""
        last = await self.aget_last_index(run_id)
        return last + 1 if last >= 0 else 0

    def get_physical_event_count(self, run_id: str) -> int:
        """返回事件 Stream 的实际 entry 数（含终态哨兵）；探测失败返回 -1。

        与 :meth:`get_event_count` 的 ``next_index`` 口径不同：``next_index``
        来自 ``agno:run`` 元数据，只删掉 ``agno:events`` Stream 而保留元数据时
        它仍然大于 0。回放 PATH 2 用它识别"元数据残留但事件已无"的流，进而
        回退数据库，而不是先发一个声称有事件的 meta、再产出 0 帧。
        """
        try:
            return int(self.r.xlen(self.EVENT_KEY.format(run_id=run_id)))
        except Exception:
            return -1

    async def aget_physical_event_count(self, run_id: str) -> int:
        """``get_physical_event_count`` 的异步版本。"""
        try:
            return int(await self.ar.xlen(self.EVENT_KEY.format(run_id=run_id)))
        except Exception:
            return -1

    # ---------- 上下文快照 ----------
    def _prefetch_contexts_sync(
        self, run_id: str, ctx_keys: set[str], contexts: dict[str, dict]
    ) -> None:
        """批量预取上下文快照到本地缓存（同步版本）。"""
        if not ctx_keys:
            return
        try:
            values = self.r.hmget(
                self.META_KEY.format(run_id=run_id), list(ctx_keys)
            )
        except Exception:
            return
        for ctx_key, v in zip(ctx_keys, values):
            if v is not None:
                try:
                    contexts[ctx_key] = json.loads(_decode(v))
                except Exception:
                    continue

    async def _aprefetch_contexts(
        self, run_id: str, ctx_keys: set[str], contexts: dict[str, dict]
    ) -> None:
        """批量预取上下文快照到本地缓存（异步版本）。"""
        if not ctx_keys or self.ar is None:
            return
        try:
            values = await self.ar.hmget(
                self.META_KEY.format(run_id=run_id), list(ctx_keys)
            )
        except Exception:
            return
        for ctx_key, v in zip(ctx_keys, values):
            if v is not None:
                try:
                    contexts[ctx_key] = json.loads(_decode(v))
                except Exception:
                    continue

    def _get_context(
        self, run_id: str, ctx_key: str, contexts: dict[str, dict]
    ) -> Optional[dict]:
        """从本地缓存或 Redis 获取单个上下文快照（同步版本）。"""
        if ctx_key in contexts:
            return contexts[ctx_key]
        try:
            v = self.r.hget(self.META_KEY.format(run_id=run_id), ctx_key)
        except Exception:
            return None
        if v is None:
            return None
        try:
            ctx = json.loads(_decode(v))
        except Exception:
            return None
        contexts[ctx_key] = ctx
        return ctx

    async def _aget_context(
        self, run_id: str, ctx_key: str, contexts: dict[str, dict]
    ) -> Optional[dict]:
        """从本地缓存或 Redis 获取单个上下文快照（异步版本）。"""
        if ctx_key in contexts:
            return contexts[ctx_key]
        if self.ar is None:
            return self._get_context(run_id, ctx_key, contexts)
        try:
            v = await self.ar.hget(self.META_KEY.format(run_id=run_id), ctx_key)
        except Exception:
            return None
        if v is None:
            return None
        try:
            ctx = json.loads(_decode(v))
        except Exception:
            return None
        contexts[ctx_key] = ctx
        return ctx

    # ---------- 状态变更 / 清理 ----------
    # agno 3.x 起框架通过 ``get_event_stream()``（默认 InMemoryEventStream，内部即
    # 本对象）调用 register_run / set_run_status / reopen_run 预登记 run 状态。
    # 基类实现写进程内 ``run_metadata`` 字典：多 pod 下 A pod 预登记的
    # PENDING/RUNNING 状态 B pod 读不到（``get_run_status`` 走 Redis），排队等并发
    # 槽位的 run 在别的 pod 上重连会被判成"不存在"。因此这三个方法改写 Redis 元数据
    # 哈希，与 add_event / set_run_completed / get_run_status 共用同一份存储。
    def register_run(self, run_id: str, status: RunStatus = RunStatus.pending) -> None:
        """在 Redis 中预登记 run 状态，使其在任何事件写入前即可被跨进程读到。

        ``HSETNX`` 语义：已有状态不被覆盖（与基类"仅在 run_id 不存在时建元数据"
        一致），只补 created_at / last_updated 并设置兜底 TTL。

        Args:
            run_id: run ID。
            status: 预登记状态，缺省为 pending。
        """
        meta_key = self.META_KEY.format(run_id=run_id)
        now = time.time()
        try:
            pipe = self.r.pipeline()
            pipe.hsetnx(meta_key, "created_at", now)
            pipe.hsetnx(meta_key, "status", status.value)
            pipe.hset(meta_key, "last_updated", now)
            pipe.expire(meta_key, self.max_ttl)
            pipe.execute()
        except Exception as e:  # noqa: BLE001 - 预登记失败不阻断 run
            log_warning(f"Failed to register run {run_id} in Redis: {e}")

    def set_run_status(self, run_id: str, status: RunStatus) -> None:
        """更新 Redis 中已登记 run 的状态（如排队获得槽位后的 PENDING → RUNNING）。

        与基类一致：未登记的 run 不做隐式创建，避免把无关 run 写进缓冲。

        Args:
            run_id: run ID。
            status: 目标状态。
        """
        meta_key = self.META_KEY.format(run_id=run_id)
        try:
            if not self.r.exists(meta_key):
                return
            pipe = self.r.pipeline()
            pipe.hset(meta_key, mapping={"status": status.value, "last_updated": time.time()})
            pipe.expire(meta_key, self.max_ttl)
            pipe.execute()
        except Exception as e:  # noqa: BLE001 - 状态更新失败不阻断 run
            log_warning(f"Failed to set run {run_id} status in Redis: {e}")

    async def aregister_run(
        self, run_id: str, status: RunStatus = RunStatus.pending
    ) -> None:
        """``register_run`` 的异步孪生版本（走 ``self.ar``，不阻塞事件循环）。

        语义与同步版完全一致（同为 HSETNX，已有状态不被覆盖）。框架的
        ``/runs`` 后台生产者、``/resume`` 与续跑辅助都会 ``await`` 本方法。
        """
        if self.ar is None:
            self.register_run(run_id, status)
            return
        meta_key = self.META_KEY.format(run_id=run_id)
        now = time.time()
        try:
            pipe = self.ar.pipeline()
            pipe.hsetnx(meta_key, "created_at", now)
            pipe.hsetnx(meta_key, "status", status.value)
            pipe.hset(meta_key, "last_updated", now)
            pipe.expire(meta_key, self.max_ttl)
            await pipe.execute()
        except Exception as e:  # noqa: BLE001 - 预登记失败不阻断 run
            log_warning(f"Failed to register run {run_id} in Redis (async): {e}")

    async def aset_run_status(self, run_id: str, status: RunStatus) -> None:
        """``set_run_status`` 的异步孪生版本。

        与同步版一致：未登记的 run 不做隐式创建，避免把无关 run 写进缓冲。
        """
        if self.ar is None:
            self.set_run_status(run_id, status)
            return
        meta_key = self.META_KEY.format(run_id=run_id)
        try:
            if not await self.ar.exists(meta_key):
                return
            pipe = self.ar.pipeline()
            pipe.hset(meta_key, mapping={"status": status.value, "last_updated": time.time()})
            pipe.expire(meta_key, self.max_ttl)
            await pipe.execute()
        except Exception as e:  # noqa: BLE001 - 状态更新失败不阻断 run
            log_warning(f"Failed to set run {run_id} status in Redis (async): {e}")

    def reopen_run(
        self,
        run_id: str,
        include_error: bool = False,
        floor: int | None = None,
    ) -> bool:
        """原子地把 PAUSED（``include_error`` 时含 ERROR）的 run 重开为 PENDING。

        语义对齐 ``agno.os.managers.EventsBuffer.reopen_run``：状态缺失（key 过期或
        进程重启）时同样重开并重建元数据；``floor`` 用于把事件序号计数器抬到
        ``floor + 1``，避免续跑的事件索引从 0 重新开始、被持有暂停事件索引的重连
        客户端去重掉。

        Args:
            run_id: run ID。
            include_error: 是否把 ERROR 也视为可重开（worker 重投递变体）。
            floor: 序号计数器下限；None 表示不变更。

        Returns:
            bool: 是否发生重开；当前状态不允许重开时返回 False。
        """
        reopenable = (
            (RunStatus.paused, RunStatus.error, RunStatus.pending)
            if include_error
            else (RunStatus.paused, RunStatus.pending)
        )
        try:
            result = self._reopen_run_script(
                keys=[self.META_KEY.format(run_id=run_id)],
                args=[
                    time.time(),
                    self.max_ttl,
                    RunStatus.pending.value,
                    ",".join(status.value for status in reopenable),
                    "" if floor is None else int(floor),
                ],
            )
            reopened = int(result) == 1
        except Exception as e:  # noqa: BLE001 - 重开失败按"未重开"处理
            log_warning(f"Failed to reopen run {run_id} in Redis: {e}")
            return False
        if reopened:
            # 重开后事件序号可能被 floor 抬高，进程内缓存必须失效以回源 Redis。
            self._drop_last_index_cache(run_id)
        return reopened

    async def areopen_run(
        self,
        run_id: str,
        include_error: bool = False,
        floor: int | None = None,
    ) -> bool:
        """``reopen_run`` 的异步孪生版本（同一 Lua 脚本的异步客户端执行）。

        同一份 ``_REOPEN_RUN_LUA_SCRIPT`` 保证"读状态 → 判定 → 写状态"仍在单次
        Lua 内原子完成；仅把网络 I/O 换到 ``self.ar``，供框架 ``BaseEventStream``
        的 ``reopen_run`` 在事件循环内 await。
        """
        if self.ar is None:
            return self.reopen_run(run_id, include_error=include_error, floor=floor)
        reopenable = (
            (RunStatus.paused, RunStatus.error, RunStatus.pending)
            if include_error
            else (RunStatus.paused, RunStatus.pending)
        )
        try:
            result = await self._async_reopen_run_script(
                keys=[self.META_KEY.format(run_id=run_id)],
                args=[
                    time.time(),
                    self.max_ttl,
                    RunStatus.pending.value,
                    ",".join(status.value for status in reopenable),
                    "" if floor is None else int(floor),
                ],
            )
            reopened = int(result) == 1
        except Exception as e:  # noqa: BLE001 - 重开失败按"未重开"处理
            log_warning(f"Failed to reopen run {run_id} in Redis (async): {e}")
            return False
        if reopened:
            self._drop_last_index_cache(run_id)
        return reopened

    def set_run_completed(
        self,
        run_id: str,
        status: RunStatus,
        retention: int | None = None,
    ) -> None:
        """根据 run 最终状态设置 key 的 TTL。

        终态 (completed/error/cancelled): 60s TTL，过期自动 DEL。
        中间态 (paused): retention_sec TTL（默认 26h），等 continue_run。调用方可通过
        ``retention`` 传入更长的 paused 保留时长（如按 HITL 换算后 deadline 推导的
        ``max(26h, deadline - now + 缓冲)``），保证跨节假日顺延的等待期间事件回放可用；
        未传入或新值更短时取 ``max(self.retention_sec, retention)``，即至少保留 26h。
        **重复写 paused 终态只延长、不缩短**：状态、哨兵与 TTL 在单次 Lua 内原子完成，
        TTL 的比较与设置都在 Redis 侧执行（见 :data:`_SET_RUN_COMPLETED_LUA_SCRIPT`）。
        多次并发写入 paused 终态时，最终 TTL 是各次目标值的最大值——先前按 HITL deadline
        写入的 7 天窗口不会被并发的默认 26h 收尾覆盖（mailbox 驱动收尾、续跑收尾等重复
        写入场景）。

        调用时机：
        - agno 框架 _background_producer finally 块（正常/异常完成）
        - HITL resume 的 _drive_continue finally 块
        - acancel_run / hitl_reaper 取消路径
        - agno 框架 ``Workflow._persist_errored_run_stream`` / ``_apersist_errored_run_stream``
          （见下方"未登记 run 跳过"）

        除状态与 TTL 外还会写一条终态哨兵 entry：在线 tail 阻塞在 XREAD 上，只有
        哨兵能让它们立刻收敛（框架的 ``BaseEventStream.complete_run`` 契约要求
        "唤醒所有 tail"）。凡是"只改状态、不该关闭在线连接"的场景不要调本方法。

        **未登记的 run 直接跳过**（不建 meta / stream key）：框架的
        ``_persist_errored_run_stream`` / ``_apersist_errored_run_stream`` 对**从未进入
        事件流**的 run（典型是非流式 ``arun`` 的错误分支）也会调到这里。若在此凭空建出
        ``status=error`` 的元数据，``/resume`` 的"状态为 None → DB 回放"判定会被劫持成
        "从缓冲回放"，而该缓冲里除哨兵外没有事件，客户端拿到 0 事件且永远拿不到 runs
        表里真实落库的事件。基类 ``EventsBuffer.set_run_completed`` 与
        :meth:`aset_run_status` 都是这个语义，此处对齐。

        注意：add_event 在活跃状态下持续滑动刷新 max_ttl 兜底 TTL（25h，自最后
        一条事件起算），本方法覆写为更精确的 TTL 值；终态后 add_event 不再刷新，
        不会被迟到事件"复活"。若进程崩溃导致本方法未被调用，自最后一次事件写入
        起 25h 后 Redis 仍会自动清理。
        """
        meta_key = self.META_KEY.format(run_id=run_id)
        stream_key = self.EVENT_KEY.format(run_id=run_id)
        if status == RunStatus.paused:
            ttl = max(self.retention_sec, retention or 0)
        else:
            ttl = self.completed_ttl
        try:
            # 终态后可能由其他进程接管续跑写入新事件，先清掉进程内缓存，让后续读取回源，
            # 避免返回陈旧索引。
            self._drop_last_index_cache(run_id)
            # 未登记（meta key 不存在）即本 run 从未进入事件流：脚本返回 0，不写状态、
            # 哨兵与 TTL。判定与写入同在脚本内，不受并发过期/建的竞态影响。
            applied = self._set_run_completed_script(
                keys=[meta_key, stream_key],
                args=[
                    status.value,
                    time.time(),
                    ttl,
                    self.max_events_per_run,
                    _SENTINEL_KIND,
                    1 if status == RunStatus.paused else 0,
                ],
            )
            if int(applied) == 0:
                return
            log_debug(f"Run {run_id} {status.value} — Redis TTL set to {ttl}s")
        except Exception as e:
            log_warning(f"Failed to set TTL for run {run_id}: {e}")

    def cleanup_run(self, run_id: str) -> None:
        """手动立即清除某个 run (一般不调用，靠 TTL 自动清)"""
        self._drop_last_index_cache(run_id)
        try:
            pipe = self.r.pipeline()
            pipe.delete(self.META_KEY.format(run_id=run_id))
            pipe.delete(self.EVENT_KEY.format(run_id=run_id))
            pipe.execute()
        except Exception as e:
            log_warning(f"Failed to cleanup run {run_id}: {e}")

    async def aset_run_completed(
        self,
        run_id: str,
        status: RunStatus,
        retention: int | None = None,
    ) -> None:
        """``set_run_completed`` 的异步孪生版本（终态 TTL 覆写 + 终态哨兵）。

        TTL 语义与同步版一致：终态 60s、paused 至少 ``retention_sec``（可选
        ``retention`` 延长），并同样经单次 Lua 原子完成状态、哨兵与"只延长不缩短"的
        TTL 写入；"未登记 run 直接跳过"的理由见同步版。
        """
        if self.ar is None:
            self.set_run_completed(run_id, status, retention=retention)
            return
        meta_key = self.META_KEY.format(run_id=run_id)
        stream_key = self.EVENT_KEY.format(run_id=run_id)
        if status == RunStatus.paused:
            ttl = max(self.retention_sec, retention or 0)
        else:
            ttl = self.completed_ttl
        try:
            # 与同步版一致：先清进程内缓存，再走脚本写终态。
            self._drop_last_index_cache(run_id)
            # 未登记的 run 直接跳过，与 aset_run_status 的守卫语义一致（理由见同步版）。
            applied = await self._async_set_run_completed_script(
                keys=[meta_key, stream_key],
                args=[
                    status.value,
                    time.time(),
                    ttl,
                    self.max_events_per_run,
                    _SENTINEL_KIND,
                    1 if status == RunStatus.paused else 0,
                ],
            )
            if int(applied) == 0:
                return
            log_debug(f"Run {run_id} {status.value} — Redis TTL set to {ttl}s (async)")
        except Exception as e:
            log_warning(f"Failed to set TTL for run {run_id} (async): {e}")

    async def acleanup_run(self, run_id: str) -> None:
        """``cleanup_run`` 的异步孪生版本。"""
        if self.ar is None:
            self.cleanup_run(run_id)
            return
        self._drop_last_index_cache(run_id)
        try:
            pipe = self.ar.pipeline()
            pipe.delete(self.META_KEY.format(run_id=run_id))
            pipe.delete(self.EVENT_KEY.format(run_id=run_id))
            await pipe.execute()
        except Exception as e:
            log_warning(f"Failed to cleanup run {run_id} (async): {e}")

    async def areset_run_events(self, run_id: str) -> None:
        """只清空事件 Stream，保留元数据与序号计数器。

        对齐 ``agno.os.event_streams.base.BaseEventStream.reset_run_events`` 的契约：
        重试/重放场景要丢掉被覆盖尝试的事件，但客户端可见序号必须保持单调——序号
        计数器存放在元数据哈希的 ``next_index`` 字段，故这里只删 Stream key。
        """
        if self.ar is None:
            try:
                self.r.delete(self.EVENT_KEY.format(run_id=run_id))
            except Exception as e:  # noqa: BLE001 - 清空失败不阻断调用方
                log_warning(f"Failed to reset events for run {run_id}: {e}")
            return
        try:
            await self.ar.delete(self.EVENT_KEY.format(run_id=run_id))
        except Exception as e:  # noqa: BLE001 - 清空失败不阻断调用方
            log_warning(f"Failed to reset events for run {run_id} (async): {e}")

    def cleanup_runs(self) -> None:
        """TTL 已配置，由 Redis 自动处理，此处 no-op"""
        return


def create_redis_event_buffer(
    redis_url: str,
    cluster_mode: bool = False,
    max_event_bytes: int = DEFAULT_MAX_EVENT_BYTES,
) -> RedisEventsBuffer:
    """根据 Redis URL 创建 :class:`RedisEventsBuffer` 实例。

    客户端统一由 :mod:`utils.redis_client` 工厂构造（项目唯一的 Redis 客户端
    创建入口），这里显式新建两个独立实例：同步客户端用于 add_event 的 Lua 写入、
    get_events 等操作，异步客户端用于 XREAD BLOCK 避免冻结事件循环。两者共享 URL，
    但连接池独立，且都不与业务短命令（锁 / 去重 / HITL 状态）共享连接池。

    Args:
        redis_url: Redis 连接 URL。
        cluster_mode: 是否使用 Redis Cluster 模式。true 时 URL 应指向任意一个
            cluster 节点，且不要带 ``/N`` 数据库号（Cluster 仅支持 db0）。
        max_event_bytes: 单条事件写入 Stream 的最大体积（字节），超阈值截断
            结果/内容字段。默认 :data:`DEFAULT_MAX_EVENT_BYTES`（256KB）。

    Returns:
        绑定独立 Redis 客户端的 :class:`RedisEventsBuffer`。

    Raises:
        ValueError: ``redis_url`` 为空时抛出（调用方参数错误）。
        ValueError: URL 非法等 redis-py 构造异常原样上抛，由调用方决定降级方式。
    """
    sync_client = create_sync_redis_client(redis_url, cluster_mode=cluster_mode)
    async_client = create_async_redis_client(redis_url, cluster_mode=cluster_mode)
    if sync_client is None or async_client is None:
        # 显式传入了 redis_url，工厂仍返回 None 说明 URL 为空，属调用方参数错误。
        raise ValueError("create_redis_event_buffer 需要非空 redis_url")
    return RedisEventsBuffer(
        redis_client=sync_client,
        async_redis_client=async_client,
        max_event_bytes=max_event_bytes,
    )
