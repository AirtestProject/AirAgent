"""数字员工 HITL 的原子信号协议与消息编码。"""

from __future__ import annotations

import json
from enum import StrEnum
from typing import Any, Literal


class EndReason(StrEnum):
    """取消类结束原因；取值是取消标记与 signal envelope 的持久化契约。

    取值不随后续实现裁剪：旧 pod 可能已把其中任一值写入 Redis，
    读取方按同一份词表解析，未知来源的取消不臆测为用户操作。
    """

    USER_CANCELLED = "user_cancelled"
    WORKFLOW_CANCELLED = "workflow_cancelled"
    HITL_TIMEOUT = "hitl_timeout"
    PENDING_MISSING = "pending_missing"
    READ_TIMEOUT = "read_timeout"
    WORKER_ERROR = "worker_error"
    EXECUTION_ERROR = "execution_error"
    CANCELLED = "cancelled"
    OWNER_LOST = "owner_lost"


DEFAULT_REDIS_TTL_SECONDS = 24 * 3600
REDIS_PENDING_TTL_SECONDS = DEFAULT_REDIS_TTL_SECONDS + 3600
RESUME_PAYLOAD_TTL_SECONDS = DEFAULT_REDIS_TTL_SECONDS
CANCEL_FLAG_TTL_SECONDS = DEFAULT_REDIS_TTL_SECONDS
KEY_PENDING = "hitl:pending:{hitl_id}"
# 索引键前缀先定义，模板由它拼出：reaper 按前缀扫描全部工作流，布局只在本文件定义一次。
KEY_BY_WORKFLOW_PREFIX = "hitl:by_workflow:"
KEY_BY_WORKFLOW = f"{KEY_BY_WORKFLOW_PREFIX}{{workflow_run_id}}"
KEY_RESUME = "hitl:resume:{hitl_id}"
KEY_CANCEL = "hitl:cancel:{workflow_run_id}"
SIGNAL_STATE_WAITING = "waiting"
SIGNAL_STATE_RESUME_QUEUED = "resume_queued"
SIGNAL_STATE_CANCEL_QUEUED = "cancel_queued"
SIGNAL_STATE_TIMEOUT_QUEUED = "timeout_queued"
SIGNAL_STATE_CONSUMED = "consumed"
SIGNAL_TYPE_RESUME = "resume"
SIGNAL_TYPE_CANCEL = "cancel"
SIGNAL_TYPE_TIMEOUT = "timeout"
# 投递方只能使用这三个类型；取值与上面的常量一致，集中在本模块避免多处重复声明。
SignalType = Literal["resume", "cancel", "timeout"]
SIGNAL_VERSION = 1
SIGNAL_NEW_STATE = {
    SIGNAL_TYPE_RESUME: SIGNAL_STATE_RESUME_QUEUED,
    SIGNAL_TYPE_CANCEL: SIGNAL_STATE_CANCEL_QUEUED,
    SIGNAL_TYPE_TIMEOUT: SIGNAL_STATE_TIMEOUT_QUEUED,
}
_HITL_RESUME_CLAIM_GRACE_SECONDS = 30
CLAIM_LEASE_SECONDS = 120
CLAIM_HEARTBEAT_INTERVAL_SECONDS = 30


def expected_claim_state(signal_type: str) -> str | None:
    """返回信号领取所需的状态，未知信号类型返回 None。"""
    return SIGNAL_NEW_STATE.get(signal_type)


def build_signal_envelope(
    *,
    signal_id: str,
    signal_type: str,
    payload: dict[str, Any] | None = None,
    reason: str | None = None,
    end_reason: str | None = None,
) -> str:
    """编码带版本和身份的消息；用户响应与控制原因使用独立字段。"""
    envelope: dict[str, Any] = {
        "version": SIGNAL_VERSION,
        "signal_id": signal_id,
        "type": signal_type,
    }
    if signal_type == SIGNAL_TYPE_RESUME:
        envelope["payload"] = payload or {}
    else:
        envelope["reason"] = reason or ""
        envelope["end_reason"] = end_reason or (
            "hitl_timeout" if signal_type == SIGNAL_TYPE_TIMEOUT else "workflow_cancelled"
        )
    return json.dumps(envelope, ensure_ascii=False, default=str)


ENQUEUE_SIGNAL_LUA = f"""
local pending = KEYS[1]
local stype = ARGV[1]
local signal_id = ARGV[2]
local envelope = ARGV[3]
local new_state = ARGV[4]
local now_ts = tonumber(ARGV[5]) or 0
local deadline_at = tonumber(ARGV[6]) or 0
local mailbox_value = ARGV[7] or ''
local mailbox_ttl = tonumber(ARGV[8]) or 0
local reason = ARGV[9] or ''

if redis.call('EXISTS', pending) == 0 then
    return 'missing'
end

local cur_state = redis.call('HGET', pending, 'signal_state') or 'waiting'

-- resume：仅允许 waiting -> resume_queued；重复 resume 幂等不再入队
if stype == 'resume' then
    if cur_state == 'resume_queued' then
        return 'dup'
    end
    if cur_state ~= 'waiting' then
        return 'noop_' .. stype
    end
    redis.call('HSET', pending, 'signal_state', new_state, 'signal_id', signal_id,
        'signal_reason', '')
    if mailbox_value ~= '' then
        redis.call('SET', KEYS[2], mailbox_value)
        if mailbox_ttl > 0 then
            redis.call('EXPIRE', KEYS[2], mailbox_ttl)
        end
    end
    return 'ok'
end

-- cancel：可覆盖未 claim 的 resume/timeout；已 cancel/consumed 则幂等不再入队
if stype == 'cancel' then
    if cur_state == 'cancel_queued' or cur_state == 'consumed' then
        return 'noop_cancel'
    end
    local decoded = cjson.decode(envelope)
    local original = redis.call('HGET', pending, 'signal_end_reason') or ''
    if (cur_state == 'timeout_queued' or cur_state == 'owner_lost') and original ~= '' then
        decoded.end_reason = original
    end
    redis.call('HSET', pending, 'signal_state', new_state, 'signal_id', signal_id,
        'signal_reason', reason, 'signal_end_reason', decoded.end_reason or 'workflow_cancelled')
    return 'ok'
end

-- timeout：仅 deadline 后可覆盖未 claim 的 resume；cancel 不可被 timeout 覆盖。
-- resume_queued 表示用户已响应、等待 owner 轮询投递，需要额外的 claim 宽限期
-- （_HITL_RESUME_CLAIM_GRACE_SECONDS={_HITL_RESUME_CLAIM_GRACE_SECONDS}s）：owner
-- 轮询周期 2s + 抖动，若 deadline 一到就覆盖，会把"接口已接受但 owner 尚未 claim"
-- 的按时响应误判为超时、用户输入丢失。宽限期同时吸收跨 pod 墙钟偏差；owner 存活
-- 必然在窗口内 claim，owner 死亡则宽限期后照常超时收尾。
if stype == 'timeout' then
    if cur_state ~= 'waiting' and cur_state ~= 'resume_queued' and cur_state ~= 'timeout_queued' then
        return 'noop_timeout'
    end
    local raw_deadline = redis.call('HGET', pending, 'deadline_at') or ''
    local stored_deadline = tonumber(raw_deadline)
    if raw_deadline ~= '' and (not stored_deadline or stored_deadline < 0
        or stored_deadline ~= stored_deadline or stored_deadline == math.huge) then
        return 'noop_timeout'
    end
    stored_deadline = stored_deadline or 0
    local effective_deadline = math.max(deadline_at, stored_deadline)
    if effective_deadline ~= effective_deadline or effective_deadline == math.huge then
        return 'noop_timeout'
    end
    if cur_state == 'resume_queued' then
        effective_deadline = effective_deadline + {_HITL_RESUME_CLAIM_GRACE_SECONDS}
    end
    if effective_deadline > 0 and now_ts < effective_deadline then
        return 'noop_timeout'
    end
    if cur_state == 'timeout_queued' then return 'ok' end
    redis.call('HSET', pending, 'signal_state', new_state, 'signal_id', signal_id,
        'signal_reason', reason, 'signal_end_reason', 'hitl_timeout')
    return 'ok'
end

return 'noop_' .. stype
"""

CLAIM_SIGNAL_LUA = f"""
local pending = KEYS[1]
if redis.call('EXISTS', pending) == 0 then
    return 0
end
local cur_state = redis.call('HGET', pending, 'signal_state') or 'waiting'
local cur_sid = redis.call('HGET', pending, 'signal_id') or ''
if cur_state == ARGV[1] and cur_sid == ARGV[2] then
    redis.call('HSET', pending, 'signal_state', 'consumed')
    if ARGV[1] == 'resume_queued' then
        redis.call('HSET', pending, 'claim_lease_until',
            (tonumber(ARGV[3]) or 0) + {CLAIM_LEASE_SECONDS})
    end
    return 1
end
return 0
"""

RENEW_CLAIM_LUA = f"""
if redis.call('HGET', KEYS[1], 'signal_state') ~= 'consumed'
    or redis.call('HGET', KEYS[1], 'signal_id') ~= ARGV[1]
    or redis.call('HGET', KEYS[1], 'claim_settled') == '1' then return 0 end
local now = tonumber(ARGV[2])
redis.call('HSET', KEYS[1], 'claim_lease_until', now + {CLAIM_LEASE_SECONDS})
local deadline = tonumber(redis.call('HGET', KEYS[1], 'deadline_at')) or 0
local ttl = math.ceil(math.max({REDIS_PENDING_TTL_SECONDS}, deadline - now + 3600))
redis.call('EXPIRE', KEYS[1], ttl)
if redis.call('TTL', KEYS[2]) < ttl then redis.call('EXPIRE', KEYS[2], ttl) end
return 1
"""

EXPIRE_CLAIM_LUA = """
if ARGV[3] ~= '' and redis.call('HGET', KEYS[1], 'workflow_run_id') ~= ARGV[3] then return 0 end
if ARGV[1] == '' then return 0 end
if redis.call('HGET', KEYS[1], 'signal_id') ~= ARGV[1] then return 0 end
local state = redis.call('HGET', KEYS[1], 'signal_state')
if state == 'owner_lost' then return 1 end
local lease = tonumber(redis.call('HGET', KEYS[1], 'claim_lease_until')) or 0
if state ~= 'consumed' or lease ~= lease or lease <= 0 or lease == math.huge
    or lease > tonumber(ARGV[2]) then return 0 end
redis.call('HSET', KEYS[1], 'signal_state', 'owner_lost',
    'signal_end_reason', 'owner_lost')
return 1
"""

SETTLE_CLAIM_LUA = """
if redis.call('GET', KEYS[2]) then return 'cancelled' end
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
if redis.call('HGET', KEYS[1], 'workflow_run_id') ~= ARGV[2] then return 'invalid' end
local state = redis.call('HGET', KEYS[1], 'signal_state')
if ARGV[3] == 'waiting' then
    if state == 'consumed' and redis.call('HGET', KEYS[1], 'claim_settled') == '1' then return 'ok' end
    if state ~= 'waiting' or (redis.call('HGET', KEYS[1], 'signal_id') or '') ~= '' then return 'stale' end
    redis.call('HSET', KEYS[1], 'signal_state', 'consumed', 'claim_settled', '1', 'claim_lease_until', 0)
    return 'ok'
end
if ARGV[1] == '' or redis.call('HGET', KEYS[1], 'signal_id') ~= ARGV[1] then return 'stale' end
if state == 'owner_lost' then return 'owner_lost' end
if state ~= 'consumed' then return 'stale' end
redis.call('HSET', KEYS[1], 'claim_settled', '1', 'claim_lease_until', 0)
return 'ok'
"""

HANDOFF_CLAIM_LUA = """
if KEYS[1] == KEYS[2] then return 'invalid' end
if redis.call('EXISTS', KEYS[2]) == 0 then return 'pending_missing' end
if redis.call('HGET', KEYS[2], 'workflow_run_id') ~= ARGV[2] then return 'invalid' end
local cancelled = redis.call('GET', KEYS[5])
if cancelled then
    if cancelled == 'cancelled' or cancelled == 'user_cancelled' or cancelled == 'hitl_timeout'
        or cancelled == 'owner_lost' or cancelled == 'pending_missing' then
        return cancelled
    end
    return 'workflow_cancelled'
end
local state = redis.call('HGET', KEYS[1], 'signal_state')
local workflow = redis.call('HGET', KEYS[1], 'workflow_run_id')
if workflow and workflow ~= ARGV[2] then return 'invalid' end
if state and state ~= 'consumed' then
    return redis.call('HGET', KEYS[1], 'signal_end_reason') or 'invalid'
end
redis.call('DEL', KEYS[1], KEYS[4])
redis.call('SREM', KEYS[3], ARGV[1])
return 'ok'
"""
