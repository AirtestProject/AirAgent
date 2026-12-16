# coding=utf-8
"""``agent_mailbox.store`` 单测（SQLite 内存库 + 同步 engine）。

覆盖：幂等入队（同键同载荷 / 同键异载荷 / 跨会话撞键）/ steer 记录去重（合并到
pending 与 claimed）/ steer 旧键复用 / 额度 20 拒绝 / 256KiB 拒绝 / processed 不占额度 /
认领唯一性与租约过期回收重投 / 确认幂等（重试确认只重试确认）/ DB 不可用语义 /
``asyncio.to_thread`` 不阻塞事件循环 / 认领行锁的方言降级。
"""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.exc import IntegrityError
from sqlalchemy.pool import StaticPool

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from agent_mailbox import store  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    EnvelopeNotCreatedReason,
    EnvelopeType,
    IngestAction,
    MailboxEnvelope,
    MailboxState,
)
from agent_mailbox.tables import get_tables  # noqa: E402

SESSION = "session-1"


@pytest.fixture(autouse=True)
def setup_store():
    """每个用例一套全新的 SQLite 内存库。

    用 StaticPool + ``check_same_thread=False``：``asyncio.to_thread`` 会在别的线程执行
    同步 DB 调用，默认的 SingletonThreadPool 会给每个线程一个独立的空内存库。
    """
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    assert store.configure_engine(engine) is True
    yield engine
    store.configure_engine(None)


def _message(message_id: str, content: str = "hello", session_id: str = SESSION) -> MailboxEnvelope:
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.message,
        session_id=session_id,
        source=DEFAULT_MAILBOX_SOURCE,
        content=content,
    )


def _steer(message_id: str, session_id: str = SESSION) -> MailboxEnvelope:
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.steer,
        session_id=session_id,
        # 来源刻意传一个非保留值：steer 信封的来源会被信封模型强制为 "steer"，
        # 这里顺带覆盖"强制后的值能正确持久化往返"。
        source="qa_backend",
    )


# ---------------------------------------------------------------------------
# 入队：幂等 / 去重 / 上限
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_enqueue_is_idempotent_and_keeps_first_payload():
    """同一 message_id 重复入队只保留一条，且不覆盖首次内容。"""
    assert (await store.enqueue(_message("m1", "first"))).created is True

    duplicate = await store.enqueue(_message("m1", "second"))

    assert duplicate.created is False
    assert duplicate.reason is EnvelopeNotCreatedReason.duplicate_key
    assert duplicate.state is MailboxState.pending
    assert duplicate.session_id == SESSION
    # 载荷不等价（内容不同）→ 本次内容未入库，必须换新键重投。
    assert duplicate.payload_matches is False
    assert duplicate.action is IngestAction.resend_new_key
    pending = await store.peek(session_id=SESSION, limit=10)
    assert len(pending) == 1
    assert pending[0].content == "first"


@pytest.mark.asyncio
async def test_enqueue_identical_retry_is_accepted():
    """同键同载荷的幂等重试：内容已在库中，动作是 accepted（视为成功）。"""
    await store.enqueue(_message("m1", "same"))
    retry = await store.enqueue(_message("m1", "same"))

    assert retry.created is False
    assert retry.reason is EnvelopeNotCreatedReason.duplicate_key
    assert retry.payload_matches is True
    assert retry.action is IngestAction.accepted


@pytest.mark.asyncio
async def test_enqueue_identical_retry_after_processed_is_accepted():
    """记录已 processed 但载荷等价的幂等重试仍视为成功（内容此前已投递）。"""
    await store.enqueue(_message("m1", "same"))
    await store.claim(session_id=SESSION, run_id="run-1", limit=10)
    await store.mark_processed(message_ids=["m1"], run_id="run-1")

    retry = await store.enqueue(_message("m1", "same"))

    assert retry.created is False
    assert retry.state is MailboxState.processed
    assert retry.payload_matches is True
    assert retry.action is IngestAction.accepted


@pytest.mark.asyncio
async def test_enqueue_same_key_in_another_session_is_key_conflict():
    """同键投到别的会话：键被占用，换新键重投并告警。"""
    await store.enqueue(_message("m1", "content", session_id="session-a"))

    conflict = await store.enqueue(_message("m1", "content", session_id="session-b"))

    assert conflict.created is False
    assert conflict.key_conflict is True
    # 响应中的归属是库里那条的真值，不是请求侧的值。
    assert conflict.session_id == "session-a"
    assert conflict.action is IngestAction.key_conflict


@pytest.mark.asyncio
async def test_steer_record_is_deduplicated_while_unprocessed():
    """同会话未处理状态下至多保留一条 steer 记录。"""
    assert (await store.enqueue(_steer("s1"))).created is True
    again = await store.enqueue(_steer("s2"))

    assert again.created is False
    assert again.reason is EnvelopeNotCreatedReason.session_merged
    assert again.message_id == "s1"
    assert again.envelope_type is EnvelopeType.steer
    # 被合并的键没有落库，且原记录仍 pending（尚未拉取过正文）→ 无需动作。
    assert again.state is MailboxState.pending
    assert again.action is IngestAction.accepted

    # steer 被确认处理后才允许新的通知新增记录。
    await store.claim(session_id=SESSION, run_id="run-1", limit=10)
    await store.mark_processed(message_ids=["s1"], run_id="run-1")
    assert (await store.enqueue(_steer("s3"))).created is True


@pytest.mark.asyncio
async def test_steer_merged_into_claimed_record_requires_retry():
    """被合并到已认领的 steer 记录：可能已过拉取窗口，须退避重投。"""
    await store.enqueue(_steer("s1"))
    await store.claim(session_id=SESSION, run_id="run-1", limit=10)

    merged = await store.enqueue(_steer("s2"))

    assert merged.reason is EnvelopeNotCreatedReason.session_merged
    assert merged.state is MailboxState.claimed
    assert merged.action is IngestAction.retry


@pytest.mark.asyncio
async def test_steer_key_reuse_after_processed_requires_new_key():
    """steer 不存正文，无法比较载荷：旧键已消费完时新干预可能无信号承载，必须换新键。"""
    await store.enqueue(_steer("s1"))
    await store.claim(session_id=SESSION, run_id="run-1", limit=10)
    await store.mark_processed(message_ids=["s1"], run_id="run-1")

    reused = await store.enqueue(_steer("s1"))

    assert reused.created is False
    assert reused.reason is EnvelopeNotCreatedReason.duplicate_key
    assert reused.state is MailboxState.processed
    # steer 恒判载荷等价，但动作按生命周期兜底（不能凭载荷判定"我的干预已被带走"）。
    assert reused.payload_matches is True
    assert reused.action is IngestAction.resend_new_key


@pytest.mark.asyncio
async def test_steer_claim_does_not_require_content():
    """steer 信封不携带正文即可入队与认领。"""
    await store.enqueue(_steer("s1"))

    claimed = await store.claim(session_id=SESSION, run_id="run-1", limit=10)

    assert [item.message_id for item in claimed] == ["s1"]
    assert claimed[0].content is None


@pytest.mark.asyncio
async def test_quota_rejects_21st_unprocessed_message():
    """未处理邮件达 20 条后拒绝新投递，且不改写已有邮件。"""
    for index in range(20):
        assert (await store.enqueue(_message(f"m{index}"))).created is True

    with pytest.raises(store.MailboxQuotaExceededError):
        await store.enqueue(_message("overflow"))

    assert len(await store.peek(session_id=SESSION, limit=50)) == 20


@pytest.mark.asyncio
async def test_processed_records_do_not_consume_quota():
    """已 processed 的记录保留但不占额度。"""
    for index in range(20):
        await store.enqueue(_message(f"m{index}"))
    await store.claim(session_id=SESSION, run_id="run-1", limit=20)
    await store.mark_processed(
        message_ids=[f"m{index}" for index in range(20)], run_id="run-1"
    )

    assert (await store.enqueue(_message("m-new"))).created is True
    stats = await store.session_stats(SESSION)
    assert stats.unprocessed == 1


@pytest.mark.asyncio
async def test_content_length_limit_rejects_instead_of_truncating():
    """UTF-8 字节数超过 262144 的内容被拒绝，且库中不出现被截断的记录。"""
    oversize = "汉" * 90000  # 每字 3 字节 → 270000 字节
    assert len(oversize.encode("utf-8")) > 262144

    with pytest.raises(store.MailboxContentTooLargeError):
        await store.enqueue(_message("big", oversize))

    assert await store.peek(session_id=SESSION, limit=10) == []

    # 恰好等于上限的内容可正常入库（DB 侧 CHECK 兜底不得误伤合法内容）。
    boundary = "a" * 262144
    assert (await store.enqueue(_message("boundary", boundary))).created is True


@pytest.mark.asyncio
async def test_content_check_constraint_backs_up_side_validation(setup_store):
    """DB 侧 CHECK 是最后一道防线：绕过门面直接写入超长内容会被拒绝。"""
    messages, _ = get_tables("sqlite")
    now = datetime.now(timezone.utc)

    def _raw_insert(content: str, envelope_type: str = "message") -> None:
        with setup_store.begin() as conn:
            conn.execute(
                messages.insert().values(
                    message_id=f"raw-{envelope_type}-{len(content)}",
                    session_id=SESSION,
                    envelope_type=envelope_type,
                    source=DEFAULT_MAILBOX_SOURCE,
                    urgency="normal",
                    content=content,
                    created_at=now,
                    state="pending",
                )
            )

    with pytest.raises(IntegrityError, match="content_size"):
        _raw_insert("x" * 262145)
    with pytest.raises(IntegrityError, match="envelope_type"):
        _raw_insert("ok", envelope_type="notification")

    # 合法值不受约束误伤。
    _raw_insert("x" * 262144)


# ---------------------------------------------------------------------------
# 认领 / 租约 / 确认
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_claim_orders_steer_first_then_created_at():
    """认领结果 steer 优先，同类型内按 created_at 升序。"""
    await store.enqueue(_message("m1"))
    await store.enqueue(_message("m2"))
    await store.enqueue(_steer("s1"))

    claimed = await store.claim(session_id=SESSION, run_id="run-1", limit=10)

    assert [item.message_id for item in claimed] == ["s1", "m1", "m2"]
    assert claimed[0].state is MailboxState.claimed


@pytest.mark.asyncio
async def test_claimed_message_is_not_handed_to_another_run_before_lease_expiry():
    """同一邮件在租约内不会被另一个 run 再次认领（多 pod 唯一性的串行等价验证）。"""
    await store.enqueue(_message("m1"))

    first = await store.claim(session_id=SESSION, run_id="run-1", limit=10)
    second = await store.claim(session_id=SESSION, run_id="run-2", limit=10)

    assert [item.message_id for item in first] == ["m1"]
    assert second == []


@pytest.mark.asyncio
async def test_expired_lease_is_reclaimable():
    """租约到期后邮件重新可认领（认领后崩溃的回收路径）。"""
    await store.enqueue(_message("m1"))
    await store.claim(
        session_id=SESSION, run_id="run-1", limit=10, lease_seconds_value=-1
    )

    reclaimed = await store.claim(session_id=SESSION, run_id="run-2", limit=10)

    assert [item.message_id for item in reclaimed] == ["m1"]
    assert reclaimed[0].claimed_run_id == "run-2"


@pytest.mark.asyncio
async def test_claim_with_message_ids_renews_lease():
    """按 message_id 续租：延长租约、不改变归属，也不返回其他邮件。"""
    await store.enqueue(_message("m1"))
    claimed = await store.claim(session_id=SESSION, run_id="run-1", limit=10)
    first_lease = claimed[0].lease_until

    renewed = await store.claim(
        run_id="run-1",
        message_ids=["m1"],
        lease_seconds_value=3600,
    )

    assert [item.message_id for item in renewed] == ["m1"]
    assert renewed[0].claimed_run_id == "run-1"
    assert renewed[0].lease_until is not None
    assert renewed[0].lease_until >= first_lease


@pytest.mark.asyncio
async def test_release_returns_message_to_pending():
    """归还租约后邮件回到可认领状态。"""
    await store.enqueue(_message("m1"))
    await store.claim(session_id=SESSION, run_id="run-1", limit=10)

    assert await store.release(message_ids=["m1"], run_id="run-1") == 1
    assert [item.state for item in await store.peek(session_id=SESSION)] == [
        MailboxState.pending
    ]
    assert [item.message_id for item in await store.claim(session_id=SESSION, run_id="run-2")] == [
        "m1"
    ]


@pytest.mark.asyncio
async def test_mark_processed_is_idempotent_and_keeps_first_confirmation(setup_store):
    """确认处理幂等：重试确认不报错、不覆盖首次确认归属与时间。

    返回值是**本次真正推进到 ``processed``** 的邮件（而非条数）：重复确认返回空列表，
    调用方据此判断"这次确认是否产生了新的处理事实"（异步任务通知的处理回报依赖它）。
    """
    await store.enqueue(_message("m1"))
    await store.claim(session_id=SESSION, run_id="run-1", limit=10)

    confirmed = await store.mark_processed(message_ids=["m1"], run_id="run-1")
    assert [item.message_id for item in confirmed] == ["m1"]
    assert confirmed[0].state is MailboxState.processed
    assert confirmed[0].processed_run_id == "run-1"
    messages, _ = get_tables("sqlite")
    with setup_store.begin() as conn:
        first = conn.execute(
            select(messages.c.processed_run_id, messages.c.processed_at).where(
                messages.c.message_id == "m1"
            )
        ).first()

    # 模拟"确认写入失败 → 重试确认"：第二次确认不应改变任何内容，也不返回任何行。
    assert await store.mark_processed(message_ids=["m1"], run_id="run-2") == []
    with setup_store.begin() as conn:
        second = conn.execute(
            select(messages.c.processed_run_id, messages.c.processed_at).where(
                messages.c.message_id == "m1"
            )
        ).first()

    assert tuple(first) == tuple(second)
    assert first._mapping["processed_run_id"] == "run-1"


# ---------------------------------------------------------------------------
# 观测
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_session_stats_and_stale_claim_detection():
    """观测量覆盖未处理计数、租约到期时间与会话 updated_at；长期未确认的认领可被发现。"""
    await store.enqueue(_message("m1"))
    await store.claim(session_id=SESSION, run_id="run-1", limit=10, lease_seconds_value=-10)

    stats = await store.session_stats(SESSION)
    assert (stats.pending, stats.claimed, stats.unprocessed) == (0, 1, 1)
    assert stats.oldest_unprocessed_at is not None
    assert stats.next_lease_expiry is not None
    assert stats.session_updated_at is not None

    stale = await store.find_stale_claims(stale_after_seconds=0)
    assert [item.message_id for item in stale] == ["m1"]
    assert await store.find_stale_claims(stale_after_seconds=3600) == []


@pytest.mark.asyncio
async def test_registered_job_ids_include_all_runs_and_states():
    """注册通知覆盖所有消费状态和历史轮次，查询不会消费通知。"""
    await store.enqueue(_message("job:old:registered"))
    await store.enqueue(_message("job:old:registered"))
    await store.claim(session_id=SESSION, run_id="old-run")
    await store.mark_processed(message_ids=["job:old:registered"], run_id="old-run")
    await store.enqueue(_message("job:claimed:registered"))
    await store.claim(session_id=SESSION, run_id="new-run")
    await store.enqueue(_message("job:new:registered"))
    before = await store.session_stats(SESSION)

    assert await store.registered_job_ids(SESSION) == {"old", "claimed", "new"}
    assert await store.session_stats(SESSION) == before
    assert await store.registered_job_ids("unknown-session") == set()


@pytest.mark.asyncio
async def test_registered_job_ids_only_use_registration_message_ids():
    """只认本会话完整的注册通知标识，不从正文、载荷或完成通知猜测。"""
    await store.enqueue(_message("job:valid:registered"))
    for message_id in (
        "job:done:succeeded",
        "prefix-job:fake:registered",
        "job:fake:registered:extra",
        "job::registered",
        "JOB:fake:registered",
        "job:fake:REGISTERED",
    ):
        await store.enqueue(_message(message_id, "job:fake:registered"))
    await store.enqueue(
        _message("job:other:registered", session_id="other-session")
    )
    await store.enqueue(_steer("job:steer:registered"))
    await store.enqueue(
        _message("ordinary").model_copy(update={"payload": {"job_id": "fake"}})
    )

    assert await store.registered_job_ids(SESSION) == {"valid"}


# ---------------------------------------------------------------------------
# 不可用与线程隔离
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_unavailable_store_raises_explicit_error():
    """未配置 DB 时所有门面抛可识别的不可用错误（读侧跳过、写侧失败返回）。"""
    store.configure_engine(None)
    assert store.is_available() is False

    with pytest.raises(store.MailboxUnavailableError):
        await store.enqueue(_message("m1"))
    with pytest.raises(store.MailboxUnavailableError):
        await store.claim(session_id=SESSION, run_id="run-1")
    with pytest.raises(store.MailboxUnavailableError):
        await store.mark_processed(message_ids=["m1"], run_id="run-1")
    with pytest.raises(store.MailboxUnavailableError):
        await store.peek(session_id=SESSION)
    with pytest.raises(store.MailboxUnavailableError):
        await store.release(message_ids=["m1"], run_id="run-1")
    with pytest.raises(store.MailboxUnavailableError):
        await store.session_stats(SESSION)
    with pytest.raises(store.MailboxUnavailableError):
        await store.registered_job_ids(SESSION)


@pytest.mark.asyncio
async def test_db_access_does_not_block_event_loop(monkeypatch):
    """同步 DB 调用在独立线程执行：同一事件循环上的其他协程不被阻塞。"""
    release = asyncio.Event()
    ticks: list[int] = []

    def _slow_enqueue(*args, **kwargs):
        import time

        time.sleep(0.4)
        release.set()
        return args[-1]

    monkeypatch.setattr(store, "_enqueue_sync", _slow_enqueue)

    async def _ticker():
        for index in range(5):
            ticks.append(index)
            await asyncio.sleep(0.02)

    await asyncio.gather(store.enqueue(_message("m1")), _ticker())

    assert ticks == [0, 1, 2, 3, 4], "事件循环被阻塞：ticker 未能在 DB 调用期间推进"
    assert release.is_set()


@pytest.mark.asyncio
async def test_wait_for_timeout_does_not_lose_envelope(monkeypatch):
    """调用侧超时语义：``wait_for`` 取消协程不丢邮件——事务在线程内照常提交，
    邮件停留在 ``claimed``（租约到期即可重新认领），而不是消失。"""
    await store.enqueue(_message("m1"))
    real_claim_sync = store._claim_sync

    def _slow_claim_sync(engine, messages, sessions, **kwargs):
        import time

        time.sleep(0.3)
        return real_claim_sync(engine, messages, sessions, **kwargs)

    monkeypatch.setattr(store, "_claim_sync", _slow_claim_sync)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(
            store.claim(session_id=SESSION, run_id="run-1", lease_seconds_value=-1),
            timeout=0.05,
        )

    # 等待后台线程把这次事务做完（租约已过期）。
    await asyncio.sleep(0.6)
    assert (await store.session_stats(SESSION)).claimed == 1

    monkeypatch.undo()
    reclaimed = await store.claim(session_id=SESSION, run_id="run-2", limit=10)
    assert [item.message_id for item in reclaimed] == ["m1"]


def test_claim_row_lock_dialect_fallback():
    """认领行锁按方言加载：PostgreSQL 用 SKIP LOCKED，SQLite 降级为不加锁。"""
    messages, _ = get_tables("sqlite")
    statement = select(messages.c.message_id).where(
        messages.c.state == MailboxState.pending.value
    )

    pg_sql = str(store.apply_claim_row_lock(statement, "postgresql").compile(dialect=postgresql.dialect()))
    sqlite_sql = str(store.apply_claim_row_lock(statement, "sqlite").compile(dialect=sqlite.dialect()))

    assert "FOR UPDATE SKIP LOCKED" in pg_sql
    assert "FOR UPDATE" not in sqlite_sql
