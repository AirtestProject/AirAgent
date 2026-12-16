# coding=utf-8
"""mailbox 的持久化存储：同步 SQLAlchemy engine + 全异步门面。

存储范式承接 ``src/utils/hitl_registry.py`` 的教训——**标记式状态机 + 租约 + 幂等**
优于"消费即删"：认领后崩溃可以靠租约到期重投，记录保留下来还能审计与对账。
状态机为 ``pending → claimed(run_id, lease) → processed``；记录**不设过期时间**。

=== 并发与事务约束（改动本文件前必须读懂） ===

1. 门面（``enqueue`` / ``claim`` / ``mark_processed`` / ``peek`` / ``release`` /
   ``renew`` 等）全部是 ``async def``，内部用一次 ``asyncio.to_thread`` 把**整次 DB
   操作（含事务）**丢到线程池执行：**一次门面调用 = 一个 ``to_thread`` 内的完整事务**。
2. **禁止跨 ``await`` 持有连接或事务**：连接对象不可在线程之间传递，跨 ``await``
   持锁会破坏线程安全。所有 connect/begin/commit/close 都必须在同一个同步函数内完成。
3. **禁止在事件循环内直接调用同步 engine**：会阻塞事件循环。异步性只由
   ``asyncio.to_thread`` 提供，不引入 ``AsyncPostgresDb`` / ``create_async_engine``
   （与本项目其他代码的 DB 配置方式冲突）。
4. 复用 agno ``PostgresDb`` 已有的**同步** engine（同一个连接池），不新建连接池。
   调用方用 ``asyncio.wait_for`` 给自己的调用设界（drain 默认 10s），避免 DB 变慢时
   把默认线程池占满而拖累进程内其他 ``to_thread`` 调用。
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from threading import Lock
from typing import Sequence

from agno.utils.log import log_info, log_warning
from sqlalchemy import (
    Engine,
    String,
    Table,
    and_,
    case,
    func,
    inspect,
    insert,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine

from agent_mailbox.registered_jobs import read_registered_job_ids
from agent_mailbox.schema import (
    EnvelopeNotCreatedReason,
    EnvelopeType,
    IngestAction,
    MailboxEnvelope,
    MailboxState,
    drain_max_messages,
    lease_seconds,
    max_content_bytes,
    resolve_ingest_action,
    session_quota,
)
from agent_mailbox.tables import (
    MAILBOX_SCHEMA,
    TABLE_MESSAGES,
    get_metadata,
    get_tables,
    row_to_envelope,
)


class MailboxUnavailableError(RuntimeError):
    """mailbox 存储不可用（未配置 DB、建表失败或调用方要求时的失败返回）。

    读侧（drain）遇到该异常应跳过本轮并告警；写侧（入站）应返回 5xx 让发送方重试，
    绝不假成功。
    """


class MailboxQuotaExceededError(RuntimeError):
    """会话未处理邮件已达额度上限，投递被拒绝。"""


class MailboxContentTooLargeError(ValueError):
    """单条内容超过长度上限，投递被拒绝（不截断）。"""


@dataclass(frozen=True)
class EnqueueResult:
    """入队结果：**事实**（本对象字段）+ **动作**（:attr:`action` 派生）。

    字段全部是"存储层自己可知的事实"，不做任何对投递方意图的猜测；``action`` 只是
    这些事实的标准映射（见 :func:`agent_mailbox.schema.resolve_ingest_action`）。

    Attributes:
        message_id: 本次结果所指向记录的幂等键。新建时即本次键；未新建时为**已存在或
            被合并到的那条记录**的键（可能与投递方发来的键不同）。
        created: 本次投递是否在 mailbox**新建了一条记录**。这是纯事实，MUST NOT 被
            读作"是否已被接收"——键命中一条仍待处理的记录时同样为 ``False``，但该邮件
            已经在库中并会被消费。
        envelope_type: 结果所指向记录的信封类型（未新建时为库里那条的真值）。
        session_id: 结果所指向记录的会话标识（未新建时为库里那条的真值，用于识别跨会话撞键）。
        state: 结果所指向记录的状态（新建时为 ``pending``）。
        reason: ``created=False`` 的原因；``created=True`` 时 MUST 为 None。
        payload_matches: ``duplicate_key`` 时本次载荷与库中记录是否等价；``steer``
            不存正文，恒为 True。
        key_conflict: 键命中，但已有记录属于别的会话或别的信封类型。
    """

    message_id: str
    created: bool
    envelope_type: EnvelopeType
    session_id: str
    state: MailboxState
    reason: EnvelopeNotCreatedReason | None = None
    payload_matches: bool = True
    key_conflict: bool = False

    @property
    def action(self) -> IngestAction:
        """投递方的下一步动作（事实 → 动作的标准映射）。"""
        return resolve_ingest_action(
            created=self.created,
            envelope_type=self.envelope_type,
            reason=self.reason,
            state=self.state,
            payload_matches=self.payload_matches,
            key_conflict=self.key_conflict,
        )


@dataclass(frozen=True)
class MailboxSessionStats:
    """单会话的观测量（用于替代原先的过期兜底）。

    Attributes:
        session_id: 会话标识。
        pending: 待处理条数。
        claimed: 已认领未确认条数。
        unprocessed: ``pending + claimed`` 条数。
        oldest_unprocessed_at: 最老的未处理邮件的创建时间，无未处理邮件时 None。
        next_lease_expiry: 最近一次租约到期时间，无认领中邮件时 None。
        session_updated_at: 会话行 ``updated_at``（每次入队/认领刷新）。
    """

    session_id: str
    pending: int
    claimed: int
    unprocessed: int
    oldest_unprocessed_at: datetime | None
    next_lease_expiry: datetime | None
    session_updated_at: datetime | None


# ---------------------------------------------------------------------------
# 引擎注册
# ---------------------------------------------------------------------------

_engine_lock = Lock()
_engine: Engine | None = None
_dialect: str | None = None
_messages_table: Table | None = None
_sessions_table: Table | None = None


def _extract_sync_engine(engine: Engine | AsyncEngine) -> Engine:
    """从传入的引擎提取同步 Engine。

    与 ``src/billing/db/engine.py`` 同策略：直接传同步 Engine 时原样返回；传入 AsyncEngine
    时从其 URL 派生一个独立同步 Engine（不用 ``sync_engine`` 属性——异步驱动创建出来的
    底层同步引擎在 asyncio 上下文之外无法建连，会抛 ``MissingGreenlet``）。
    """
    if isinstance(engine, AsyncEngine):
        url_obj = make_url(engine.url)
        drivername = str(url_obj.drivername)
        if drivername == "postgresql+psycopg_async":
            url_obj = url_obj.set(drivername="postgresql+psycopg")
        elif drivername == "sqlite+aiosqlite":
            url_obj = url_obj.set(drivername="sqlite+pysqlite")
        from sqlalchemy import create_engine as _create_sync_engine

        return _create_sync_engine(
            url_obj,
            pool_size=2,
            max_overflow=4,
            pool_pre_ping=True,
            pool_recycle=3600,
        )
    return engine


def _widen_source_column(engine: Engine, dialect: str) -> None:
    """幂等迁移：把 ``source`` 列从定长 ``VARCHAR(n)`` 放宽为 ``TEXT``。

    来源自本改动起是**自由字符串**（不再限定 ``qa_backend`` / ``ingest`` /
    ``in_process`` 三个取值），旧的 ``VARCHAR(32)`` 会把较长的来源标注拒在 DB 层
    （写侧表现为 503，且原因难查）。``create_all(checkfirst=True)`` 不会改动已存在的表，
    故在此显式迁移：只在列**带长度限制**时执行一次 ``ALTER COLUMN ... TYPE TEXT``，
    已经是 ``TEXT`` 则跳过（重复启动无副作用）。

    仅 PostgreSQL 需要（生产方言）：SQLite 仅用于本地单测且不校验 ``VARCHAR`` 长度。

    Args:
        engine: 同步引擎。
        dialect: SQLAlchemy 方言名。
    """
    if dialect != "postgresql":
        return
    inspector = inspect(engine)
    if not inspector.has_table(TABLE_MESSAGES, schema=MAILBOX_SCHEMA):
        return
    for column in inspector.get_columns(TABLE_MESSAGES, schema=MAILBOX_SCHEMA):
        if column["name"] != "source":
            continue
        column_type = column["type"]
        if not (isinstance(column_type, String) and column_type.length is not None):
            return
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"ALTER TABLE {MAILBOX_SCHEMA}.{TABLE_MESSAGES} "
                    "ALTER COLUMN source TYPE TEXT"
                )
            )
        log_info("agent mailbox: migrated source column to TEXT")
        return


def _ensure_trigger_new_run_column(engine: Engine, dialect: str) -> None:
    """幂等迁移：为已有表补上 ``trigger_new_run`` 列（默认 ``true``，NOT NULL）。

    ``create_all(checkfirst=True)`` 不会改动已存在的表，而该列是本能力的新增字段
    （空闲会话唤醒资格），因此老部署升级时必须显式补列，否则入站写入会因缺列失败
    （表现为 503，且原因难查）。``ADD COLUMN`` 带默认值时 PostgreSQL 会为既有行回填
    ``true``，与契约默认值一致（老邮件按"可唤醒"处理）。

    仅 PostgreSQL 需要（生产方言）；SQLite 仅用于本地单测且每次都是新建表。

    Args:
        engine: 同步引擎。
        dialect: SQLAlchemy 方言名。
    """
    if dialect != "postgresql":
        return
    inspector = inspect(engine)
    if not inspector.has_table(TABLE_MESSAGES, schema=MAILBOX_SCHEMA):
        return
    columns = {
        column["name"]
        for column in inspector.get_columns(TABLE_MESSAGES, schema=MAILBOX_SCHEMA)
    }
    if "trigger_new_run" in columns:
        return
    with engine.begin() as conn:
        conn.execute(
            text(
                f"ALTER TABLE {MAILBOX_SCHEMA}.{TABLE_MESSAGES} "
                "ADD COLUMN trigger_new_run BOOLEAN NOT NULL DEFAULT true"
            )
        )
    log_info("agent mailbox: added trigger_new_run column")


def configure_engine(engine: Engine | AsyncEngine | None) -> bool:
    """注册 mailbox 使用的引擎并幂等建表。

    与 ``src/billing/db/engine.py::configure_engine`` 同一调用时机（AgentOS 启动入口），
    复用 agno ``PostgresDb`` 的**同步** engine，不新建连接池。表与 agno 自身表同 schema
    （PostgreSQL 落在 ``ai`` 下），建表前先 ``CREATE SCHEMA IF NOT EXISTS``；
    建表后执行幂等列迁移（``source`` 放宽为 ``TEXT``，见 :func:`_widen_source_column`）。

    Args:
        engine: 同步或异步 SQLAlchemy 引擎；传 None 表示显式标记"存储不可用"
            （未配置 DB 的环境，如纯单测）。

    Returns:
        bool: 是否可用。False 表示未注册或建表/校验失败，此时读侧 drain 跳过 + 告警，
        写侧入站返回 5xx。
    """
    global _engine, _dialect, _messages_table, _sessions_table
    with _engine_lock:
        if engine is None:
            _engine = None
            _dialect = None
            _messages_table = None
            _sessions_table = None
            log_warning("agent mailbox store disabled: no db engine configured")
            return False
        try:
            sync_engine = _extract_sync_engine(engine)
            dialect = sync_engine.dialect.name
            messages, sessions = get_tables(dialect)
            if dialect == "postgresql":
                with sync_engine.begin() as conn:
                    conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {MAILBOX_SCHEMA}"))
            get_metadata().create_all(sync_engine, checkfirst=True)
            _widen_source_column(sync_engine, dialect)
            _ensure_trigger_new_run_column(sync_engine, dialect)
        except Exception as exc:  # noqa: BLE001
            _engine = None
            _dialect = None
            _messages_table = None
            _sessions_table = None
            log_warning(f"agent mailbox store disabled: init failed: {exc}")
            return False
        _engine = sync_engine
        _dialect = dialect
        _messages_table = messages
        _sessions_table = sessions
        log_info(f"agent mailbox store enabled (dialect={dialect})")
        return True


def is_available() -> bool:
    """mailbox 存储是否可用（已注册引擎且建表成功）。"""
    return _engine is not None


def _require_tables() -> tuple[Engine, Table, Table]:
    """取当前引擎与表对象；不可用时抛 :class:`MailboxUnavailableError`。"""
    if _engine is None or _messages_table is None or _sessions_table is None:
        raise MailboxUnavailableError("agent mailbox store is not configured")
    return _engine, _messages_table, _sessions_table


# ---------------------------------------------------------------------------
# 同步实现（每次调用一个完整事务，仅供 to_thread 内执行）
# ---------------------------------------------------------------------------


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _upsert_session_row(conn, sessions: Table, session_id: str, now: datetime) -> None:
    """upsert 会话行（额度校验的串行化点）。

    计数用"会话行锁 + 实时 count(*)"而不是冗余计数列：计数列需要额外的一致性维护与
    对账，而每条会话的未处理量很小，带索引的 ``count(*)`` 成本可接受。
    """
    if _dialect == "postgresql":
        stmt = pg_insert(sessions).values(
            session_id=session_id, created_at=now, updated_at=now
        )
    else:
        stmt = sqlite_insert(sessions).values(
            session_id=session_id, created_at=now, updated_at=now
        )
    stmt = stmt.on_conflict_do_update(
        index_elements=["session_id"], set_={"updated_at": now}
    )
    conn.execute(stmt)


def _lock_session_row(conn, sessions: Table, session_id: str) -> None:
    """对会话行加行级锁，串行化同会话的并发投递（SQLite 无该语法，靠写事务串行）。"""
    conn.execute(
        select(sessions.c.session_id)
        .where(sessions.c.session_id == session_id)
        .with_for_update()
    ).first()


def _unprocessed_count(conn, messages: Table, session_id: str) -> int:
    """统计会话未处理（``pending`` + ``claimed``）邮件数。"""
    return int(
        conn.execute(
            select(func.count())
            .select_from(messages)
            .where(
                messages.c.session_id == session_id,
                messages.c.state.in_(
                    [MailboxState.pending.value, MailboxState.claimed.value]
                ),
            )
        ).scalar_one()
    )


def apply_claim_row_lock(statement, dialect: str):
    """按方言给认领查询加载行级锁。

    生产路径只走 PostgreSQL：``FOR UPDATE SKIP LOCKED`` 保证多 pod 并发认领时
    "每条邮件只被一个 run 拿到"，且不会互相阻塞。SQLite（**仅本地单测使用**）不支持
    ``SKIP LOCKED``，此处降级为不加锁——单测按"单连接串行"验证状态机语义。

    Args:
        statement: 认领用的 SQLAlchemy ``Select``。
        dialect: SQLAlchemy 方言名（``postgresql`` / ``sqlite``）。

    Returns:
        加载了（或不加载）行级锁的查询语句。
    """
    if dialect == "postgresql":
        return statement.with_for_update(skip_locked=True)
    return statement


def _envelope_fingerprint(envelope: MailboxEnvelope) -> tuple[str, str]:
    """信封载荷指纹：``(content, 规范化后的 payload)``，用于判定"等价重试"。

    payload 用 ``sort_keys`` 规范化，键序差异不算不同内容；序列化失败回退 ``str()``，
    保证对象总能比较。``source``/``urgency`` 不参与指纹——它们不影响"内容是否等价"。
    ``trigger_new_run`` 同样不参与：它是投递指令而非内容，把它并进指纹会让"投递方只想
    补一个唤醒开关"的重投被判成载荷不等价（``resend_new_key``），从而制造重复邮件。
    """
    payload = ""
    if envelope.payload:
        try:
            payload = json.dumps(envelope.payload, ensure_ascii=False, sort_keys=True)
        except (TypeError, ValueError):
            payload = str(envelope.payload)
    return envelope.content or "", payload


def _payload_matches(existing: MailboxEnvelope, incoming: MailboxEnvelope) -> bool:
    """本次载荷与库中已有记录的载荷是否等价。

    ``steer`` 信封不存正文（事实源在 QA 后端），无法比较，恒判为等价——它的动作由
    记录的生命周期决定（见 :func:`agent_mailbox.schema.resolve_ingest_action`）。
    """
    if incoming.envelope_type is EnvelopeType.steer:
        return True
    return _envelope_fingerprint(existing) == _envelope_fingerprint(incoming)


def _enqueue_sync(engine: Engine, messages: Table, sessions: Table, envelope: MailboxEnvelope) -> EnqueueResult:
    """入队事务：会话行锁串行化 → 幂等 → steer 去重 → 额度 → 插入。"""
    content = envelope.content
    if content is not None:
        size = len(content.encode("utf-8"))
        limit = max_content_bytes()
        if size > limit:
            raise MailboxContentTooLargeError(
                f"content too large: {size} bytes > limit {limit} bytes"
            )

    now = _utcnow()
    with engine.begin() as conn:
        # 会话行锁在幂等判断之前：同会话并发投递全部串行化，额度校验才有意义。
        _upsert_session_row(conn, sessions, envelope.session_id, now)
        _lock_session_row(conn, sessions, envelope.session_id)

        # 幂等：message_id 为主键。冲突即视为已存在，不覆盖载荷（内容不可变）。
        # 该分支必须排在 steer 去重之前：message_id 是表级主键，先判它才能把"键重复"
        # 变成干净的幂等响应，否则后续 INSERT 会撞主键约束（表现为 503，误导投递方）。
        existing_row = conn.execute(
            select(messages).where(messages.c.message_id == envelope.message_id)
        ).first()
        if existing_row is not None:
            existing = row_to_envelope(existing_row)
            return EnqueueResult(
                message_id=existing.message_id,
                created=False,
                envelope_type=existing.envelope_type,
                session_id=existing.session_id,
                state=existing.state,
                reason=EnvelopeNotCreatedReason.duplicate_key,
                payload_matches=_payload_matches(existing, envelope),
                key_conflict=(
                    existing.session_id != envelope.session_id
                    or existing.envelope_type is not envelope.envelope_type
                ),
            )

        # steer 记录去重：同会话未处理状态下至多保留一条，避免信号把额度占满。
        if envelope.envelope_type is EnvelopeType.steer:
            duplicate_row = conn.execute(
                select(messages)
                .where(
                    messages.c.session_id == envelope.session_id,
                    messages.c.envelope_type == EnvelopeType.steer.value,
                    messages.c.state.in_(
                        [MailboxState.pending.value, MailboxState.claimed.value]
                    ),
                )
                .order_by(messages.c.created_at.asc(), messages.c.message_id.asc())
                .limit(1)
            ).first()
            if duplicate_row is not None:
                duplicate = row_to_envelope(duplicate_row)
                return EnqueueResult(
                    message_id=duplicate.message_id,
                    created=False,
                    envelope_type=duplicate.envelope_type,
                    session_id=duplicate.session_id,
                    state=duplicate.state,
                    reason=EnvelopeNotCreatedReason.session_merged,
                )

        quota = session_quota()
        current = _unprocessed_count(conn, messages, envelope.session_id)
        if current >= quota:
            raise MailboxQuotaExceededError(
                f"mailbox quota exceeded for session {envelope.session_id}: "
                f"{current} unprocessed >= limit {quota}"
            )

        conn.execute(
            insert(messages).values(
                message_id=envelope.message_id,
                session_id=envelope.session_id,
                envelope_type=envelope.envelope_type.value,
                source=envelope.source,
                urgency=envelope.urgency.value,
                content=envelope.content,
                payload=envelope.payload,
                trigger_new_run=envelope.trigger_new_run,
                created_at=envelope.created_at,
                state=MailboxState.pending.value,
                claimed_run_id=None,
                lease_until=None,
                processed_run_id=None,
                processed_at=None,
            )
        )
    return EnqueueResult(
        message_id=envelope.message_id,
        created=True,
        envelope_type=envelope.envelope_type,
        session_id=envelope.session_id,
        state=MailboxState.pending,
    )


def _claim_sync(
    engine: Engine,
    messages: Table,
    sessions: Table,
    *,
    session_id: str | None,
    run_id: str,
    limit: int,
    lease_seconds_value: int,
    envelope_types: Sequence[EnvelopeType] | None,
    message_ids: Sequence[str] | None,
) -> list[MailboxEnvelope]:
    """认领（或按 ``message_id`` 续租）事务。"""
    now = _utcnow()
    lease_until = now + timedelta(seconds=lease_seconds_value)
    with engine.begin() as conn:
        if message_ids is not None:
            # 续租模式：只处理指定邮件，避免运行中的邮件被误判为丢失而重投。
            ids = list(message_ids)
            if not ids:
                return []
            renew_stmt = (
                update(messages)
                .where(
                    messages.c.message_id.in_(ids),
                    messages.c.state == MailboxState.claimed.value,
                )
                .values(lease_until=lease_until)
            )
            if run_id:
                renew_stmt = renew_stmt.where(messages.c.claimed_run_id == run_id)
            conn.execute(renew_stmt)
            rows = conn.execute(
                select(messages).where(
                    messages.c.message_id.in_(ids),
                    messages.c.state == MailboxState.claimed.value,
                )
            ).fetchall()
            return [row_to_envelope(row) for row in rows]

        claimable = or_(
            messages.c.state == MailboxState.pending.value,
            and_(
                messages.c.state == MailboxState.claimed.value,
                messages.c.lease_until < now,
            ),
        )
        stmt = (
            select(messages)
            .where(messages.c.session_id == session_id, claimable)
            # steer 优先于同批其他信封；同类型内按 created_at 升序。
            .order_by(
                case(
                    (messages.c.envelope_type == EnvelopeType.steer.value, 0), else_=1
                ),
                messages.c.created_at.asc(),
                messages.c.message_id.asc(),
            )
            .limit(limit)
        )
        if envelope_types:
            stmt = stmt.where(
                messages.c.envelope_type.in_([item.value for item in envelope_types])
            )
        # 行级锁按方言加载：PostgreSQL 用 FOR UPDATE SKIP LOCKED，避免多 pod 双消费。
        rows = conn.execute(apply_claim_row_lock(stmt, _dialect or "sqlite")).fetchall()
        claimed_ids = [row._mapping["message_id"] for row in rows]
        if claimed_ids:
            conn.execute(
                update(messages)
                .where(messages.c.message_id.in_(claimed_ids))
                .values(
                    state=MailboxState.claimed.value,
                    claimed_run_id=run_id,
                    lease_until=lease_until,
                )
            )
            conn.execute(
                update(sessions)
                .where(sessions.c.session_id == (session_id or ""))
                .values(updated_at=now)
            )
        return [
            row_to_envelope(row).model_copy(
                update={
                    "state": MailboxState.claimed,
                    "claimed_run_id": run_id,
                    "lease_until": lease_until,
                }
            )
            for row in rows
        ]


def _mark_processed_sync(
    engine: Engine, messages: Table, ids: Sequence[str], run_id: str
) -> list[MailboxEnvelope]:
    """确认处理事务：写 ``processed`` / ``processed_run_id`` / ``processed_at``。

    幂等：已是 ``processed`` 的记录不再更新（重试确认不会报错，也不会改写首次确认归属），
    因此返回值只含**本次真正推进到 ``processed``** 的邮件——调用方据此区分"这次确认产生
    了新的处理事实"与"重复确认"（异步任务通知的处理回报只在首次确认时发生，靠它避免重投
    带出重复回报）。

    实现选型：**先按同一条件 SELECT 再 UPDATE**，而不是 ``UPDATE ... RETURNING``。
    RETURNING 在 PostgreSQL 与 SQLite（本仓单测方言）上都支持，但"先查后改"在同一个事务里
    既能顺手把行内容交给调用方，又不引入任何方言差异；这里没有并发写同一批行的场景
    （确认按 run 收口，重试落在同一协程内）。

    Args:
        engine: 同步引擎。
        messages: 邮件表对象。
        ids: 待确认的邮件幂等键。
        run_id: 确认归属的 run 标识。

    Returns:
        list[MailboxEnvelope]: 本次被推进到 ``processed`` 的邮件（状态字段已按本次确认
        的取值回写，调用方可直接读 ``source`` / ``payload``）。
    """
    message_ids = list(ids)
    if not message_ids:
        return []
    now = _utcnow()
    with engine.begin() as conn:
        # 条件与下面的 UPDATE 逐字一致：查到的就是本次将被推进的行（幂等重试查不到行）。
        rows = conn.execute(
            select(messages).where(
                messages.c.message_id.in_(message_ids),
                messages.c.state != MailboxState.processed.value,
            )
        ).fetchall()
        if not rows:
            return []
        conn.execute(
            update(messages)
            .where(
                messages.c.message_id.in_(message_ids),
                messages.c.state != MailboxState.processed.value,
            )
            .values(
                state=MailboxState.processed.value,
                processed_run_id=run_id,
                processed_at=now,
                lease_until=None,
            )
        )
    return [
        row_to_envelope(row).model_copy(
            update={
                "state": MailboxState.processed,
                "processed_run_id": run_id,
                "processed_at": now,
                "lease_until": None,
            }
        )
        for row in rows
    ]


def _release_sync(engine: Engine, messages: Table, ids: Sequence[str], run_id: str | None) -> int:
    """归还租约事务：把 ``claimed`` 邮件放回 ``pending``，供后续安全点重新认领。"""
    message_ids = list(ids)
    if not message_ids:
        return 0
    stmt = (
        update(messages)
        .where(
            messages.c.message_id.in_(message_ids),
            messages.c.state == MailboxState.claimed.value,
        )
        .values(
            state=MailboxState.pending.value,
            claimed_run_id=None,
            lease_until=None,
        )
    )
    if run_id:
        stmt = stmt.where(messages.c.claimed_run_id == run_id)
    with engine.begin() as conn:
        result = conn.execute(stmt)
        return int(result.rowcount or 0)


def _peek_sync(
    engine: Engine,
    messages: Table,
    *,
    session_id: str,
    limit: int,
    envelope_types: Sequence[EnvelopeType] | None,
) -> list[MailboxEnvelope]:
    """只读查询待处理邮件（不改状态、不加锁）。"""
    stmt = (
        select(messages)
        .where(
            messages.c.session_id == session_id,
            messages.c.state.in_(
                [MailboxState.pending.value, MailboxState.claimed.value]
            ),
        )
        .order_by(
            case((messages.c.envelope_type == EnvelopeType.steer.value, 0), else_=1),
            messages.c.created_at.asc(),
            messages.c.message_id.asc(),
        )
        .limit(limit)
    )
    if envelope_types:
        stmt = stmt.where(
            messages.c.envelope_type.in_([item.value for item in envelope_types])
        )
    with engine.begin() as conn:
        rows = conn.execute(stmt).fetchall()
    return [row_to_envelope(row) for row in rows]


def _session_stats_sync(
    engine: Engine, messages: Table, sessions: Table, session_id: str
) -> MailboxSessionStats:
    """读取单会话观测量。"""
    with engine.begin() as conn:
        pending = int(
            conn.execute(
                select(func.count())
                .select_from(messages)
                .where(
                    messages.c.session_id == session_id,
                    messages.c.state == MailboxState.pending.value,
                )
            ).scalar_one()
        )
        claimed = int(
            conn.execute(
                select(func.count())
                .select_from(messages)
                .where(
                    messages.c.session_id == session_id,
                    messages.c.state == MailboxState.claimed.value,
                )
            ).scalar_one()
        )
        oldest = conn.execute(
            select(func.min(messages.c.created_at)).where(
                messages.c.session_id == session_id,
                messages.c.state.in_(
                    [MailboxState.pending.value, MailboxState.claimed.value]
                ),
            )
        ).scalar_one_or_none()
        next_lease = conn.execute(
            select(func.min(messages.c.lease_until)).where(
                messages.c.session_id == session_id,
                messages.c.state == MailboxState.claimed.value,
            )
        ).scalar_one_or_none()
        updated_at = conn.execute(
            select(sessions.c.updated_at).where(sessions.c.session_id == session_id)
        ).scalar_one_or_none()
    return MailboxSessionStats(
        session_id=session_id,
        pending=pending,
        claimed=claimed,
        unprocessed=pending + claimed,
        oldest_unprocessed_at=oldest,
        next_lease_expiry=next_lease,
        session_updated_at=updated_at,
    )


def _find_stale_claims_sync(
    engine: Engine, messages: Table, *, stale_after_seconds: int, limit: int
) -> list[MailboxEnvelope]:
    """找出"已认领但长时间未确认处理"的邮件。

    没有单独的"续租次数"列，故以"仍处于 ``claimed`` 且创建时间早于阈值"作为异常信号：
    租约被反复延长的邮件会一直停在 ``claimed``，其创建时间会随时间越过阈值。
    """
    cutoff = _utcnow() - timedelta(seconds=stale_after_seconds)
    with engine.begin() as conn:
        rows = conn.execute(
            select(messages)
            .where(
                messages.c.state == MailboxState.claimed.value,
                messages.c.created_at < cutoff,
            )
            .order_by(messages.c.created_at.asc())
            .limit(limit)
        ).fetchall()
    return [row_to_envelope(row) for row in rows]


# ---------------------------------------------------------------------------
# 异步门面
# ---------------------------------------------------------------------------


async def enqueue(envelope: MailboxEnvelope) -> EnqueueResult:
    """入队一条邮件（幂等）。

    Args:
        envelope: 待入队信封；``content`` 超长时抛 :class:`MailboxContentTooLargeError`，
            会话未处理量达额度时抛 :class:`MailboxQuotaExceededError`。

    Returns:
        EnqueueResult: 入队**事实** + 由事实映射出的投递方动作（:attr:`EnqueueResult.action`）。
        命中 ``message_id`` 幂等或 ``steer`` 会话级合并时 ``created=False``，
        且不覆盖已有载荷。

    Raises:
        MailboxUnavailableError: 存储未配置。
        MailboxContentTooLargeError: 内容超过单条长度上限。
        MailboxQuotaExceededError: 会话未处理邮件已达额度。
    """
    engine, messages, sessions = _require_tables()
    return await asyncio.to_thread(
        _enqueue_sync, engine, messages, sessions, envelope
    )


async def claim(
    *,
    session_id: str | None = None,
    run_id: str,
    limit: int | None = None,
    lease_seconds_value: int | None = None,
    envelope_types: Sequence[EnvelopeType] | None = None,
    message_ids: Sequence[str] | None = None,
) -> list[MailboxEnvelope]:
    """在单个事务内认领待处理邮件，或按 ``message_id`` 续租已认领邮件。

    认领条件为 ``pending`` 或租约已过期的 ``claimed``；PostgreSQL 下用
    ``FOR UPDATE SKIP LOCKED`` 避免多 pod 双消费。返回结果按 ``created_at`` 升序、
    ``steer`` 优先。

    Args:
        session_id: 会话标识（认领模式必填）。
        run_id: 发起本次认领的 run 标识，写入 ``claimed_run_id``（仅作归属标记）。
        limit: 单次认领条数上限，默认取 :func:`agent_mailbox.schema.drain_max_messages`。
        lease_seconds_value: 租约时长（秒），默认取配置值。
        envelope_types: 允许认领的信封类型；None 表示不限制。消费门禁据此收窄
            （例如数字员工场景只允许 ``steer``）。
        message_ids: 传入时进入**续租模式**：只对这批 ``claimed`` 邮件延长租约。

    Returns:
        list[MailboxEnvelope]: 认领到（或续租成功）的邮件。

    Raises:
        MailboxUnavailableError: 存储未配置。
    """
    engine, messages, sessions = _require_tables()
    effective_limit = limit if limit is not None else drain_max_messages()
    if effective_limit <= 0:
        return []
    effective_lease = (
        lease_seconds_value if lease_seconds_value is not None else lease_seconds()
    )
    return await asyncio.to_thread(
        _claim_sync,
        engine,
        messages,
        sessions,
        session_id=session_id,
        run_id=run_id,
        limit=effective_limit,
        lease_seconds_value=effective_lease,
        envelope_types=envelope_types,
        message_ids=message_ids,
    )


async def mark_processed(
    *, message_ids: Sequence[str], run_id: str
) -> list[MailboxEnvelope]:
    """确认处理：把邮件标记为 ``processed``。

    确认表示"邮件已被消费、且其内容已随该 run 的上下文持久化"。确认**独立于回复生成**：
    确认失败只允许重试确认，绝不因此重新生成回复。

    Args:
        message_ids: 待确认的邮件幂等键。
        run_id: 确认归属的 run 标识。

    Returns:
        list[MailboxEnvelope]: 本次真正推进到 ``processed`` 的邮件（已确认过的记录不重复
        计入，故重复确认返回空列表）。返回值供调用方按邮件来源决定后续动作——异步任务通知
        的处理回报正依赖"只有首次确认才有行"这一点（见
        ``agent_mailbox.async_job_confirm``）。

    Raises:
        MailboxUnavailableError: 存储未配置。
    """
    engine, messages, _ = _require_tables()
    return await asyncio.to_thread(_mark_processed_sync, engine, messages, message_ids, run_id)


async def release(*, message_ids: Sequence[str], run_id: str | None = None) -> int:
    """归还租约：把 ``claimed`` 邮件放回 ``pending``，供后续安全点重新认领。

    用于"认领了但本轮不注入"（例如超出注入预算）的场景。

    Args:
        message_ids: 待归还的邮件幂等键。
        run_id: 只归还属于该 run 认领的邮件；None 表示不校验归属。

    Returns:
        int: 实际归还的条数。

    Raises:
        MailboxUnavailableError: 存储未配置。
    """
    engine, messages, _ = _require_tables()
    return await asyncio.to_thread(_release_sync, engine, messages, message_ids, run_id)


async def peek(
    *,
    session_id: str,
    limit: int | None = None,
    envelope_types: Sequence[EnvelopeType] | None = None,
) -> list[MailboxEnvelope]:
    """只读查看会话待处理邮件（不改状态），供巡检与测试使用。

    Args:
        session_id: 会话标识。
        limit: 返回条数上限，默认取 :func:`agent_mailbox.schema.drain_max_messages`。
        envelope_types: 只查看指定信封类型；None 表示不限制。

    Returns:
        list[MailboxEnvelope]: 待处理/已认领邮件，``steer`` 优先、``created_at`` 升序。

    Raises:
        MailboxUnavailableError: 存储未配置。
    """
    engine, messages, _ = _require_tables()
    effective_limit = limit if limit is not None else drain_max_messages()
    return await asyncio.to_thread(
        _peek_sync,
        engine,
        messages,
        session_id=session_id,
        limit=effective_limit,
        envelope_types=envelope_types,
    )


async def registered_job_ids(session_id: str) -> set[str]:
    """异步读取会话关联的全部异步任务标识，不改变邮件消费状态。

    Args:
        session_id: 平台侧的会话标识。

    Returns:
        当前会话已收到注册通知的任务标识，覆盖所有历史轮次。

    Raises:
        MailboxUnavailableError: 存储未配置。
    """
    engine, messages, _ = _require_tables()
    return await asyncio.to_thread(
        read_registered_job_ids, engine, messages, session_id
    )


async def session_stats(session_id: str) -> MailboxSessionStats:
    """读取单会话观测量（未处理计数、租约到期时间、会话行 ``updated_at``）。

    Args:
        session_id: 会话标识。

    Returns:
        MailboxSessionStats: 观测量快照。

    Raises:
        MailboxUnavailableError: 存储未配置。
    """
    engine, messages, sessions = _require_tables()
    return await asyncio.to_thread(
        _session_stats_sync, engine, messages, sessions, session_id
    )


async def find_stale_claims(
    *, stale_after_seconds: int, limit: int = 50
) -> list[MailboxEnvelope]:
    """找出长时间停留在 ``claimed`` 状态的邮件，用于替代原先的过期兜底告警。

    Args:
        stale_after_seconds: 自创建时间起超过该秒数仍未确认处理即视为异常。
        limit: 返回条数上限。

    Returns:
        list[MailboxEnvelope]: 异常邮件列表，``created_at`` 升序。

    Raises:
        MailboxUnavailableError: 存储未配置。
    """
    engine, messages, _ = _require_tables()
    return await asyncio.to_thread(
        _find_stale_claims_sync,
        engine,
        messages,
        stale_after_seconds=stale_after_seconds,
        limit=limit,
    )
