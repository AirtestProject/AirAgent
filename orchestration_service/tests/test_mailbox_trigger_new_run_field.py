# coding=utf-8
"""``trigger_new_run`` 字段的契约与存储单测（空闲会话唤醒资格）。

覆盖：默认值为 ``True`` / ``steer`` 信封被强制为 ``False`` / 入库-读出往返 /
入站报文缺省与显式关闭 / ``steer`` 报文声明该字段被忽略 / 字段差异不破坏入站幂等 /
PG 幂等列迁移只在缺列时执行。
"""

from __future__ import annotations

import os
import sys
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

from mailbox_testkit import new_store_engine  # noqa: E402

import asyncio  # noqa: E402

from agent_mailbox import store  # noqa: E402
from agent_mailbox.api import INGEST_PATH, get_agent_mailbox_router  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    EnvelopeType,
    IngestAction,
    MailboxEnvelope,
)

SESSION = "session-trigger"


@pytest.fixture(autouse=True)
def setup_store():
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    yield engine
    store.configure_engine(None)


def _client() -> TestClient:
    async def _scanner(content: str) -> dict[str, Any]:
        return {"safe": True, "issues": []}

    app = FastAPI()
    app.include_router(get_agent_mailbox_router(scanner=_scanner))
    return TestClient(app)


def _payload(**overrides: Any) -> dict[str, Any]:
    body = {
        "message_id": "m-1",
        "session_id": SESSION,
        "envelope_type": "message",
        "content": "异步任务已完成",
    }
    body.update(overrides)
    return body


def _peek(session_id: str = SESSION):
    return asyncio.run(store.peek(session_id=session_id, limit=50))


# ---------------------------------------------------------------------------
# 契约模型
# ---------------------------------------------------------------------------


def test_message_envelope_defaults_to_trigger():
    """``message`` 信封缺省具备唤醒资格。"""
    envelope = MailboxEnvelope(
        message_id="m-1",
        envelope_type=EnvelopeType.message,
        session_id=SESSION,
        source=DEFAULT_MAILBOX_SOURCE,
        content="内容",
    )

    assert envelope.trigger_new_run is True


def test_steer_envelope_forces_trigger_off():
    """``steer`` 信封即使显式声明开启也会被强制为 ``False``（信封不变量）。"""
    envelope = MailboxEnvelope(
        message_id="s-1",
        envelope_type=EnvelopeType.steer,
        session_id=SESSION,
        source=DEFAULT_MAILBOX_SOURCE,
        trigger_new_run=True,
    )

    assert envelope.trigger_new_run is False
    assert envelope.source == "steer"


# ---------------------------------------------------------------------------
# 存储往返
# ---------------------------------------------------------------------------


def test_trigger_flag_survives_store_round_trip():
    """``trigger_new_run=false`` 入库后可被原样读出（唤醒判定依赖库中真值）。"""
    asyncio.run(
        store.enqueue(
            MailboxEnvelope(
                message_id="m-off",
                envelope_type=EnvelopeType.message,
                session_id=SESSION,
                source=DEFAULT_MAILBOX_SOURCE,
                content="不唤醒",
                trigger_new_run=False,
            )
        )
    )
    asyncio.run(
        store.enqueue(
            MailboxEnvelope(
                message_id="m-on",
                envelope_type=EnvelopeType.message,
                session_id=SESSION,
                source=DEFAULT_MAILBOX_SOURCE,
                content="唤醒",
            )
        )
    )

    states = {item.message_id: item.trigger_new_run for item in _peek()}

    assert states == {"m-off": False, "m-on": True}


def test_steer_record_is_stored_with_trigger_off():
    """``steer`` 记录落库后该字段为 ``False``（消费侧读库也不会误判）。"""
    asyncio.run(
        store.enqueue(
            MailboxEnvelope(
                message_id="s-1",
                envelope_type=EnvelopeType.steer,
                session_id=SESSION,
                source="steer",
                trigger_new_run=True,
            )
        )
    )

    records = _peek()

    assert [item.trigger_new_run for item in records] == [False]


# ---------------------------------------------------------------------------
# 入站报文
# ---------------------------------------------------------------------------


def test_ingest_without_field_enables_trigger():
    """报文未携带该字段时按默认开启入库。"""
    with _client() as client:
        response = client.post(INGEST_PATH, json=_payload())

    assert response.status_code == 202
    assert [item.trigger_new_run for item in _peek()] == [True]


def test_ingest_with_explicit_false_persists_off():
    """报文显式关闭时落库为关闭（该邮件不参与唤醒）。"""
    with _client() as client:
        response = client.post(INGEST_PATH, json=_payload(trigger_new_run=False))

    assert response.status_code == 202
    assert [item.trigger_new_run for item in _peek()] == [False]


def test_ingest_steer_ignores_trigger_flag():
    """``steer`` 报文声明该字段被忽略：受理成功且记录为关闭。"""
    with _client() as client:
        response = client.post(
            INGEST_PATH,
            json={
                "message_id": "s-1",
                "session_id": SESSION,
                "envelope_type": "steer",
                "trigger_new_run": True,
            },
        )

    assert response.status_code == 202
    records = _peek()
    assert [(item.envelope_type, item.trigger_new_run) for item in records] == [
        (EnvelopeType.steer, False)
    ]


def test_trigger_flag_difference_keeps_idempotency():
    """同键重投只改该字段不算载荷不等价：动作仍为 ``accepted`` 且首次取值保留。"""
    with _client() as client:
        first = client.post(INGEST_PATH, json=_payload(trigger_new_run=True))
        second = client.post(INGEST_PATH, json=_payload(trigger_new_run=False))

    assert first.json()["created"] is True
    body = second.json()
    assert body["created"] is False
    assert body["payload_matches"] is True
    assert body["action"] == IngestAction.accepted.value
    assert [item.trigger_new_run for item in _peek()] == [True]


# ---------------------------------------------------------------------------
# PG 幂等列迁移
# ---------------------------------------------------------------------------


class _FakeInspector:
    def __init__(self, columns: list[str]) -> None:
        self._columns = columns

    def has_table(self, name: str, schema: str | None = None) -> bool:
        return True

    def get_columns(self, name: str, schema: str | None = None) -> list[dict[str, Any]]:
        return [{"name": column} for column in self._columns]


class _FakeConnection:
    def __init__(self, executed: list[str]) -> None:
        self._executed = executed

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> bool:
        return False

    def execute(self, statement) -> None:
        self._executed.append(str(statement))


class _FakeEngine:
    def __init__(self, executed: list[str]) -> None:
        self._executed = executed

    def begin(self):
        return _FakeConnection(self._executed)


def test_pg_migration_adds_missing_column(monkeypatch):
    """列缺失时执行一次 ``ADD COLUMN``（老表升级路径）。"""
    executed: list[str] = []
    monkeypatch.setattr(store, "inspect", lambda engine: _FakeInspector(["content"]))

    store._ensure_trigger_new_run_column(_FakeEngine(executed), "postgresql")

    assert len(executed) == 1
    assert "ADD COLUMN trigger_new_run BOOLEAN NOT NULL DEFAULT true" in executed[0]


def test_pg_migration_is_idempotent_when_column_exists(monkeypatch):
    """列已存在时不执行任何 DDL（重复启动无副作用）。"""
    executed: list[str] = []
    monkeypatch.setattr(
        store, "inspect", lambda engine: _FakeInspector(["content", "trigger_new_run"])
    )

    store._ensure_trigger_new_run_column(_FakeEngine(executed), "postgresql")

    assert executed == []


def test_migration_skipped_for_sqlite(monkeypatch):
    """SQLite（仅本地单测）不执行 PG 专属 DDL。"""
    executed: list[str] = []

    store._ensure_trigger_new_run_column(_FakeEngine(executed), "sqlite")

    assert executed == []
