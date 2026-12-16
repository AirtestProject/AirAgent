# coding=utf-8
"""``post_run.prepared`` 的单元测试：引用消解、准备结果读写与脏值降级。

被测口径（对应交付原因）：
- 上游引用未必等于注册表 ``agent_id``（站点侧裸名/展示名）→ 唯一匹配的引用消解；
- 歧义/解析不到一律不猜（返回 ``None``，交由 hook 按既有降级语义给提示）；
- 准备结果按"引用或解析后的 agent_id"两种身份匹配，且脏形态一律按"无快照"处理。
"""

from __future__ import annotations

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import pytest  # noqa: E402

from digital_worker.availability import normalize_worker_agent  # noqa: E402
from post_run.prepared import (  # noqa: E402
    POST_RUN_PREPARED_WORKER_KEY,
    PreparedPostRunWorker,
    match_prepared_worker,
    prepare_post_run_worker,
    read_prepared_worker,
    resolve_worker_reference,
    store_prepared_worker,
    usable_prepared_worker,
)
from schema.agent_info import AgentInfo  # noqa: E402


def _worker(agent_id: str, **overrides) -> AgentInfo:
    payload: dict = {
        "agent_id": agent_id,
        "name": agent_id,
        "version": "1.0",
        "endpoint": f"http://example.invalid/agents/{agent_id}",
        "visible_scope": ["public"],
    }
    payload.update(overrides)
    return AgentInfo.model_validate(payload)


# ── 引用消解 ──


def test_exact_agent_id_wins():
    agents = [_worker("prj1-post"), _worker("prj2-post")]
    resolved = resolve_worker_reference("prj2-post", agents)
    assert resolved is not None and resolved.agent_id == "prj2-post"


def test_bare_name_resolves_by_unique_suffix():
    """上游下发站点侧裸名（与 ``digital_workers`` 条目同形态）→ 按 ``{group}-{name}`` 反解。"""
    agents = [_worker("prj1-hackernews-chat"), _worker("prj1-other")]
    resolved = resolve_worker_reference("hackernews-chat", agents)
    assert resolved is not None and resolved.agent_id == "prj1-hackernews-chat"


def test_bare_name_match_is_case_insensitive():
    agents = [_worker("prj1-HackerNews-Chat")]
    resolved = resolve_worker_reference("hackernews-chat", agents)
    assert resolved is not None and resolved.agent_id == "prj1-HackerNews-Chat"


def test_display_name_is_not_a_supported_reference():
    """展示名不是受支持的引用形态（未验证的假设已删除）→ 不猜、返回 None。"""
    agents = [
        _worker("prj1-post", display_name="会话归档员"),
        _worker("prj1-other", display_name="其他员工"),
    ]
    assert resolve_worker_reference("会话归档员", agents) is None


def test_ambiguous_or_unknown_reference_is_not_guessed():
    ambiguous = [_worker("prj1-post"), _worker("prj2-post")]
    assert resolve_worker_reference("post", ambiguous) is None
    assert resolve_worker_reference("not-exist", ambiguous) is None
    assert resolve_worker_reference("", ambiguous) is None


# ── 准备结果读写 ──


def test_store_and_read_roundtrip():
    state: dict = {}
    prepared = PreparedPostRunWorker(
        reference="hackernews-chat", worker=_worker("prj1-hackernews-chat")
    )
    store_prepared_worker(state, prepared)
    assert state[POST_RUN_PREPARED_WORKER_KEY] == prepared.model_dump(mode="json")
    # 会话态里落的是 JSON 可序列化形态（会话行整行落库），按引用读回等价
    assert read_prepared_worker(state, "hackernews-chat") == prepared
    assert read_prepared_worker(state, "prj1-hackernews-chat") is None
    assert read_prepared_worker(None, "hackernews-chat") is None


def test_store_none_clears_previous_snapshot():
    """上游撤销 post_hook 后必须清除快照，否则后续轮次可能按旧快照启动员工。"""
    state: dict = {}
    store_prepared_worker(state, PreparedPostRunWorker(reference="w", worker=_worker("g-w")))
    store_prepared_worker(state, None)
    assert POST_RUN_PREPARED_WORKER_KEY not in state


@pytest.mark.parametrize(
    "raw",
    [
        {"reference": "w"},  # 缺 worker
        "w",
        ["w"],
        {"reference": "w", "worker": {"agent_id": ""}},  # 员工 id 为空
    ],
)
def test_match_prepared_worker_rejects_dirty_payload(raw):
    assert match_prepared_worker(raw, "w") is None


def test_match_prepared_worker_accepts_model_and_dict():
    model = PreparedPostRunWorker(reference="w", worker=_worker("g-w"))
    assert match_prepared_worker(model, "w") is model
    assert match_prepared_worker(model.model_dump(mode="json"), "w") == model
    assert match_prepared_worker(model, "") is None


# ── 准备（注册表优先 / 快照兜底） ──


def test_prepare_uses_registry_snapshot_first():
    prepared = prepare_post_run_worker(
        "hackernews-chat",
        agents=[_worker("prj1-hackernews-chat")],
        previous_state=None,
    )
    assert prepared is not None
    assert prepared.reference == "hackernews-chat"
    assert prepared.worker.agent_id == "prj1-hackernews-chat"


def test_prepare_falls_back_to_previous_snapshot():
    previous = PreparedPostRunWorker(
        reference="hackernews-chat", worker=_worker("prj1-hackernews-chat")
    )
    state = {POST_RUN_PREPARED_WORKER_KEY: previous.model_dump(mode="json")}
    prepared = prepare_post_run_worker(
        "hackernews-chat", agents=[], previous_state=state
    )
    assert prepared is not None and prepared.worker.agent_id == "prj1-hackernews-chat"


def test_prepare_rejects_unusable_registry_and_snapshot():
    assert prepare_post_run_worker("w", agents=[], previous_state=None) is None
    assert prepare_post_run_worker("", agents=[_worker("g-w")]) is None
    # 注册表命中但不可用（禁用）→ 不准备；无快照 → 不准备
    assert (
        prepare_post_run_worker(
            "g-w", agents=[_worker("g-w", status="DISABLED")], previous_state=None
        )
        is None
    )
    # 快照存在但不可用（禁用）→ 不准备
    state = {
        POST_RUN_PREPARED_WORKER_KEY: PreparedPostRunWorker(
            reference="w", worker=_worker("g-w", status="DISABLED")
        ).model_dump(mode="json")
    }
    assert prepare_post_run_worker("w", agents=[], previous_state=state) is None


def test_usable_prepared_worker_applies_availability():
    """兜底取用同样过统一可用性判定，避免陈旧记录绕过可见性/启用状态。"""
    state = {
        POST_RUN_PREPARED_WORKER_KEY: PreparedPostRunWorker(
            reference="w", worker=_worker("g-w", visible_scope=["other-project"])
        ).model_dump(mode="json")
    }
    # 项目专属员工：本会话项目可见 → 取用；其他项目/无项目 → 不可用
    assert (
        usable_prepared_worker("w", previous_state=state, project="other-project")
        is not None
    )
    assert usable_prepared_worker("w", previous_state=state, project="proj") is None
    assert usable_prepared_worker("w", previous_state=state) is None
    assert usable_prepared_worker("", previous_state=state) is None
    assert usable_prepared_worker("w", previous_state=None) is None


def test_agent_info_signing_key_never_enters_state():
    """私钥密文不随快照进会话态（``AgentInfo.signing_key`` 为 ``exclude=True``）。"""
    worker = _worker(
        "g-w",
        need_auth=True,
        signing_key={"kid": "k1", "private_key_encrypted": "secret"},
    )
    state: dict = {}
    store_prepared_worker(state, PreparedPostRunWorker(reference="w", worker=worker))
    assert "secret" not in str(state)
    reloaded = normalize_worker_agent(state[POST_RUN_PREPARED_WORKER_KEY]["worker"])
    assert reloaded is not None and reloaded.signing_key is None
