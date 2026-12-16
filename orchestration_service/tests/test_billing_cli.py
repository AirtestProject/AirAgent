# coding=utf-8
"""离线日报表 CLI 冒烟测试。

覆盖：
  - 新入口 ``billing.cli.daily_refresh.main`` 的参数、区间与退出码；
  - table/json/csv 三种输出格式；
  - ``--from-logs`` 查询取 log **原始金额**（审计口径），即使同次调用带 ``--write-daily``；
  - ``--from-logs --write-daily`` 只回填 daily 表、不回写 log；
  - 日模式查询取 daily **回填后**金额；
  - 旧转发入口 ``python -m db.scripts.token_usage_daily_refresh`` 输出与退出码一致。

价格在测试中被替换为不联网的替身；日历直接使用本地配置。
"""

from __future__ import annotations

import os
import sys
from datetime import date, datetime, timezone

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

_DAY = date(2026, 8, 21)
# 2026-08-21 05:00 UTC == 2026-08-21 13:00 Asia/Shanghai，落在 _DAY 内。
_CREATED_AT = datetime(2026, 8, 21, 5, 0, tzinfo=timezone.utc).replace(tzinfo=None)
_MODEL = "cli-model"


class _NoNetworkPricing:
    """定价替身：preload 不发网络请求，算费返回固定金额。"""

    async def preload(self, model_ids):
        self.preloaded = list(model_ids)

    def calculate_cost(self, model_id, **kwargs):
        return 0.25


@pytest.fixture
def cli_engine(monkeypatch):
    """独立 sqlite 内存引擎与不联网的定价预热。"""
    from billing.cli import daily_refresh as cli_module
    from billing.reporting import daily as reporting_daily
    from billing_testkit import configure_test_engine, reset_test_engine

    engine = create_engine(
        "sqlite://",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    configure_test_engine(engine)
    monkeypatch.setattr(reporting_daily, "QaAgentPricingStrategy", _NoNetworkPricing)
    # 引擎已由测试装配：跳过 CLI 的 PGDB_URL 自建引擎分支。
    monkeypatch.setattr(cli_module, "_init_engine_from_env", lambda: None)
    try:
        yield engine
    finally:
        reset_test_engine()
        engine.dispose()


def _insert_log(
    engine,
    *,
    run_id: str,
    cost: float,
    input_tokens: int = 100_000,
    session_id: str = "sess-1",
) -> None:
    """插入一条明细行（cost=0 表示"写入时定价缺失"的历史行）。"""
    from billing.db.schema import token_usage_log

    with engine.begin() as conn:
        conn.execute(
            token_usage_log.insert().values(
                run_id=run_id,
                scope="loop_agent",
                agent_id="agent-1",
                session_id=session_id,
                project="proj",
                email="u@x.com",
                workflow_run_id="wf-1",
                model_id=_MODEL,
                input_tokens=input_tokens,
                total_tokens=input_tokens,
                cost=cost,
                created_at=_CREATED_AT,
            )
        )


def _run_cli(argv: list[str], capsys) -> tuple[int, str]:
    """执行 CLI main，返回 (退出码, stdout)。"""
    from billing.cli.daily_refresh import main

    code = main(argv)
    return code, capsys.readouterr().out


def test_cli_formats_and_exit_codes(cli_engine, capsys):
    """三种输出格式都能正常返回 0；起止日期倒置返回 1。"""
    _insert_log(cli_engine, run_id="run-1", cost=0.5)

    code, out = _run_cli(
        ["--from-logs", "--start", "2026-08-21", "--end", "2026-08-21"], capsys
    )
    assert code == 0
    assert "run" not in out  # table 输出不含 run_id 列
    assert "proj" in out

    code, out = _run_cli(
        ["--from-logs", "--start", "2026-08-21", "--end", "2026-08-21", "--format", "json"],
        capsys,
    )
    assert code == 0
    assert '"total_cost": 0.5' in out

    code, out = _run_cli(
        ["--start", "2026-08-21", "--end", "2026-08-21", "--format", "csv"], capsys
    )
    assert code == 0
    assert out.splitlines()[0].startswith("date,project,email,agent_id,scope")

    code, _ = _run_cli(["--start", "2026-08-22", "--end", "2026-08-21"], capsys)
    assert code == 1


def test_from_logs_keeps_audit_cost_even_with_write_daily(cli_engine, capsys):
    """``--from-logs --write-daily`` 的查询结果仍取 log 原始金额。"""
    _insert_log(cli_engine, run_id="run-paid", cost=0.5)
    _insert_log(cli_engine, run_id="run-missing-cost", cost=0.0)

    code, out = _run_cli(
        [
            "--from-logs",
            "--write-daily",
            "--verbose",
            "--format",
            "json",
            "--start",
            "2026-08-21",
            "--end",
            "2026-08-21",
        ],
        capsys,
    )

    assert code == 0
    # 查询口径：log 原始金额 0.5 + 0.0；回填值 0.25 不得替换查询结果。
    assert '"total_cost": 0.5' in out
    assert '"total_cost": 0.75' not in out


def test_write_daily_backfills_without_rewriting_log(cli_engine, capsys):
    """``--write-daily`` 只回填 daily 表：log 保持原值，日查询取回填后金额。"""
    _insert_log(cli_engine, run_id="run-paid", cost=0.5)
    _insert_log(cli_engine, run_id="run-missing-cost", cost=0.0)

    code, _ = _run_cli(
        ["--from-logs", "--write-daily", "--start", "2026-08-21", "--end", "2026-08-21"],
        capsys,
    )
    assert code == 0

    with cli_engine.begin() as conn:
        log_costs = sorted(
            float(row[0]) for row in conn.execute(text("SELECT cost FROM token_usage_log"))
        )
        daily_costs = [
            float(row[0])
            for row in conn.execute(text("SELECT cost FROM token_usage_daily"))
        ]
    # log 未被回写。
    assert log_costs == [0.0, 0.5]
    # daily 汇总 = 已有正金额 0.5 + 缺失金额按当前定价回填 0.25。
    assert daily_costs == [pytest.approx(0.75)]

    code, out = _run_cli(
        ["--start", "2026-08-21", "--end", "2026-08-21", "--format", "json"], capsys
    )
    assert code == 0
    assert '"total_cost": 0.75' in out


def test_legacy_cli_forwarder_matches_new_cli(cli_engine, capsys):
    """旧转发入口输出与退出码与新命令一致，弃用告警只走 stderr。"""
    from db.scripts import token_usage_daily_refresh as legacy

    _insert_log(cli_engine, run_id="run-1", cost=0.5)

    code = legacy.main(
        ["--from-logs", "--format", "json", "--start", "2026-08-21", "--end", "2026-08-21"]
    )
    captured = capsys.readouterr()

    assert code == 0
    assert '"total_cost": 0.5' in captured.out
    # 弃用告警在 stderr，不污染 stdout 的 json/csv/table 输出。
    assert "billing.cli.daily_refresh" in captured.err

def test_cli_reports_missing_pgdb_url(monkeypatch):
    """未设 ``PGDB_URL`` 且未装配引擎时返回退出码 1（部署缺配置的兜底行为）。"""
    from billing.cli import daily_refresh as cli_module
    from billing_testkit import reset_test_engine

    reset_test_engine()
    monkeypatch.delenv(cli_module.ENV_PGDB_URL, raising=False)

    assert cli_module.main([]) == 1
