# coding=utf-8
"""计费契约与边界测试。

覆盖：
  - ``billing.models.TokenUsageRecord`` 的宽容归一化（缺失字段集中处理、不补时间）；
  - 计费专用暂存键只在 ``billing.usage.staging`` 拼写；
  - ``billing.db.schema`` 的结构纯度；
  - ``billing`` 与顶层 ``db`` 的依赖方向（含 CLI 转发入口例外）。

边界检查用 AST 与实际文件内容，不依赖代码行号。
"""

from __future__ import annotations

import ast
import os
import sys
from importlib import import_module
from importlib.util import resolve_name
from pathlib import Path
from typing import get_type_hints
from unittest.mock import Mock

_SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

import pytest  # noqa: E402

_BILLING_DIR = _SRC_DIR / "billing"
_DB_DIR = _SRC_DIR / "db"

# 计费专用暂存键：生产代码只允许在 staging 模块出现。
_STAGING_KEYS = (
    "_token_usage",
    "_token_requests",
    "_token_request_errors",
    "_token_settled_runs",
)

# 允许 ``db → billing`` 的唯一路径（旧 CLI 纯转发入口）。
_CLI_FORWARDER = _DB_DIR / "scripts" / "token_usage_daily_refresh.py"


# ---------------------------------------------------------------------------
# 契约：宽容归一化与旧暂停数据兼容
# ---------------------------------------------------------------------------


def test_normalize_record_fills_defaults_without_backfilling_time():
    """缺失字段集中补默认值；``request_time`` 保持缺失（不补当前时间）。"""
    from billing.models import normalize_token_usage_record

    record = normalize_token_usage_record({"run_id": "run-1", "model_id": "m"})

    assert record["run_id"] == "run-1"
    assert record["workflow_run_id"] == ""
    assert record["request_time"] is None
    assert record["scope"] == ""
    assert record["input_tokens"] == 0
    assert record["total_tokens"] == 0
    assert record["cost"] == 0.0


def test_normalize_record_does_not_mutate_input():
    """归一化返回新 dict，原记录（会话态里的那一份）保持不变。"""
    from billing.models import normalize_token_usage_record

    original = {"run_id": "run-1", "input_tokens": 5}
    normalized = normalize_token_usage_record(original)

    assert normalized is not original
    assert original == {"run_id": "run-1", "input_tokens": 5}


# ---------------------------------------------------------------------------
# 边界：暂存键单一来源、schema 纯度、依赖方向
# ---------------------------------------------------------------------------


def _iter_py_files(root: Path) -> list[Path]:
    return [p for p in root.rglob("*.py") if "__pycache__" not in p.parts]


def test_staging_keys_defined_only_in_staging_module():
    """计费专用键在生产代码里只有 ``billing.usage.staging`` 一处定义。

    说明类 docstring/注释可以提到键名（便于阅读），但**代码里的字符串常量**不允许在
    其它模块重复拼写，否则改键名时会漏改。
    """
    offenders: list[str] = []
    for path in _iter_py_files(_SRC_DIR):
        if path == _BILLING_DIR / "usage" / "staging.py" or "tmp" in path.parts:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        docstrings: set[int] = set()
        for node in ast.walk(tree):
            if isinstance(
                node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
            ):
                body = getattr(node, "body", None) or []
                if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
                    docstrings.add(id(body[0].value))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
                continue
            if id(node) in docstrings:
                continue
            for key in _STAGING_KEYS:
                if node.value == key:
                    offenders.append(f"{path.relative_to(_SRC_DIR)}: {key}")

    assert offenders == [], offenders


def test_schema_module_is_structure_only():
    """``billing.db.schema`` 只含表结构定义，不含引擎/查询/写入/算费与业务符号。"""
    schema_path = _BILLING_DIR / "db" / "schema.py"
    content = schema_path.read_text(encoding="utf-8")

    forbidden = (
        "configure_engine",
        "select(",
        "record_usage",
        "calculate_cost",
        "allow_zero",
        "split_user_id",
        "PUBLIC_SCOPES",
    )
    for symbol in forbidden:
        assert symbol not in content, symbol

    tree = ast.parse(content)
    imported_modules = {
        node.module
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    }
    imported_modules |= {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    for module in imported_modules:
        assert not module.startswith(
            ("billing.service", "billing.usage", "billing.pricing", "billing.reporting")
        ), module


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
        elif isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
    return modules


def test_billing_has_no_upward_dependency():
    """计费层不得依赖上层模块或内部集成。"""
    forbidden_roots = (
        "workflow",
        "agents",
        "api",
        "digital_worker",
        "internal",
        "post_run",
        "tools",
        "db",
    )
    offenders: list[str] = []
    for path in _iter_py_files(_BILLING_DIR):
        for module in _imported_modules(path):
            root = module.split(".")[0]
            if root in forbidden_roots:
                offenders.append(f"{path.relative_to(_SRC_DIR)} → {module}")

    assert offenders == [], offenders


def _private_billing_dependencies(source: str, package: str) -> list[str]:
    """检查源码通过导入或模块别名访问计费私有符号的越界依赖。"""
    tree = ast.parse(source)
    aliases: dict[str, str] = {}
    dependencies: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if node.level:
                module = resolve_name("." * node.level + module, package)
            if module != "billing" and not module.startswith("billing."):
                continue
            for alias in node.names:
                symbol = f"{module}.{alias.name}"
                aliases[alias.asname or alias.name] = symbol
                if alias.name.startswith("_"):
                    dependencies.add(symbol)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "billing" or alias.name.startswith("billing."):
                    aliases[alias.asname or alias.name.split(".")[0]] = (
                        alias.name if alias.asname else "billing"
                    )
    for node in ast.walk(tree):
        if not isinstance(node, ast.Attribute) or not node.attr.startswith("_"):
            continue
        parts = [node.attr]
        value = node.value
        while isinstance(value, ast.Attribute):
            parts.append(value.attr)
            value = value.value
        if isinstance(value, ast.Name) and value.id in aliases:
            dependencies.add(".".join([aliases[value.id], *reversed(parts)]))
    return sorted(dependencies)


@pytest.mark.parametrize(
    "source",
    [
        "from billing.pricing.parser import _parse_pricing_rule",
        "from .parser import _parse_pricing_rule",
        "import billing.pricing.parser as parser\nparser._parse_pricing_rule({})",
        "from billing.pricing import parser\nparser._parse_pricing_rule({})",
        "import billing.pricing.parser\n"
        "billing.pricing.parser._parse_pricing_rule({})",
    ],
)
def test_private_dependency_check_catches_imports_and_module_access(source):
    """边界检查同时识别私有导入、相对导入与模块别名访问。"""
    assert _private_billing_dependencies(source, "billing.pricing") == [
        "billing.pricing.parser._parse_pricing_rule"
    ]


def test_private_dependency_check_allows_local_private_names():
    """公共函数的本地私有别名与对象内部属性不构成模块间私有依赖。"""
    source = (
        "from billing.pricing.parser import parse_pricing_rule as _parse\n"
        "def _local():\n"
        "    return _parse({}), self._cache\n"
    )
    assert _private_billing_dependencies(source, "billing.pricing") == []


def test_billing_modules_use_only_public_cross_module_symbols():
    """生产计费模块之间只通过公共符号协作，私有辅助留在所属模块内。"""
    offenders: list[str] = []
    for path in _iter_py_files(_BILLING_DIR):
        relative_path = path.relative_to(_SRC_DIR)
        package = ".".join(relative_path.parent.parts)
        dependencies = _private_billing_dependencies(
            path.read_text(encoding="utf-8"), package
        )
        offenders.extend(f"{relative_path} → {symbol}" for symbol in dependencies)
    assert offenders == [], offenders


def test_record_usage_scope_annotation_is_resolvable():
    """单行写入入口的范围注解必须可求值，不能依赖延迟注解掩盖缺失导入。"""
    from billing.db.writer import record_usage
    from billing.models import TokenUsageScope

    assert get_type_hints(record_usage)["scope"] == TokenUsageScope


@pytest.mark.parametrize(
    "module_name, symbols",
    [
        ("billing.pricing.parser", {"parse_pricing_rule"}),
        ("billing.pricing.calculator", {"calculate_cost_from_rule"}),
        ("billing.db.repository", {"complete_project_email"}),
        (
            "billing.pricing.models",
            {"TIME_TIERED_POLICY", "WEEKEND_TIERED_POLICY", "HOLIDAY_TIERED_POLICY"},
        ),
    ],
)
def test_public_billing_helpers_are_explicitly_exported(module_name, symbols):
    """模块间协议显式导出，声明的公共符号均存在且不含私有名称。"""
    module = import_module(module_name)
    assert symbols <= set(module.__all__)
    assert all(not name.startswith("_") for name in module.__all__)
    assert all(hasattr(module, name) for name in module.__all__)


@pytest.mark.parametrize("email", [None, ""])
def test_complete_project_email_keeps_explicit_project(monkeypatch, email):
    """邮箱缺失不能覆盖显式项目，也不能触发身份兜底查询。"""
    from billing.db import repository

    lookup_engine = Mock(side_effect=AssertionError("显式项目不应查询数据库"))
    monkeypatch.setattr(repository, "get_engine", lookup_engine)

    assert repository.complete_project_email("project", email, "session-1") == (
        "project", ""
    )
    lookup_engine.assert_not_called()


@pytest.mark.parametrize("project", [None, "", "(unknown)"])
def test_complete_project_email_looks_up_missing_project(monkeypatch, project):
    """项目缺失或未知时，公共身份补全入口沿用会话查询兜底。"""
    from billing.db import repository

    engine = object()
    lookup = Mock(return_value=("session-project", "user@example.com"))
    monkeypatch.setattr(repository, "get_engine", lambda: engine)
    monkeypatch.setattr(repository, "resolve_project_email", lookup)

    assert repository.complete_project_email(project, None, "session-1") == (
        "session-project", "user@example.com"
    )
    lookup.assert_called_once_with(engine, "session-1")


def test_top_level_db_does_not_depend_on_billing_except_cli_forwarder():
    """顶层 ``db`` 只允许旧 CLI 转发入口 import ``billing``。"""
    offenders: list[str] = []
    for path in _iter_py_files(_DB_DIR):
        if path == _CLI_FORWARDER:
            continue
        for module in _imported_modules(path):
            if module == "billing" or module.startswith("billing."):
                offenders.append(f"{path.relative_to(_SRC_DIR)} → {module}")

    assert offenders == []


def test_cli_forwarder_stays_logic_free():
    """旧 CLI 转发入口只做转发：不解析参数、不查库、不写库。"""
    content = _CLI_FORWARDER.read_text(encoding="utf-8")

    for forbidden in ("argparse", "create_engine", "select(", "billing.reporting"):
        assert forbidden not in content, forbidden
    assert "billing.cli.daily_refresh" in content


def test_storage_does_not_import_pricing_or_compute_cost():
    """存储层不 import 定价模块、不出现算费调用。"""
    offenders: list[str] = []
    writer_path = _BILLING_DIR / "db" / "writer.py"
    for path in _iter_py_files(_BILLING_DIR / "db"):
        for module in _imported_modules(path):
            if module.startswith("billing.pricing"):
                offenders.append(f"{path.name} → {module}")
    assert offenders == []

    content = writer_path.read_text(encoding="utf-8")
    # 允许 docstring 提到算费语义，但不得调用定价函数。
    assert "calculate_run_cost(" not in content
    assert "calculate_cost(" not in content


def test_openapi_entrypoints_are_facade_only():
    """在线调用方不得直接访问 writer / 定价策略 / 暂存键。"""
    allowed_files = {
        _BILLING_DIR / "service.py",
        _BILLING_DIR / "settlement.py",
        _BILLING_DIR / "usage" / "direct.py",
        _BILLING_DIR / "usage" / "remote.py",
        _BILLING_DIR / "usage" / "collector.py",
        _BILLING_DIR / "usage" / "agno_adapter.py",
        _BILLING_DIR / "db" / "writer.py",
        _BILLING_DIR / "db" / "repository.py",
        _BILLING_DIR / "db" / "engine.py",
        _BILLING_DIR / "db" / "migrations.py",
        _BILLING_DIR / "reporting" / "daily.py",
        _BILLING_DIR / "reporting" / "summary.py",
        _BILLING_DIR / "cli" / "daily_refresh.py",
    }
    allowed_files |= set(_iter_py_files(_BILLING_DIR))
    # 旧 CLI 纯转发入口是唯一的 db → billing 例外（cron 切换后删除）。
    allowed_files.add(_CLI_FORWARDER)
    # 在线调用方只允许门面与数据类型；应用启动装配额外允许引擎注册。
    allowed_billing_modules = {
        "billing.service",
        "billing.models",
        "billing.db.engine",
    }

    offenders: list[str] = []
    for path in _iter_py_files(_SRC_DIR):
        if path in allowed_files:
            continue
        for module in _imported_modules(path):
            if module.startswith("billing.") and module not in allowed_billing_modules:
                offenders.append(f"{path.relative_to(_SRC_DIR)} → {module}")

    assert offenders == [], offenders


def test_reporting_builds_no_sql():
    """``reporting.daily`` 只调用存储入口，不自己拼 SQL（表与 SQL 留在存储层）。"""
    content = (_BILLING_DIR / "reporting" / "daily.py").read_text(encoding="utf-8")

    # 表名可以出现在 docstring 的说明里，但代码不得自己拼 SQL。
    for forbidden in ("select(", "func.", "and_(", "or_(", "update(", "delete("):
        assert forbidden not in content, forbidden


def test_pricing_core_has_no_io_dependencies():
    """定价的解析/选档/算费不依赖数据库、网络或上层计费模块。"""
    pure_modules = ("models.py", "parser.py", "calculator.py", "day_type.py")
    forbidden_roots = (
        "sqlalchemy",
        "httpx",
        "webapi",
        "billing.db",
        "billing.service",
        "billing.usage",
        "billing.reporting",
    )

    offenders: list[str] = []
    for name in pure_modules:
        path = _BILLING_DIR / "pricing" / name
        for module in _imported_modules(path):
            if module.startswith(forbidden_roots):
                offenders.append(f"{name} → {module}")
        content = path.read_text(encoding="utf-8")
        for forbidden in ("engine.begin(", "requests."):
            if forbidden in content:
                offenders.append(f"{name} 含 {forbidden}")

    assert offenders == [], offenders


def test_pricing_calculator_has_no_agno_business_types():
    """算费内核只用轻量日志函数，不 import Agno 的模型/事件/运行上下文类型。"""
    content = (_BILLING_DIR / "pricing" / "calculator.py").read_text(encoding="utf-8")

    for forbidden in (
        "from agno.agent",
        "from agno.run",
        "from agno.models",
        "RunContext",
        "RunOutput",
    ):
        assert forbidden not in content, forbidden
