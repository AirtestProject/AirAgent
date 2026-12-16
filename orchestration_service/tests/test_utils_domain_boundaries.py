"""工具模块迁移后的领域归属与轻量依赖守卫。"""

import ast
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest


SOURCE = Path(__file__).resolve().parents[1] / "src"
MIGRATIONS = {
    "hitl_snapshot": "digital_worker/hitl/snapshot.py",
    "hitl_config": "digital_worker/hitl/config.py",
    "hitl_registry": "digital_worker/hitl/registry.py",
    "hitl_reaper": "digital_worker/hitl/reaper.py",
    "hitl_continue_context": "workflow/continue_context.py",
    "hitl_persistence": "workflow/hitl_persistence.py",
    "remote_event_scope": "schema/remote_events.py",
    "digital_worker_inflight": "digital_worker/provisioning.py",
    "task_activity": "workflow/task_activity.py",
}


@pytest.mark.parametrize("original,target", MIGRATIONS.items())
def test_migrated_implementation_has_a_single_location(original, target):
    """已迁移实现只有一个位置，不重新引入工具兼容层。"""
    assert not (SOURCE / "utils" / f"{original}.py").exists()
    assert (SOURCE / target).is_file()


def test_production_imports_do_not_reference_migrated_utils():
    """生产代码从所属领域导入，不依赖历史工具路径。"""
    forbidden = {f"utils.{name}" for name in MIGRATIONS}
    for directory, children, filenames in os.walk(SOURCE):
        children[:] = [
            name for name in children if name not in {"tmp", "__pycache__"}
        ]
        for filename in filenames:
            if not filename.endswith(".py"):
                continue
            path = Path(directory) / filename
            for node in ast.walk(ast.parse(path.read_text("utf-8"))):
                if isinstance(node, ast.ImportFrom):
                    assert node.module not in forbidden, path
                    if node.module == "utils":
                        assert not (
                            {alias.name for alias in node.names} & MIGRATIONS.keys()
                        ), path
                elif isinstance(node, ast.Import):
                    assert not (
                        {alias.name for alias in node.names} & forbidden
                    ), path


@pytest.mark.parametrize("module", [
    "schema.remote_events",
    "digital_worker.request_context",
    "digital_worker.provisioning",
    "api.cloud_digital_worker_router",
])
def test_shared_contracts_do_not_load_execution_or_sandbox(module):
    """共享契约和预置门面不在导入时加载工作流、计费或沙箱实现。"""
    script = (
        "import importlib,json,sys;"
        f"importlib.import_module({module!r});"
        "print(json.dumps(sorted(sys.modules)))"
    )
    result = subprocess.run(
        [sys.executable, "-B", "-c", script],
        cwd=SOURCE,
        env=dict(os.environ, PYTHONPATH=str(SOURCE)),
        capture_output=True,
        text=True,
        check=True,
    )
    loaded = json.loads(result.stdout.strip().splitlines()[-1])
    assert not any(
        name.startswith(("billing", "workflow", "sandbox"))
        or name in {"digital_worker.worker", "digital_worker.streaming"}
        for name in loaded
    )


def test_hitl_registry_does_not_orchestrate_remote_execution():
    """状态存储不反向依赖取消、员工注册表、鉴权或执行用例。"""
    path = SOURCE / "digital_worker/hitl/registry.py"
    imported = {
        node.module
        for node in ast.walk(ast.parse(path.read_text("utf-8")))
        if isinstance(node, ast.ImportFrom)
    }
    assert not imported & {
        "digital_worker.cancel",
        "digital_worker.jwt_token_issuer",
        "digital_worker.hitl.flow",
        "digital_worker.streaming",
        "registry.store",
    }
    from digital_worker.hitl.registry import HitlRegistry
    from digital_worker.hitl import signal_protocol

    assert not hasattr(HitlRegistry, "try_acquire_continue_lock")
    assert not hasattr(HitlRegistry, "release_continue_lock")
    assert not hasattr(signal_protocol, "KEY_CONTINUE")


@pytest.mark.asyncio
async def test_pending_workflow_enumeration_decodes_and_deduplicates(monkeypatch):
    """索引枚举兼容文本、字节和字节数组，对重复扫描结果只处理一次。"""
    from digital_worker.hitl.registry import HitlRegistry

    async def scan_iter(**kwargs):
        assert kwargs == {"match": "hitl:by_workflow:*", "count": 100}
        yield "hitl:by_workflow:workflow-1"
        yield b"hitl:by_workflow:workflow-1"
        yield bytearray(b"hitl:by_workflow:workflow-2")
        yield "hitl:by_workflow:"

    client = SimpleNamespace(
        scan_iter=scan_iter, smembers=AsyncMock(return_value={b"hitl-1"}),
    )
    monkeypatch.setattr(HitlRegistry, "_get_async_redis", lambda self: client)

    pending = [
        entry async for entry in HitlRegistry().iter_pending_workflows()
    ]

    assert pending == [
        ("workflow-1", ["hitl-1"]), ("workflow-2", ["hitl-1"]),
    ]
