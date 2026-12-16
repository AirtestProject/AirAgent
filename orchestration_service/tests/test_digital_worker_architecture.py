"""数字员工职责依赖、门面约束及按需加载守卫。"""

import ast
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "src"
PACKAGE = SOURCE / "digital_worker"
HITL_PACKAGE = PACKAGE / "hitl"


def _imported_modules(path: Path) -> set[str]:
    """收集文件中的静态导入模块名，``from digital_worker import x`` 也展开为子模块。"""
    modules: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text("utf-8"))):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
            if node.module == "digital_worker":
                modules.update(f"digital_worker.{alias.name}" for alias in node.names)
    return modules


def _implementation_paths() -> list[Path]:
    """列出参与依赖守卫的实现文件，跳过包门面的 ``__init__``。"""
    return [
        path
        for path in (*PACKAGE.glob("*.py"), *HITL_PACKAGE.glob("*.py"))
        if path.stem != "__init__"
    ]


def _module_key(path: Path) -> str:
    """把实现文件映射为依赖图键；hitl 子包模块带 ``hitl.`` 前缀。"""
    if path.parent == HITL_PACKAGE:
        return f"hitl.{path.stem}"
    return path.stem


def test_internal_dependencies_are_acyclic_and_do_not_use_shims():
    """生产内部不绕经包根或兼容层，也不消费其他数字员工模块私有符号。"""
    paths = _implementation_paths()
    dependencies = {_module_key(path): set() for path in paths}
    for path in paths:
        key = _module_key(path)
        for node in ast.walk(ast.parse(path.read_text("utf-8"))):
            if isinstance(node, ast.ImportFrom) and node.module:
                assert node.module != "digital_worker", path.name
                if not node.module.startswith("digital_worker."):
                    continue
                target = ".".join(node.module.split(".")[1:])
                assert target != "hitl", path.name
                assert all(not alias.name.startswith("_") for alias in node.names), path.name
                assert target in dependencies, f"{key} -> {target}"
                dependencies[key].add(target)
    visiting = set()
    visited = set()

    def visit(module):
        assert module not in visiting, f"导入环: {module}"
        if module in visited:
            return
        visiting.add(module)
        for target in dependencies.get(module, ()):
            visit(target)
        visiting.remove(module)
        visited.add(module)

    for module in dependencies:
        visit(module)
    assert not any(target.startswith("hitl.") for target in dependencies["streaming"])
    assert not dependencies["stream_observers"] & {"streaming", "hitl.flow"}
    assert not dependencies["transport"] & {"streaming", "stream_observers", "hitl.flow"}
    assert "l3_collection" not in dependencies
    assert not dependencies["hitl.waiter"] & {"hitl.flow", "streaming", "hitl.responses"}
    assert dependencies["hitl.payloads"] == {"hitl.requirements"}
    assert dependencies["hitl.presentation"] == {"hitl.requirements"}


def test_digital_worker_does_not_import_workflow():
    """数字员工包不反向依赖编排包，共享规则应归入中立模块。"""
    for path in PACKAGE.rglob("*.py"):
        workflow_imports = {
            module for module in _imported_modules(path)
            if module == "workflow" or module.startswith("workflow.")
        }
        assert not workflow_imports, f"{path.relative_to(PACKAGE)}: {workflow_imports}"


def test_legacy_compat_modules_are_not_reintroduced():
    """执行入口已收敛到 ``DigitalWorker``，旧兼容层不得以转发模块形式回归。"""
    assert not (PACKAGE / "executor.py").exists()
    assert not (PACKAGE / "runtime.py").exists()
    # 旧快照续跑依赖的 paused/continue 路径已删除，不得以兼容模块形式回归。
    assert not (HITL_PACKAGE / "legacy.py").exists()
    assert not (HITL_PACKAGE / "context.py").exists()


def test_removed_hitl_entries_have_no_remaining_consumers():
    """生产及测试均迁移身份上下文，旧流模块不得保留续跑别名或转发。"""
    for directory in (SOURCE, SOURCE.parent / "tests"):
        for root, children, filenames in os.walk(directory):
            children[:] = [name for name in children if name not in {"tmp", "__pycache__"}]
            for filename in filenames:
                if not filename.endswith(".py"):
                    continue
                path = Path(root) / filename
                for node in ast.walk(ast.parse(path.read_text("utf-8"))):
                    if isinstance(node, ast.Import):
                        assert all(
                            alias.name != "digital_worker.hitl.context" for alias in node.names
                        ), path
                    elif isinstance(node, ast.ImportFrom):
                        assert node.module != "digital_worker.hitl.context", path
                        assert not (
                            node.module == "digital_worker.hitl"
                            and any(alias.name == "context" for alias in node.names)
                        ), path
    import digital_worker.streaming as streaming

    assert not hasattr(streaming, "stream_remote_continue")
    assert not hasattr(streaming, "_continue_kwargs")


def test_hitl_package_init_is_package_marker_only():
    """HITL 子包不再提供 re-export 门面，调用方直接导入实现模块。"""
    tree = ast.parse((HITL_PACKAGE / "__init__.py").read_text("utf-8"))
    assert len(tree.body) == 1
    assert ast.get_docstring(tree)


def test_hitl_implementation_modules_live_in_hitl_package():
    """HITL 职责模块集中在 hitl 子包，包根不再散落 ``hitl_*.py``。"""
    assert not list(PACKAGE.glob("hitl_*.py"))
    assert {
        "flow", "continuation", "payloads", "presentation",
        "requirements", "responses", "waiter",
    } <= {
        path.stem for path in HITL_PACKAGE.glob("*.py")
    }


def _modules_loaded_in_fresh_process(module: str, prefix: str) -> list[str]:
    """在独立进程导入 ``module``，返回随后已加载的 ``prefix`` 前缀模块名。"""
    script = (
        "import importlib,json,sys;"
        f"importlib.import_module({module!r});"
        "print(json.dumps(sorted(name for name in sys.modules "
        f"if name.startswith({prefix!r}))))"
    )
    environment = dict(os.environ, PYTHONPATH=str(SOURCE))
    result = subprocess.run(
        [sys.executable, "-c", script], cwd=SOURCE, env=environment,
        capture_output=True, text=True, check=True,
    )
    return json.loads(result.stdout.strip().splitlines()[-1])


@pytest.mark.parametrize("first", [
    "digital_worker.types", "digital_worker.ids", "digital_worker.direct",
])
def test_lightweight_contract_import_does_not_load_execution(first):
    """独立进程验证导入顺序，不依赖 pytest 已加载模块的状态。"""
    loaded = _modules_loaded_in_fresh_process(first, "digital_worker.")
    assert not {
        "digital_worker.worker", "digital_worker.stream_observers",
        "digital_worker.streaming", "digital_worker.hitl.flow",
    } & set(loaded)


@pytest.mark.parametrize("module", [
    "digital_worker.availability", "registry.visibility",
])
def test_visibility_import_does_not_load_workflow(module):
    """共享规则和执行准入在独立进程导入时均不加载编排包。"""
    assert _modules_loaded_in_fresh_process(module, "workflow") == []


def test_skill_sandbox_wrapper_import_is_lazy():
    """沙箱预置门面只服务少数 skill 员工，普通执行链导入 worker 不加载它。"""
    loaded = _modules_loaded_in_fresh_process("digital_worker.worker", "sandbox")
    assert "sandbox.cloud_agent_sandbox" not in loaded


def test_lazy_exports_preserve_identity_and_unknown_names_fail():
    """全部包根导出可解析，且与明确实现契约保持同一对象。"""
    import digital_worker
    from digital_worker import ids, worker

    for name in digital_worker.__all__:
        assert getattr(digital_worker, name) is not None
        assert name in dir(digital_worker)
    assert digital_worker.DigitalWorker is worker.DigitalWorker
    assert digital_worker.extract_parent_session_id is ids.extract_parent_session_id
    with pytest.raises(AttributeError):
        getattr(digital_worker, "missing_public_contract")


def test_execution_layer_entries_are_not_package_root_exports():
    """执行层入口由对象入口统一提供，包根不再做平行再导出。"""
    import digital_worker

    execution_entries = {
        "AggregatedHITLPayload",
        "DigitalWorkerPausedRun",
        "DigitalWorkerPauseSignal",
        "RetryPolicy",
        "build_remote_runnable",
        "build_remote_timeout_with_read_override",
        "handle_remote_hitl",
        "iter_runnable_events",
        "resolve_remote_target",
        "resolve_target_event_names",
        "rewrite_run_id",
        "schedule_remote_cancel",
        "stream_remote_continue",
        "stream_remote_run",
        "with_recovery",
    }
    assert execution_entries.isdisjoint(digital_worker.__all__)
    for name in execution_entries:
        with pytest.raises(AttributeError):
            getattr(digital_worker, name)


def test_new_implementation_modules_stay_bounded():
    """全部实现模块遵守统一规模守卫，不为流消费或续跑设置特殊行数指标。"""
    for path in _implementation_paths():
        assert len(path.read_text("utf-8").splitlines()) <= 1000, path.name


def test_streaming_owns_consumption_without_embedding_observation_domains():
    """删除旧消费者；流驱动器不直接依赖计费、L3 或追踪实现。"""
    assert not (PACKAGE / "event_consumer.py").exists()
    # 追踪的 span 生命周期与属性渲染由 tracer 单模块持有，不再另拆生命周期模块
    assert not (PACKAGE / "trace_flow.py").exists()
    imports = _imported_modules(PACKAGE / "streaming.py")
    assert not any(
        module == "digital_worker.hitl" or module.startswith("digital_worker.hitl.")
        for module in imports
    )
    assert not any(
        module.startswith(("billing", "opentelemetry"))
        or module == "digital_worker.tracer"
        for module in imports
    )
