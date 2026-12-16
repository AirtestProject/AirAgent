"""SandboxClient 命名、无存储沙箱索引与删除行为测试。"""

import os
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

# 当前沙箱配置在模块导入期校验服务地址，测试不发起真实网络请求。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from sandbox import sandbox_client as sandbox_client_module
from sandbox.sandbox_client import SandboxClient, _validate_prefix
from sandbox_testkit import sandbox_config


def _client_without_connections() -> SandboxClient:
    """构造不初始化 Kubernetes 客户端的测试实例。"""
    client = object.__new__(SandboxClient)
    client._prefix = "user"
    client._sandbox_cfg = sandbox_config()
    return client


def test_no_storage_uses_user_id_pvc_name() -> None:
    """无存储沙箱索引应同样由 user_id 推导，与挂存储模式同名。"""
    client = _client_without_connections()

    assert client._names("alice")["pvc"] == "user-alice-workspace-s3"


def test_names_are_per_user() -> None:
    """pvc 名按 user_id 区分，不同用户得到不同索引。"""
    client = _client_without_connections()

    assert client._names("alice")["pvc"] != client._names("bob")["pvc"]


def test_prefix_configures_pv_and_pvc_names() -> None:
    """prefix 参数同时作用于 pvc/pv 名，pv 名额外保留 'pv-' 前缀。"""
    client = _client_without_connections()
    client._prefix = "cm"

    names = client._names("alice")

    assert names["pvc"] == "cm-alice-workspace-s3"
    assert names["pv"] == "pv-cm-alice-s3"


def test_default_prefix_keeps_legacy_names() -> None:
    """默认 prefix="user" 应保持线上既有的 user-*/pv-user-* 命名不变。"""
    client = _client_without_connections()

    names = client._names("someone")

    assert names["pvc"] == "user-someone-workspace-s3"
    assert names["pv"] == "pv-user-someone-s3"


def test_names_require_user_id() -> None:
    """挂存储与不挂存储两种模式都应要求 user_id。"""
    client = _client_without_connections()

    with pytest.raises(ValueError, match="必须传 user_id"):
        client._names(None)


def test_pvc_name_length_limit() -> None:
    """pvc 名超 K8s label value 上限时应提前报错，而不是等 Pod 创建期失败。"""
    client = _client_without_connections()

    with pytest.raises(ValueError, match="过长"):
        client._names("w" * 50)


def test_prefix_must_be_valid() -> None:
    """非法 prefix 应被拒绝（大写、'.'、'_'、首尾 '-'、空串）。"""
    for bad in ("User", "user_", "user.", "-user", "user-", ""):
        with pytest.raises(ValueError, match="prefix"):
            _validate_prefix(bad)


def test_prefix_valid_values() -> None:
    """合法 prefix 应通过校验。"""
    for ok in ("user", "cm", "a", "a-b"):
        _validate_prefix(ok)  # 不抛异常即通过


def test_user_from_pvc_respects_prefix() -> None:
    """pvc 名反推 user 时应按实际 prefix 剥离。"""
    assert SandboxClient._user_from_pvc("user-someone-workspace-s3", "user") == "someone"
    assert SandboxClient._user_from_pvc("cm-someone-workspace-s3", "cm") == "someone"


@pytest.mark.asyncio
async def test_create_no_storage_sandbox_requires_user_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """公开创建接口在不挂存储模式下同样要求 user_id，且按 user 索引反查。"""
    client = _client_without_connections()
    find_sandbox = AsyncMock(return_value=("sandbox-1", "Running"))
    monkeypatch.setattr(client, "_find_sandbox_pod_via_k8s", find_sandbox)

    result = await client.create_or_connect(
        user_id="alice",
        mount_storage=False,
    )

    find_sandbox.assert_awaited_once_with("user-alice-workspace-s3", "none")
    assert result == {
        "sandbox_id": "sandbox-1",
        "user_id": "alice",
        "reused": True,
        "pvc": "user-alice-workspace-s3",
        "pv": None,
        "s3_prefix": None,
    }


@pytest.mark.asyncio
async def test_create_storage_sandbox_queries_backend_s3(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """挂存储模式的 K8s 快路径应带 backend=s3，与无存储模式区分。"""
    client = _client_without_connections()
    find_sandbox = AsyncMock(return_value=("sandbox-1", "Running"))
    monkeypatch.setattr(client, "_find_sandbox_pod_via_k8s", find_sandbox)

    result = await client.create_or_connect(
        user_id="alice",
        mount_storage=True,
    )

    find_sandbox.assert_awaited_once_with("user-alice-workspace-s3", "s3")
    assert result["pv"] == "pv-user-alice-s3"
    assert result["s3_prefix"] == "qa-agent/qa-agent/alice"


def test_public_delete_forwards_mount_storage(monkeypatch: pytest.MonkeyPatch) -> None:
    """公开删除接口应把挂载模式传给异步删除实现。"""
    client = _client_without_connections()
    delete = AsyncMock(return_value={"killed": [], "total": 0})
    monkeypatch.setattr(client, "_delete", delete)

    result = client.delete_sandbox(
        user_id="alice",
        mount_storage=False,
    )

    assert result == {"killed": [], "total": 0}
    delete.assert_awaited_once_with(
        "alice",
        mount_storage=False,
    )


@pytest.mark.asyncio
async def test_delete_queries_user_pvc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """异步删除实现应使用与创建一致的用户索引 + backend 查询沙箱。"""
    client = _client_without_connections()
    client._connection_config = lambda: object()
    manager = AsyncMock()
    manager.__aenter__.return_value = manager
    manager.__aexit__.return_value = None
    manager.list_sandbox_infos.return_value = SimpleNamespace(sandbox_infos=[])
    create_manager = AsyncMock(return_value=manager)
    monkeypatch.setattr(
        sandbox_client_module.SandboxManager,
        "create",
        create_manager,
    )

    result = await client._delete("alice", mount_storage=False)

    query = manager.list_sandbox_infos.await_args.args[0]
    assert query.metadata == {
        "pvc": "user-alice-workspace-s3",
        "backend": "none",
    }
    assert result == {"killed": [], "total": 0}
