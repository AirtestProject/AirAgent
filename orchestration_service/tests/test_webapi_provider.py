"""默认平台客户端的复用、统一替换与深拷贝契约。"""

import copy
from unittest.mock import Mock

import pytest

import webapi
from webapi import get_default_webapi_client, get_webapi_client
from webapi import provider


@pytest.fixture(autouse=True)
def isolate_default_client():
    """隔离默认客户端缓存，避免构造替身泄漏到其他用例。"""
    get_default_webapi_client.cache_clear()
    yield
    get_default_webapi_client.cache_clear()


def test_default_client_is_created_lazily_and_reused(monkeypatch):
    """首次获取时才构造客户端，两种公开入口复用同一个实例。"""
    client = object()
    constructor = Mock(return_value=client)
    monkeypatch.setattr(provider, "WebApiClient", constructor)

    constructor.assert_not_called()
    assert get_webapi_client() is client
    assert get_default_webapi_client() is client
    assert webapi.get_webapi_client() is client
    constructor.assert_called_once_with()


def test_single_override_reaches_imported_getters_and_tools(monkeypatch):
    """单点替换覆盖已导入的入口及工具构造，退出后恢复默认实例。"""
    from skills.dynamic_loaders.webskill import WebSkillsLoader
    from tools.workspace_tools import WorkspaceToolKit

    default_client = get_default_webapi_client()
    replacement = object()

    with monkeypatch.context() as patcher:
        patcher.setattr(provider, "get_default_webapi_client", lambda: replacement)
        assert get_webapi_client() is replacement
        assert webapi.get_webapi_client() is replacement
        assert WorkspaceToolKit().client is replacement
        assert WebSkillsLoader().client is replacement

    assert get_webapi_client() is default_client


def test_default_client_remains_deepcopy_safe():
    """工具持有默认客户端后仍可深拷贝，副本资源使用副本传输层。"""
    client = get_webapi_client()

    clone = copy.deepcopy(client)

    assert clone is not client
    assert clone.transport is not client.transport
    assert clone.workspace._transport is clone.transport
    assert clone.session._transport is clone.transport
    assert get_webapi_client() is client
