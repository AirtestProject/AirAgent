"""在物理缺少私有发布单元的目录验证公共启动和真实工作流执行。"""

import sys
from types import SimpleNamespace

import pytest


def test_yaml_extensions_install_in_order(monkeypatch, tmp_path):
    """项目 YAML 中注册的安装函数按声明顺序执行。"""
    from extensions.bootstrap import install_configured_extensions
    from settings import reset_settings

    installed = []
    monkeypatch.setitem(sys.modules, "configured_extension", SimpleNamespace(
        install_first=lambda: installed.append("first"),
        install_second=lambda: installed.append("second"),
    ))
    config_file = tmp_path / "app.yaml"
    config_file.write_text(
        "extension_installers:\n"
        "  - configured_extension:install_first\n"
        "  - configured_extension:install_second\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("APP_CONFIG_FILE", str(config_file))
    reset_settings()

    install_configured_extensions()

    assert installed == ["first", "second"]


def test_explicit_missing_extension_fails(monkeypatch, tmp_path):
    """显式配置错误不能伪装成正常的公共空装配。"""
    from extensions.bootstrap import install_configured_extensions
    from settings import reset_settings

    config_file = tmp_path / "app.yaml"
    config_file.write_text(
        "extension_installers: [missing_private_extension:install]\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("APP_CONFIG_FILE", str(config_file))
    reset_settings()
    with pytest.raises(ModuleNotFoundError):
        install_configured_extensions()
