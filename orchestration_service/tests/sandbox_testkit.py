"""沙箱测试配置，避免测试依赖部署环境和真实凭据。"""

from sandbox.sandbox_config import SandboxConfig


def sandbox_config(**overrides) -> SandboxConfig:
    """返回完整的假配置，可按字段覆盖为缺失配置。"""
    fields = dict(
        namespace="sandbox-test", image="test-image", csi_secret="test-csi",
        server="http://sandbox.test", k8s_host="https://k8s.test",
        k8s_token="test-token", s3_bucket="qa-agent", s3_prefix="qa-agent",
        s3_endpoint="https://s3.test",
    )
    return SandboxConfig(**(fields | overrides))


def install_sandbox_configs(monkeypatch, **profiles) -> None:
    """为本用例安装独立配置注册表，并固定旧调用方的默认激活配置。"""
    from sandbox import sandbox_config as configuration

    monkeypatch.setattr(configuration, "_config_cache", {
        "default": sandbox_config(), "self": sandbox_config(), **profiles,
    })
    monkeypatch.setattr(configuration, "_active_key", "default")
    monkeypatch.setenv("CLOUD_AGENT_SANDBOX_IMAGE", "test-worker-image")
