"""沙箱缺配置降级、用途隔离及入口无副作用回归测试。"""

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from fastapi import FastAPI

from api.cloud_digital_worker_router import get_cloud_digital_worker_router
from digital_worker.hitl.continuation import stream_remote_continue
from digital_worker.worker import DigitalWorker
from sandbox import sandbox_config as configuration
from sandbox.availability import (
    SandboxDisabledError,
    get_run_sandbox_availability,
    get_sandbox_availability,
    get_skill_worker_availability,
)
from sandbox.cloud_agent_sandbox import CloudAgentSandbox
from sandbox.sandbox_client import SandboxClient
from sandbox.sandbox_session import AsyncSandboxSession, SandboxSession
from sandbox.workflow_support import local_skill_directory, prepare_user_sandbox
from sandbox_testkit import install_sandbox_configs, sandbox_config
from schema.agent_info import AgentInfo
from skills.sandbox.agent_skills import SandboxSkills
from tools.async_job_tools import AsyncJobTools
from tools.qa_platform_knowledge_tools import QAPlatformKnowledgeTools
from tools.sandbox_tools import SandboxToolKit


@pytest.fixture(autouse=True)
def configs(monkeypatch):
    """默认安装完整假配置，每个用例只修改待验证的字段。"""
    install_sandbox_configs(monkeypatch)


@pytest.mark.parametrize("field", [
    "server", "image", "k8s_host", "k8s_token", "namespace",
])
def test_missing_core_config_disables_sandbox(field):
    """核心配置缺失时禁用沙箱，提示不包含凭据。"""
    availability = get_sandbox_availability(config=sandbox_config(**{field: " "}))
    assert availability.mode == "disabled"
    assert field in availability.reason
    assert "test-token" not in availability.reason
    with pytest.raises(SandboxDisabledError, match="沙箱已禁用"):
        availability.require_enabled()


@pytest.mark.parametrize("field", ["csi_secret", "s3_endpoint", "s3_bucket"])
def test_missing_storage_only_degrades_persistence(field):
    """存储字段缺失不影响临时沙箱执行。"""
    availability = get_sandbox_availability(config=sandbox_config(**{field: ""}))
    assert availability.mode == "ephemeral"
    assert availability.enabled and not availability.persistent


def test_host_s3_credentials_are_not_required_for_csi():
    """持久化由 CSI Secret 鉴权，不强制宿主机的占位写入凭据。"""
    assert get_sandbox_availability(config=sandbox_config()).persistent


def test_empty_environment_can_preload_without_sdk_validation(monkeypatch):
    """两套配置均缺失也能完成启动预加载。"""
    for name in tuple(os.environ):
        if name.startswith(("SANDBOX_", "S3_", "K8S_", "PVC_", "CLOUD_AGENT_")):
            monkeypatch.delenv(name)
    monkeypatch.setattr(configuration, "_config_cache", {})
    validate = Mock(side_effect=AssertionError("不应构造 SDK 配置"))
    monkeypatch.setattr(configuration.SandboxConfig, "to_connection_config", validate)
    configuration.preload_sandbox_configs()
    assert not get_sandbox_availability().enabled
    assert not get_skill_worker_availability().enabled
    validate.assert_not_called()


def test_explicit_empty_images_disable_only_their_usage(monkeypatch):
    """显式空镜像不回退默认值，也不禁用其他用途。"""
    monkeypatch.setenv("CLOUD_AGENT_SANDBOX_IMAGE", " ")
    assert not get_skill_worker_availability().enabled
    assert get_sandbox_availability().enabled
    monkeypatch.setattr(configuration, "_config_cache", {})
    monkeypatch.setenv("SANDBOX_DEFAULT_IMAGE", " ")
    assert configuration.get_sandbox_config("default").image == ""


@pytest.mark.parametrize("field", ["server", "k8s_host", "k8s_token"])
@pytest.mark.asyncio
async def test_disabled_client_never_initializes_k8s_or_creates(monkeypatch, field):
    """缺配置时不初始化 K8s，更不访问沙箱服务。"""
    core = Mock(side_effect=AssertionError("不应初始化 K8s"))
    monkeypatch.setattr("sandbox.sandbox_client.CoreV1Api", core)
    client = SandboxClient(sandbox_cfg=sandbox_config(**{field: ""}))
    with pytest.raises(SandboxDisabledError):
        await client.create_or_connect("alice")
    core.assert_not_called()


@pytest.mark.asyncio
async def test_storage_degradation_skips_pvc_and_volume_mounts(monkeypatch):
    """验证真实创建分支跳过 PVC，且 SDK 不接收卷挂载参数。"""
    client = SandboxClient(sandbox_cfg=sandbox_config(csi_secret=""))
    client._find_sandbox_pod_via_k8s = AsyncMock(return_value=None)
    client._ensure_pvc = AsyncMock(side_effect=AssertionError("不应准备 PVC"))
    client._acquire_create_lease = AsyncMock(return_value="lease")
    client._release_create_lease = AsyncMock()
    manager = AsyncMock()
    manager.__aenter__.return_value = manager
    manager.list_sandbox_infos.return_value = SimpleNamespace(sandbox_infos=[])
    monkeypatch.setattr(
        "sandbox.sandbox_client.SandboxManager.create", AsyncMock(return_value=manager),
    )
    create = AsyncMock(return_value=SimpleNamespace(id="sb-temp"))
    monkeypatch.setattr("sandbox.sandbox_client.Sandbox.create", create)
    result = await client.create_or_connect("alice")
    client._ensure_pvc.assert_not_awaited()
    assert create.await_args.kwargs["volumes"] is None
    assert create.await_args.kwargs["metadata"]["backend"] == "none"
    assert result["pv"] is None and result["s3_prefix"] is None


@pytest.mark.asyncio
async def test_existing_persistent_workspace_is_not_silently_replaced(monkeypatch):
    """移除存储配置后不能将已有工作区替换为空的临时工作区。"""
    client = SandboxClient(sandbox_cfg=sandbox_config(csi_secret=""))
    manager = AsyncMock()
    manager.__aenter__.return_value = manager
    manager.list_sandbox_infos.return_value = SimpleNamespace(sandbox_infos=[object()])
    monkeypatch.setattr(
        "sandbox.sandbox_client.SandboxManager.create", AsyncMock(return_value=manager),
    )
    with pytest.raises(SandboxDisabledError, match="不自动切换"):
        await client.create_or_connect("alice")


@pytest.mark.asyncio
async def test_disabled_workflow_skips_creation_even_on_checkpoint_restore(monkeypatch):
    """检查点恢复也检查配置并清除失效的本地沙箱标识。"""
    install_sandbox_configs(monkeypatch, default=sandbox_config(k8s_host=""))
    from utils.workflow_checkpoint import checkpoint_restore_runtime

    state = {"sandbox_id": "old", "extra_data": {"sandbox_id": "old"}}
    step = SimpleNamespace(workflow_session=SimpleNamespace(session_data=state))
    client = SimpleNamespace(create_or_connect=AsyncMock())
    token = checkpoint_restore_runtime.set(object())
    try:
        result = await prepare_user_sandbox(step, client)
    finally:
        checkpoint_restore_runtime.reset(token)
    assert result.content["sandbox_disabled"] is True
    assert "sandbox_id" not in state and "sandbox_id" not in state["extra_data"]
    client.create_or_connect.assert_not_awaited()


@pytest.mark.asyncio
async def test_workflow_failure_is_run_local_and_next_run_can_recover():
    """准备失败只禁用本轮，新一轮可以重新准备成功。"""
    state = {"session_state": {"real_user_id": "top_alice@example.com"}}
    step = SimpleNamespace(workflow_session=SimpleNamespace(session_data=state))
    client = SimpleNamespace(create_or_connect=AsyncMock(side_effect=TimeoutError))
    assert (await prepare_user_sandbox(step, client)).content["sandbox_disabled"]
    client.create_or_connect.side_effect = [
        {"sandbox_id": "personal"}, {"sandbox_id": "group"},
    ]
    assert (await prepare_user_sandbox(step, client)).content["sandbox_id"] == "personal"
    assert "_sandbox_disabled_reason" not in state


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_call", [0, 1])
@pytest.mark.parametrize("disabled_error", [False, True])
async def test_prepare_failure_preserves_diagnostics(
    monkeypatch, failed_call, disabled_error,
):
    """记录异常类型和详情，仅将已脱敏的禁用原因透传给步骤与会话。"""
    safe_reason = "沙箱已禁用：已有持久化沙箱，不自动切换为临时沙箱。"
    exception = (
        SandboxDisabledError(safe_reason)
        if disabled_error else TimeoutError("连接沙箱服务超时")
    )
    expected_reason = (
        safe_reason if disabled_error else "沙箱已禁用：本轮沙箱准备失败。"
    )
    state = {
        "session_state": {"real_user_id": "top_alice@example.com"},
        "sandbox_id": "stale-personal",
        "extra_data": {"group_sandbox_id": "stale-group"},
    }
    step = SimpleNamespace(workflow_session=SimpleNamespace(session_data=state))
    results = [{"sandbox_id": "personal"}] * failed_call + [exception]
    client = SimpleNamespace(create_or_connect=AsyncMock(side_effect=results))
    warning = Mock()
    monkeypatch.setattr("sandbox.workflow_support.log_warning", warning)

    output = await prepare_user_sandbox(step, client)

    warning.assert_called_once_with(
        f"沙箱准备失败，降级为无沙箱运行: {type(exception).__name__}: {exception}"
    )
    assert output.content == {
        "sandbox_disabled": True, "reason": expected_reason,
    }
    assert state["_sandbox_disabled_reason"] == expected_reason
    assert "sandbox_id" not in state
    assert "group_sandbox_id" not in state["extra_data"]


@pytest.mark.asyncio
async def test_disabled_tools_do_not_open_sessions(monkeypatch):
    """各沙箱工具明确返回已禁用，且不发起会话连接。"""
    install_sandbox_configs(monkeypatch, default=sandbox_config(server=""))
    # 指向不存在的本地降级目录，验证"两边都没有知识"时的提示
    monkeypatch.setattr(
        "tools.qa_platform_knowledge_tools._LOCAL_DOC_DIR",
        Path(__file__).parent / "data" / "missing_qa_guides",
    )
    context = SimpleNamespace(session_state={
        "_session_extra_data": {"sandbox_id": "old"}, "_task_skill": ["demo"],
    })
    connect = AsyncMock(side_effect=AssertionError("不应连接沙箱"))
    monkeypatch.setattr(AsyncSandboxSession, "for_run_context", connect)
    assert "沙箱已禁用" in await SandboxToolKit().sandbox_bash("pwd", "test", run_context=context)
    skills = SandboxSkills()
    assert "沙箱已禁用" in json.loads(skills._get_skill_instructions("demo", context))["error"]
    script = skills._get_skill_script("demo", "run.py", run_context=context)
    assert "沙箱已禁用" in json.loads(script)["error"]
    assert "沙箱已禁用" in json.loads(skills._get_skill_reference("demo", "doc.md", context))["error"]
    with pytest.raises(SandboxDisabledError):
        SandboxSession.for_run_context(context)
    knowledge = QAPlatformKnowledgeTools()
    assert "暂无文档" in await knowledge.list_platform_docs(context)
    assert "暂无文档" in await knowledge.search_platform_knowledge(context, "demo")
    assert "文档不存在" in await knowledge.read_platform_doc(context, "demo.md", 1, 10)
    note = await AsyncJobTools()._save_result_to_sandbox("job", "content", context)
    assert "沙箱已禁用" in note and "/workspace" not in note
    connect.assert_not_awaited()


@pytest.mark.asyncio
async def test_disabled_sandbox_reads_local_guides(monkeypatch):
    """沙箱禁用时平台知识检索降级到 docs/guides 本地目录。"""
    install_sandbox_configs(monkeypatch, default=sandbox_config(server=""))
    monkeypatch.setattr(
        "tools.qa_platform_knowledge_tools._LOCAL_DOC_DIR",
        Path(__file__).parent / "data" / "qa_guides",
    )
    knowledge = QAPlatformKnowledgeTools()
    context = SimpleNamespace(session_state={})

    listing = await knowledge.list_platform_docs(context)
    assert "faq.md" in listing and "常见问题" in listing

    hits = await knowledge.search_platform_knowledge(context, "cron")
    assert "faq.md:2:定时任务通过 cron 配置" in hits

    body = await knowledge.read_platform_doc(context, "faq.md", 1, 2)
    assert "2: 定时任务通过 cron 配置" in body
    assert "https://example.com/faq" in body


@pytest.mark.parametrize("disabled_profile", ["default", "self"])
@pytest.mark.asyncio
async def test_profiles_are_isolated_and_route_rejects_before_lock(monkeypatch, disabled_profile):
    """两套配置独立降级，员工沙箱禁用时在获取预置锁前拒绝请求。"""
    install_sandbox_configs(monkeypatch, **{disabled_profile: sandbox_config(server="")})
    assert get_sandbox_availability().enabled is (disabled_profile != "default")
    assert get_skill_worker_availability().enabled is (disabled_profile != "self")
    wrapper = CloudAgentSandbox()
    wrapper.provision = AsyncMock()
    lock = AsyncMock(return_value=(True, ""))
    monkeypatch.setattr("api.cloud_digital_worker_router.acquire_inflight", lock)
    monkeypatch.setattr("digital_worker.provisioning.release", AsyncMock())
    app = FastAPI()
    app.include_router(get_cloud_digital_worker_router(wrapper))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    ) as client:
        response = await client.post(
            "/api/skill_digital_worker", json={"digital_worker_id": "worker"},
        )
    await asyncio.sleep(0)
    if disabled_profile == "self":
        assert response.status_code == 503
        assert response.json()["code"] == "SANDBOX_DISABLED"
        lock.assert_not_awaited()
        wrapper.provision.assert_not_awaited()
    else:
        assert response.status_code == 202
        wrapper.provision.assert_awaited_once()


@pytest.mark.parametrize("sandbox_id", ["", "existing"])
@pytest.mark.asyncio
async def test_disabled_skill_worker_rejects_initial_and_continued_runs(monkeypatch, sandbox_id):
    """首跑与续跑均返回不可用终态，不依赖是否已有沙箱标识。"""
    install_sandbox_configs(monkeypatch, self=sandbox_config(k8s_token=""))
    agent = AgentInfo(
        agent_id="worker", name="worker", version="1", worker_type="skills",
        sandbox_id=sandbox_id, endpoint="http://remote/agents/worker",
        visible_scope=["public"],
    )
    initial = [item async for item in DigitalWorker(agent).arun(
        instruction="test", step_id="step", run_session_id="session", user_id="user",
    )]
    continued = [item async for item in stream_remote_continue(
        step_id="step", agent_info=agent, updated_tool=None,
        paused_signal=SimpleNamespace(remote_run_id="remote"),
        continue_session_id="session", user_id="user", is_workflow_cancelled=AsyncMock(),
    )]
    assert initial[0].error_kind == continued[0].error_kind == "unavailable"
    assert "沙箱已禁用" in initial[0].error_message


def test_user_run_failure_does_not_disable_worker_profile():
    """用户本轮降级状态不传播到员工配置。"""
    state = {"_sandbox_disabled_reason": "沙箱已禁用：本轮准备失败。"}
    assert not get_run_sandbox_availability(session_state=state).enabled
    assert get_run_sandbox_availability(profile="self", session_state=state).enabled


def test_local_directory_is_session_isolated_and_cannot_escape_tmp():
    """会话标识不直接参与路径拼接，本地目录始终限制在临时目录中。"""
    directory = local_skill_directory("../../outside")
    assert directory.parent.name == "skills" and directory.parent.parent.name == "tmp"
    assert len(directory.name) == 64
    assert directory != local_skill_directory("other-session")


def test_user_profile_is_explicit_even_when_generic_client_uses_active(monkeypatch):
    """兼容通用客户端的激活配置，但用户入口不会串到员工集群。"""
    monkeypatch.setattr(configuration, "_active_key", "self")
    assert SandboxClient().get_availability().enabled
    install_sandbox_configs(monkeypatch, default=sandbox_config(server=""))
    monkeypatch.setattr(configuration, "_active_key", "self")
    assert not SandboxClient(config_key="default").get_availability().enabled
    assert get_skill_worker_availability().enabled


@pytest.mark.asyncio
async def test_disabled_user_workflow_keeps_local_instructions(monkeypatch, tmp_path):
    """无沙箱时保留技能文档的本地下载路径，不连接历史沙箱。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    install_sandbox_configs(monkeypatch, default=sandbox_config(server=""))
    state = {"sandbox_id": "stale", "extra_data": {"skills": [{"skill_name": "demo"}]}}
    step = SimpleNamespace(workflow_session=SimpleNamespace(
        session_id="session", session_data=state,
    ))
    local_dir = tmp_path / "skills"
    persist = AsyncMock()
    monkeypatch.setattr(
        "workflow.orchestration_workflow.local_skill_directory",
        lambda session_id: local_dir,
    )
    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", lambda: SimpleNamespace(
            skill_installer=SimpleNamespace(persist_downloaded_skills=persist),
        ),
    )
    remote = SimpleNamespace(get_sandbox=AsyncMock())
    result = await OrchestrationWorkflow._download_skills(
        SimpleNamespace(sandbox_client=remote), step,
    )
    assert result.content == str(local_dir) and state["_task_skill"] == ["demo"]
    remote.get_sandbox.assert_not_awaited()
    assert persist.await_args.args[2] == local_dir
