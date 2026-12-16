# coding=utf-8
"""云端数字员工沙箱门面：在Cloud Agent运行沙箱的集群创建沙箱并下发 skills、后台启动 code agent。

整个创建流程是可被API复用的异步服务：

1. 在集群配置上创建挂载存储的沙箱（按 ``digital_worker_id`` 推导索引名，
   复用既有 RUNNING 沙箱；PVC 挂载到 ``/workspace``，S3 持久化，数字员工
   工作数据跨沙箱重建保留）；
2. 先清空 ``/app/project/.claude/skills`` 目录，再把每个 skill（``SkillsResponse``，
   url 指向 zip）下载解压到 ``/app/project/.claude/skills/<skill_name>``（先落
   临时目录，成功后再原子替换，保证下载失败不残留半个 skill 目录）——沙箱内 skill
   精确等于本次请求的集合，不留被移除的旧 skill；
3. 把沙箱内 claude code 配置文件里的 ``$(OPENAI_API_KEY)``/``$(OPENAI_BASE_URL)``
   占位符替换为宿主环境变量 ``OPENAI_API_KEY``/``OPENAI_BASE_URL``（地址取不带
   ``/v1`` 的 Anthropic 根地址，见 :meth:`CloudAgentSandbox._normalize_base_url`）；
4. 若上一次后台启动的 code agent 进程仍在，先终结其整个进程树（释放 7777
   端口，避免新 agent 绑定冲突）；
5. 按 ``cli`` 后台启动对应的 agno AgentOS 入口，``RunCommandOpts(background=True)``
   让沙箱内命令立即返回。

步骤严格串行（依次），第 5 步为 fire-and-forget，不等待 agent 退出。
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from os import getenv
from typing import Any
from urllib.parse import urlparse

from opensandbox.models.execd import RunCommandOpts

from sandbox import get_sandbox_config
from sandbox._shutil import sh_quote
from sandbox.sandbox_client import SandboxClient
from sandbox.availability import (
    DEFAULT_SKILL_WORKER_IMAGE,
    SandboxAvailability,
    resolve_skill_worker_image,
)
from webapi import WebApiClient, get_webapi_client
from webapi.models import SkillsResponse

# 模块级 logger，与 sandbox_client 的日志风格对齐。
logger = logging.getLogger("cloud_agent_sandbox")
if not logger.handlers:
    _h = logging.StreamHandler()
    _h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s | %(message)s"))
    logger.addHandler(_h)
    logger.setLevel(logging.INFO)
    logger.propagate = False

# skill 名白名单字符集：仅字母数字、点、下划线、短横线。skill_name 会拼进沙箱内
# shell 路径，白名单校验可同时阻断引号/反引号/$(...) 命令逃逸与 ../ 目录穿越。
SKILL_NAME_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")


class CloudAgentSandbox:
    """云端数字员工沙箱预置门面。

    Args:
        profile: 沙箱配置 profile，默认 ``"self"``（自己的集群，运行沙箱型
            数字员工）。
        image: 新建沙箱时使用的容器镜像。默认读取集成配置，环境变量
            ``CLOUD_AGENT_SANDBOX_IMAGE``（配置键名沿用部署侧既有契约）优先覆盖
            YAML；缺省为空。
    """

    # 保留兼容常量；缺少实际镜像时按沙箱降级规则禁用。
    DEFAULT_IMAGE = DEFAULT_SKILL_WORKER_IMAGE
    PROFILE = "self"
    # 沙箱内 skills 落盘目录。claude code 从该目录加载 skill。
    SKILLS_TARGET_PATH = "/app/project/.claude/skills"
    # 沙箱内需注入模型网关凭据与地址的 claude code 配置文件：把其中的
    # ``$(OPENAI_API_KEY)``/``$(OPENAI_BASE_URL)`` 占位符替换为宿主环境变量
    # ``OPENAI_API_KEY``/``OPENAI_BASE_URL``，供沙箱内 claude code 请求模型网关时鉴权
    # 与寻址。
    # 占位符、环境变量名与下列配置文件路径都是镜像侧既有契约（镜像内配置
    # 与部署环境按这些名字对接），此处只引用不改名。文件缺失时静默跳过，不做错误
    # 处理。
    # 两组路径并存兼容新旧镜像：新镜像以 app 用户运行（配置在 /home/app 下，sed
    # 命令同样以 app 执行、属主可写，无 root 依赖）；旧镜像全 root（配置在 /root
    # 下）。sed 前先 ``[ -f ]`` 判断：app 执行时 /root 不可穿越自然跳过，root 执行
    # 时 /home/app 不存在自然跳过，互不报错，存量未换镜像的沙箱不受影响。
    API_KEY_PLACEHOLDER = "$(OPENAI_API_KEY)"
    BASE_URL_PLACEHOLDER = "$(OPENAI_BASE_URL)"
    # Anthropic SDK 自己拼 /v1/messages，需要不带 /v1 的根地址。
    CLAUDECODE_CONFIG_FILES = (
        "/home/app/.claude/settings.json",
        "/root/.claude/settings.json",
    )
    # 需替换占位符的全部配置文件。
    CLI_CONFIG_FILES = CLAUDECODE_CONFIG_FILES
    # 沙箱内后台启动 claude code agent 的命令。镜像把 agno-agent-main 复制到
    # /app/agno_agent_wrapper/，入口 claude_agent.py 监听 7777，暴露
    # /agents/{agent_id}，agent_id 由入口内 agent name 推导。
    CLAUDE_CODE_AGENT_CMD = "/app/.venv/bin/python /app/agno_agent_wrapper/claude_agent.py"
    # 支持的 code cli 取值；常量按镜像内 AgentOS 入口命名，取值字符串是调用方
    # 传入的既有 API 契约值，不可改。未知值回落默认 cli。
    CLI_CLAUDE_CODE = "claudecode"
    DEFAULT_CLI = CLI_CLAUDE_CODE
    # cli → 启动命令 与 cli → agent_url 路径段（对应入口 AgentOS agent 的 id）。
    AGENT_CMD_BY_CLI = {
        CLI_CLAUDE_CODE: CLAUDE_CODE_AGENT_CMD,
    }
    AGENT_URL_PATH_BY_CLI = {
        CLI_CLAUDE_CODE: "/agents/claude-code-agent",
    }
    # 轮询等待 agent 绑定 7777 端口的参数：后台启动的命令立即返回，agent 需数秒
    # 完成 Python 加载并 listen，端口未就绪时 get_endpoint 会抛异常，故循环重试。
    ENDPOINT_POLL_TIMEOUT_S = 30.0
    ENDPOINT_POLL_INTERVAL_S = 1.0

    def __init__(self, profile: str = PROFILE, image: str | None = None) -> None:
        """初始化预置门面：按 profile 取沙箱配置并构造 SandboxClient。"""
        self._profile = profile
        self._image = resolve_skill_worker_image(image)
        sandbox_cfg = get_sandbox_config(profile)
        self._client = SandboxClient(sandbox_cfg=sandbox_cfg)

    @property
    def availability(self) -> SandboxAvailability:
        """返回员工实际镜像及所属配置的能力，不检查用户沙箱。"""
        return self._client.get_availability(image=self._image)

    @classmethod
    def _resolve_agent_cmd(cls, cli: str) -> str:
        """按 code cli 解析沙箱内启动命令；未知 cli 回落 ``DEFAULT_CLI``。

        Args:
            cli: code cli 取值（仅支持 ``CLI_CLAUDE_CODE``）。

        Returns:
            对应 cli 的 agno AgentOS 入口启动命令。
        """
        if cli not in cls.AGENT_CMD_BY_CLI:
            logger.warning("未知 code cli=%r，回落默认 %s", cli, cls.DEFAULT_CLI)
            cli = cls.DEFAULT_CLI
        return cls.AGENT_CMD_BY_CLI[cli]

    @classmethod
    def _resolve_agent_url_path(cls, cli: str) -> str:
        """按 code cli 解析 agent_url 路径段；未知 cli 回落 ``DEFAULT_CLI``。

        agent_url = 沙箱 7777 endpoint + 该路径段。路径段对应入口内 AgentOS
        agent 的 id（由 agent name 推导，见 agno ``generate_id_from_name``）。

        Args:
            cli: code cli 取值（仅支持 ``CLI_CLAUDE_CODE``）。

        Returns:
            对应 cli 的 agent_url 路径段。
        """
        if cli not in cls.AGENT_URL_PATH_BY_CLI:
            logger.warning("未知 code cli=%r，回落默认 %s", cli, cls.DEFAULT_CLI)
            cli = cls.DEFAULT_CLI
        return cls.AGENT_URL_PATH_BY_CLI[cli]

    async def provision(self, digital_worker_id: str, skills: list[SkillsResponse | dict], cli: str = DEFAULT_CLI) -> dict[str, Any]:
        """依次执行预置流程：创建沙箱 → 覆盖下发 skills → 注入模型配置 → 终结旧 agent → 启动新 agent。

        预置流程是异步的（端点返回 202 后后台执行），因此无论成功失败，结束前都会
        回调 ``WebApiClient.workers.skill_digital_worker_create_callback`` 通知后端
        数字员工创建结果；成功后回调 ``agent_url``（沙箱 7777 端口 endpoint 拼按
        cli 解析的 agent 路径），失败时带 ``reason`` 与已创建的 ``sandbox_id``。

        Args:
            digital_worker_id: 数字员工 id，兼作沙箱 user_id（决定索引名与复用）。
            skills: skill 列表（``SkillsResponse`` 或其 dict 形式），url 为 zip 下载地址。
            cli: 数字员工使用的 claude code cli，决定后台启动哪个 agno agent
                wrapper 及 agent_url 路径段。

        Returns:
            预置结果 dict，含 ``sandbox_id`` / ``user_id`` / ``reused`` / ``pvc`` /
            ``skills``（已下载 skill 名列表）/ ``killed_previous_pids``（被终结的旧
            agent 进程 pid 列表，无则空）/ ``agent_execution_id``（后台命令 execution
            id，供查日志）/ ``agent_url``（数字员工 agent 对外地址）。

        Raises:
            任一步失败时原样向上抛出（路由后台任务会记录异常），但已先回调 failed。
        """
        web_client = get_webapi_client()
        sandbox_id = ""  # 兜底：失败发生在建沙箱之前时回调不带 sandbox_id
        try:
            self.availability.require_enabled()
            # 1. 在 self 配置上创建/复用挂存储的沙箱：PVC 挂载到 /workspace（S3
            #    持久化），数字员工工作数据跨沙箱重建保留。pvc 索引名由 user_id 推导。
            info = await self._client.create_or_connect(
                user_id=digital_worker_id,
                image=self._image,
                mount_storage=True,
            )
            sandbox_id = info["sandbox_id"]
            logger.info(
                "沙箱就绪 digital_worker=%s sandbox_id=%s reused=%s pvc=%s",
                digital_worker_id, sandbox_id, info.get("reused"), info.get("pvc"),
            )

            # 2. 在沙箱内覆盖式下载所有 skill 到 .claude/skills 目录（先落临时
            #    目录，成功后再原子替换旧目录，保证"覆盖已有 skill"；单个 skill 失败
            #    只记告警，不中断整条预置，避免一个坏 skill 拖垮整个数字员工）。
            sandbox = await self._client.get_sandbox(sandbox_id)
            if sandbox is None:
                raise RuntimeError(f"无法连接沙箱 {sandbox_id}，预置终止。")
            downloaded = await self._download_skills(sandbox, skills)

            # 3. 替换 claude code 配置文件里的 $(OPENAI_API_KEY)/$(OPENAI_BASE_URL)
            #    占位符（环境变量缺失时只告警跳过，不阻断预置）。
            await self._inject_model_config(sandbox)

            # 4. 若上一次运行的 agent 进程仍在，先终结其整个进程树，释放
            #    7777 端口，避免新 agent 绑定冲突。skill 下载完成后才重启：旧 agent
            #    在下载期间仍可服务，最小化数字员工不可用窗口。
            killed = await self._kill_previous_agent(sandbox)

            # 5. 按 cli 后台启动新的 code agent（background=True，命令立即返回，不等待退出）。
            agent_cmd = self._resolve_agent_cmd(cli)
            execution = await sandbox.commands.run(
                agent_cmd,
                opts=RunCommandOpts(background=True),
            )
            agent_execution_id = getattr(execution, "id", None)
            logger.info(
                "code agent 后台已启动 cli=%s sandbox=%s execution_id=%s killed_previous=%s",
                cli, sandbox_id, agent_execution_id, killed,
            )

            # 6. 轮询取沙箱 7777 端口 endpoint 拼数字员工 agent 地址，并回调创建
            #    成功。agent 是后台启动的，绑定 7777 需数秒，get_endpoint 在端口
            #    未就绪时会抛异常，故循环重试（上限 ENDPOINT_POLL_TIMEOUT_S）。
            #    获取方式与 tests/manual/test_create_sandbox_no_storage.py 一致
            #    （``sandbox.get_endpoint(7777).endpoint``）。
            endpoint = await self._wait_endpoint(sandbox, 7777)
            # 沙箱 get_endpoint 返回的 endpoint 可能不带 scheme（如 "sb-ep:7777"），
            # 缺 scheme 时补 https://（opensandbox 域名走 https 访问），已带 scheme
            # （http/https）的原样保留，避免二次拼前缀出错。
            endpoint_url = str(endpoint.endpoint)
            base_url = (
                endpoint_url
                if endpoint_url.startswith(("http://", "https://"))
                else f"https://{endpoint_url}"
            )
            agent_url = f"{base_url}{self._resolve_agent_url_path(cli)}"
            logger.info(
                "数字员工 agent 地址 digital_worker=%s agent_url=%s",
                digital_worker_id, agent_url,
            )

            result = {
                "sandbox_id": sandbox_id,
                "user_id": digital_worker_id,
                "reused": info.get("reused"),
                "pvc": info.get("pvc"),
                "skills": downloaded,
                "killed_previous_pids": killed,
                "agent_execution_id": agent_execution_id,
                "agent_url": agent_url,
            }
            await self._notify_create_result(
                web_client, digital_worker_id, "success", agent_url, sandbox_id,
            )
            return result
        except Exception as exc:  # noqa: BLE001 - 预置失败需先通知后端再上抛
            logger.warning(
                "数字员工预置失败，通知后端 digital_worker=%s sandbox_id=%s: %s",
                digital_worker_id, sandbox_id, exc,
            )
            await self._notify_create_result(
                web_client, digital_worker_id, "failed", "",
                sandbox_id, reason=str(exc) or exc.__class__.__name__,
            )
            raise

    async def ensure_available(
        self,
        *,
        sandbox_id: str,
        digital_worker_id: str,
        skills: list[SkillsResponse | dict],
        cli: str = DEFAULT_CLI,
    ) -> tuple[bool, str, str | None]:
        """确认云端数字员工沙箱可用；沙箱内进程死亡时预置恢复一次。

        执行前预检的分支判定（与需求对齐）：
        1. 沙箱不存在（``get_sandbox`` 返回 None，沿用 provision 同款连接约定）→
           数字员工不可用，**不**尝试重建沙箱，直接返回失败原因；
        2. 沙箱存在但 ``get_endpoint(7777)`` 失败（沙箱内 agent 进程死亡）→
           按 ``sandbox_id`` + ``skills`` 调用 ``provision`` 预置恢复一次（复用现有
           RUNNING 沙箱：覆盖下发 skills + 终结旧进程 + 后台重启 agent + 轮询 7777）；
           恢复前校验 skills 数据完整（每条须有下载 url），残缺条目（如后端拉取
           技能详情失败/无权限）会让重下载必然失败，直接报不可用而不进 provision。
        沙箱健康（分支 2 的 get_endpoint 成功）时**不**检查 skill 权限/完整性：
        已挂载 skill 可直接使用，残缺元数据只在需要重新下载（恢复）时才致命。

        ``provision`` 失败本身已回调后端 failed（``_notify_create_result``），与本方法
        返回不可用语义一致，调用方无需重复上报。

        Args:
            sandbox_id: 数字员工关联的沙箱 id。
            digital_worker_id: 数字员工 id，兼作沙箱 user_id（provision 按它反查复用沙箱）。
            skills: skill 列表（``SkillsResponse`` 或其 dict 形式），url 为 zip 下载地址。
            cli: 数字员工使用的 claude code cli，预置恢复时按它启动对应的 agent
                wrapper 并拼 agent_url 路径。

        Returns:
            ``(True, "", agent_url|None)``：沙箱健康可直接执行。agent_url 为 None 表示
            endpoint 本就可用；为 str 表示刚完成预置恢复后的新 agent_url（调用方据此
            更新本地 endpoint，应对罕见的沙箱重建场景）。
            ``(False, reason, None)``：数字员工不可用原因。
        """
        availability = self.availability
        if not availability.enabled:
            return False, availability.reason, None
        # 1. 沙箱必须存在：不存在表示数字员工不可用，不尝试重建（与需求一致）。
        sandbox = await self._client.get_sandbox(sandbox_id)
        if sandbox is None:
            return False, f"沙箱不存在 sandbox_id={sandbox_id}", None
        # 2. 7777 端口 endpoint 可用：进程存活，直接可用。get_endpoint 在端口未监听时
        #    抛异常（server 仅当端口在监听时才返回 200），单次调用即足够作为存活探针。
        try:
            await sandbox.get_endpoint(7777)
            return True, "", None
        except Exception:  # noqa: BLE001 - 端口未就绪即视为进程死亡，进入预置恢复
            pass
        # 3. 沙箱存在但进程死亡：根据 sandbox_id 与 skills、cli 预置恢复一次。恢复
        #    场景下 provision 的 create_or_connect 会按 pvc 索引复用同一 RUNNING
        #    沙箱，仅重下 skill + 重启 agent，不新建沙箱。
        logger.warning(
            "skill 数字员工进程未就绪，尝试预置恢复 digital_worker=%s sandbox_id=%s",
            digital_worker_id, sandbox_id,
        )
        # 3a. 恢复的前置条件是能把 skills 重新下载进沙箱；残缺条目（后端拉取技能
        #     详情失败，如请求人无该 skill 的权限 → 无下载 url）会让恢复必然失败，
        #     提前拦截并给出可读原因，而非进 provision 空耗建沙箱连接后在下载步
        #     静默跳过（skill 缺失数字员工带病上线）。沙箱健康分支（上方 2）不
        #     检查 skill 权限：已挂载的 skill 直接可用，无需重新下载。
        broken = self._describe_broken_skills(skills)
        if broken:
            return (
                False,
                f"沙箱内进程不可用且无法预置恢复：以下技能缺少下载地址"
                f"（可能是技能详情获取失败/无权限）：{broken}",
                None,
            )
        # 3b. 执行预置恢复。
        try:
            result = await self.provision(
                digital_worker_id=digital_worker_id,
                skills=skills,
                cli=cli,
            )
            return True, "", result.get("agent_url")
        except Exception as exc:  # noqa: BLE001 - 预置恢复失败按数字员工不可用处理
            return False, f"沙箱内进程不可用且预置恢复失败: {exc}", None

    @staticmethod
    def _describe_broken_skills(skills: list[SkillsResponse | dict]) -> str:
        """找出恢复预置必需但数据残缺的 skill 条目，返回可读描述（无则空串）。

        残缺判定：规范化为 ``SkillsResponse`` 后缺 ``skill_name`` 或缺 ``url``
        （后端技能详情拉取失败时下发仅含 error 的条目）。携带 error 的条目把
        error 文案一并输出，便于用户定位是无权限还是后端故障。

        Args:
            skills: skill 列表（``SkillsResponse`` 或其 dict 形式）。

        Returns:
            顿号分隔的残缺条目描述；全部完好时为空串。
        """
        broken: list[str] = []
        for skill in skills:
            if isinstance(skill, dict):
                try:
                    skill = SkillsResponse.model_validate(skill)
                except Exception:  # noqa: BLE001 - 连基础字段都无法解析，按残缺处理
                    broken.append(f"{skill!r}(数据非法)")
                    continue
            name = skill.skill_name or skill.skill_id or "unknown"
            if not skill.url:
                detail = f"（{skill.error}）" if skill.error else "（缺少下载地址）"
                broken.append(f"{name}{detail}")
        return "、".join(broken)

    async def _notify_create_result(
        self,
        web_client: WebApiClient,
        digital_worker_id: str,
        status: str,
        agent_url: str,
        sandbox_id: str,
        reason: str = "",
    ) -> None:
        """回调 MultiAgent 后端通知数字员工创建结果；回调本身失败只记告警，不影响主流程。

        成功/失败两个分支都会调用；回调抛错时不得吞掉预置主流程的异常（失败分支）
        或让预置整体失败（成功分支），故统一 try/except 并降级为告警日志。
        """
        try:
            await web_client.workers.skill_digital_worker_create_callback(
                digital_worker_id=digital_worker_id,
                status=status,
                agent_url=agent_url,
                sandbox_id=sandbox_id,
                reason=reason,
            )
        except Exception as exc:  # noqa: BLE001 - 回调失败不阻断预置
            logger.warning(
                "数字员工创建回调失败 digital_worker=%s status=%s: %s",
                digital_worker_id, status, exc,
            )

    async def _download_skills(
        self,
        sandbox,
        skills: list[SkillsResponse | dict],
    ) -> list[str]:
        """在沙箱内逐个下载并解压 skill，返回成功落盘的 skill 名列表。

        先清空 ``SKILLS_TARGET_PATH`` 再逐个下载：保证沙箱内 skill 精确等于本次
        请求的集合，不留被移除的旧 skill。清空失败只记告警并继续下载（同名 skill
        仍会被覆盖刷新，仅被移除的旧 skill 残留，下次预置再清）。

        Args:
            sandbox: opensandbox 异步 ``Sandbox`` 连接。
            skills: skill 列表（``SkillsResponse`` 或其 dict 形式）。

        Returns:
            成功下载的 skill 名列表。
        """
        # 先清空 skills 目录再下载：让沙箱内 skill 精确等于本次请求集合。
        try:
            wipe = await sandbox.commands.run(
                f'rm -rf "{self.SKILLS_TARGET_PATH}" && '
                f'mkdir -p "{self.SKILLS_TARGET_PATH}"'
            )
            if getattr(wipe, "error", None):
                logger.warning("清空 skills 目录命令执行异常: %s", wipe.error)
        except Exception as exc:  # noqa: BLE001 - 清空失败不阻断下载
            logger.warning("清空 skills 目录命令执行异常: %s", exc)

        downloaded: list[str] = []
        for skill in skills:
            if isinstance(skill, dict):
                try:
                    skill = SkillsResponse.model_validate(skill)
                except Exception:  # noqa: BLE001 - 单条脏数据跳过
                    logger.warning("跳过非法 skill 数据: %s", skill)
                    continue
            skill_name = skill.skill_name
            if not skill_name or not skill.url:
                logger.warning("跳过缺 skill_name/url 的 skill: %s", skill)
                continue
            # skill_name 经请求方 HTTP 传入并拼进沙箱 shell 命令：先做白名单
            # 字符集校验，非法名（含引号、$(...)、/ 等）直接跳过，不进入命令。
            if not SKILL_NAME_PATTERN.fullmatch(skill_name):
                logger.warning("跳过非法 skill_name（含不允许的字符）: %r", skill_name)
                continue
            # url 经 sh_quote 转义后再拼入命令，并限制 scheme 为 http/https，
            # 防止引号逃逸执行任意命令或指向 file:// 等本地资源。
            if urlparse(skill.url).scheme not in ("http", "https"):
                logger.warning("跳过 scheme 非 http/https 的 skill url: %s", skill.url)
                continue
            skill_dir = f"{self.SKILLS_TARGET_PATH}/{skill_name}"
            tmp_dir = f"{skill_dir}.tmp"
            quoted_url = sh_quote(skill.url)
            # 下载走"先落 .tmp、成功后再 mv 原子替换"：避免 curl/unzip 中断时残留
            # 半个 skill 目录。目录已在上方整体清空，本次失败只导致该 skill 缺失
            # （不留旧版本），由请求方重试补全；tmp 残留由下次预置开头的清空兜底。
            cmd = (
                f'rm -rf "{tmp_dir}" && '
                f'mkdir -p "{tmp_dir}" && '
                f'curl -sSL -o "{tmp_dir}/{skill_name}.zip" {quoted_url} && '
                f'unzip -oq "{tmp_dir}/{skill_name}.zip" -d "{tmp_dir}" && '
                f'rm "{tmp_dir}/{skill_name}.zip" && '
                f'rm -rf "{skill_dir}" && '
                f'mv "{tmp_dir}" "{skill_dir}" && '
                f'chmod -R 777 "{skill_dir}"'
            )
            try:
                execution = await sandbox.commands.run(cmd)
            except Exception as exc:  # noqa: BLE001
                logger.warning("下载 skill %s 失败: %s", skill_name, exc)
                continue
            if getattr(execution, "exit_code", 0) not in (0, None):
                logger.warning(
                    "下载 skill %s 失败 exit_code=%s",
                    skill_name, execution.exit_code,
                )
                continue
            downloaded.append(skill_name)
            logger.info("skill %s 已下载到 %s", skill_name, skill_dir)
        return downloaded

    @staticmethod
    def _normalize_base_url(base_url: str) -> str:
        """把宿主 ``OPENAI_BASE_URL`` 归一化为 Anthropic 根地址（不带 ``/v1``）。

        Anthropic SDK 在根地址后自己拼 ``/v1/messages``，而宿主
        ``OPENAI_BASE_URL`` 按 OpenAI 兼容约定通常带 ``/v1``（如
        ``https://gateway.example.com/v1``），这里去掉尾段得到根地址，因此宿主地址
        带不带 ``/v1`` 都能得到 Anthropic 需要的形态。

        Args:
            base_url: 宿主环境变量 ``OPENAI_BASE_URL`` 的原始值。

        Returns:
            不带 ``/v1`` 尾段的根地址；地址为空（或去掉尾段后为空）时返回空串。
        """
        root = base_url.strip().rstrip("/")
        if root.endswith("/v1"):
            root = root[: -len("/v1")]
        return root

    @staticmethod
    def _escape_sed_replacement(value: str) -> str:
        """转义 sed 替换串特殊字符（``\\``/``&``/``|``，``|`` 是本模块 sed 的分隔符）。

        先转义反斜杠再转义其余字符，避免二次转义错位。

        Args:
            value: 待写入配置文件的替换值。

        Returns:
            可安全放进 ``s|pattern|value|g`` 的替换串。
        """
        return value.replace("\\", "\\\\").replace("&", "\\&").replace("|", "\\|")

    @classmethod
    def _build_config_injection_script(
        cls,
        replacements_by_file: dict[str, list[tuple[str, str]]],
    ) -> str:
        """按配置文件生成 sed 占位符替换脚本，供沙箱一次性执行。

        每个文件先 ``[ -f ]`` 判断存在性再 sed：文件缺失静默跳过；任一文件替换失败
        只置退出码 1，由调用方决定是否告警（fail-open，不阻断预置）。同一文件的多个
        占位符合并成一次 ``sed -i``（多 ``-e`` 表达式），避免对同一配置重复写入。

        Args:
            replacements_by_file: 沙箱内配置文件路径 → [(占位符, 替换值)]。

        Returns:
            可直接交给沙箱执行的多行 shell 脚本（全部替换成功时退出码 0）。
        """
        lines = ["set +e", "_failed=0"]
        for path, replacements in replacements_by_file.items():
            # sed pattern 里的 $ 在 BRE 中需转义为字面量 $；( ) 本就是字面量，
            # 整体精确匹配 $(NAME) 占位符。sed 程序整体经 sh_quote 单引号包裹再入
            # 命令：单引号原样保留反斜杠，值里的单引号由 sh_quote 拆段处理，保证
            # sed 收到的替换值逐字节等于期望值，不因 shell 二次解义丢失转义。
            sed_args: list[str] = []
            for placeholder, value in replacements:
                pattern = placeholder.replace("$", "\\$")
                sed_program = f"s|{pattern}|{cls._escape_sed_replacement(value)}|g"
                sed_args.append(f"-e {sh_quote(sed_program)}")
            if not sed_args:
                continue
            joined_args = " ".join(sed_args)
            lines.append(f'if [ -f "{path}" ]; then')
            lines.append(f'  sed -i {joined_args} "{path}" || _failed=1')
            lines.append("fi")
        lines.append("exit $_failed")
        return "\n".join(lines)

    async def _inject_model_config(self, sandbox) -> None:
        """把沙箱内 claude code 配置里的模型网关占位符替换为宿主环境变量的真实值。

        替换两类占位符（见 :attr:`API_KEY_PLACEHOLDER` /
        :attr:`BASE_URL_PLACEHOLDER`）：

        - ``$(OPENAI_API_KEY)`` → 宿主 ``OPENAI_API_KEY``；
        - ``$(OPENAI_BASE_URL)`` → 宿主 ``OPENAI_BASE_URL`` 去掉 ``/v1`` 尾段后的
          Anthropic 根地址（见 :meth:`_normalize_base_url`）。

        由宿主进程环境变量读取后写入沙箱配置文件 ``CLI_CONFIG_FILES``，让沙箱内
        claude code 请求模型网关时无需再手工填 key/地址。占位符、环境变量名与
        配置文件路径都是镜像/部署侧既有契约，保持原样。设计要点：

        - 每个环境变量缺失时只跳过对应占位符（fail-open）：凭据/地址注入是可选项，
          缺失不应让整个预置失败拖垮数字员工；
        - 配置文件不存在时静默跳过（sed 前先 ``-f`` 判断），不做错误处理；
        - 两类占位符在同一脚本里一次 sed 完成（同一文件可能同时含两类占位符）。

        Args:
            sandbox: opensandbox 异步 ``Sandbox`` 连接。
        """
        openai_api_key = getenv("OPENAI_API_KEY", "").strip()
        if not openai_api_key:
            logger.warning("未设置 OPENAI_API_KEY 环境变量，跳过 api_key 注入")
        raw_base_url = getenv("OPENAI_BASE_URL", "").strip()
        if not raw_base_url:
            logger.warning("未设置 OPENAI_BASE_URL 环境变量，跳过 base_url 注入")
        if not openai_api_key and not raw_base_url:
            return
        anthropic_base_url = self._normalize_base_url(raw_base_url)
        replacements_by_file: dict[str, list[tuple[str, str]]] = {}
        for path in self.CLI_CONFIG_FILES:
            replacements: list[tuple[str, str]] = []
            if openai_api_key:
                replacements.append((self.API_KEY_PLACEHOLDER, openai_api_key))
            if anthropic_base_url:
                replacements.append((self.BASE_URL_PLACEHOLDER, anthropic_base_url))
            if replacements:
                replacements_by_file[path] = replacements
        execution = await sandbox.commands.run(
            self._build_config_injection_script(replacements_by_file)
        )
        if getattr(execution, "error", None):
            logger.warning(
                "模型配置注入命令执行异常 sandbox=%s error=%s",
                sandbox.id, execution.error,
            )
            return
        if getattr(execution, "exit_code", 0) not in (0, None):
            logger.warning(
                "模型配置注入失败 sandbox=%s exit_code=%s",
                sandbox.id, execution.exit_code,
            )
            return
        logger.info("模型配置已注入沙箱配置文件 sandbox=%s", sandbox.id)

    async def _kill_previous_agent(self, sandbox) -> list[str]:
        """在沙箱内终结上一次运行的 claude code agent 进程树，返回被终结的 pid 列表。

        agent 由 agno AgentOS 入口（``claude_agent.py``）后台启动，进程 cmdline 含
        入口文件名，用 ``pgrep -f`` 反查，终结旧进程释放 7777 端口。关键设计：

        - 模式字面量写成 ``claude_agen[t].py``：把待匹配的 ``t`` 写进字符类，使
          bash 包装进程自身命令行里的该字面量不会被正则命中（避免自匹配误杀）；
          并发执行的另一条 provision 脚本同样不会互相命中。
        - 收集到 root pid 后递归 ``pgrep -P`` 扩展全部子孙进程，构成完整进程树；
          先 TERM 给进程善后时间，再 KILL 兜底强杀，保证 7777 端口可被新 agent 复用。
        - pgrep 不可用（镜像缺 procps）时按"无旧进程"处理，fail-open 不阻塞预置。
        """
        script = r'''
set +e
_agent_pat='claude_agen[t].py'
# pgrep 不可用时静默按"无旧进程"处理，不阻塞预置
if ! command -v pgrep >/dev/null 2>&1; then
  echo "__NO_OLD_AGENT__"
  exit 0
fi
_pids="$(pgrep -f "$_agent_pat" 2>/dev/null || true)"
if [ -z "$_pids" ]; then
  echo "__NO_OLD_AGENT__"
  exit 0
fi
# 收集 root + 递归子孙，构成完整进程树（$_all 为空格分隔的 pid 集合）
_all=""
for _r in $_pids; do
  case " $_all " in *" $_r "*) ;; *) _all="$_all $_r";; esac
done
_changed=1
while [ "$_changed" -eq 1 ]; do
  _changed=0
  for _pp in $_all; do
    for _c in $(pgrep -P "$_pp" 2>/dev/null || true); do
      case " $_all " in *" $_c "*) ;; *) _all="$_all $_c"; _changed=1;; esac
    done
  done
done
# 自底向上终结：先 TERM 给善后时间，再 KILL 兜底强杀
for _p in $_all; do kill -TERM "$_p" 2>/dev/null || true; done
sleep 2
for _p in $_all; do kill -KILL "$_p" 2>/dev/null || true; done
echo "$_all"
'''
        execution = await sandbox.commands.run(script)
        if getattr(execution, "error", None):
            logger.warning("终结旧 agent 进程树命令执行异常: %s", execution.error)
        text = (getattr(execution, "text", None) or "").strip()
        if "__NO_OLD_AGENT__" in text:
            logger.info("无上一次运行的 claude code agent 进程，跳过终结")
            return []
        # 脚本 stdout 输出空格分隔的 pid 列表；过滤纯数字避免混入日志杂讯。
        pids = [p for p in text.replace(",", " ").split() if p.isdigit()]
        logger.info("已终结上一次 claude code agent 进程树: pids=%s", pids)
        return pids

    async def _wait_endpoint(self, sandbox, port: int = 7777):
        """轮询等待沙箱指定端口 endpoint 可用，超时抛异常。

        agent 由 claude code 的 AgentOS 入口后台启动（``background=True`` 命令立即
        返回），Python 解释器加载 + 绑定端口需数秒；期间 ``get_endpoint`` 会抛
        ``SandboxApiException``（server 仅当端口在监听时才返回 200）。这里循环
        重试，上限 ``ENDPOINT_POLL_TIMEOUT_S`` 秒，超时抛出带最后错误的
        ``TimeoutError``，由 provision 的 except 兜底通知后端 failed。

        Args:
            sandbox: opensandbox 异步 ``Sandbox`` 连接。
            port: 要等待的端口号。

        Returns:
            可用的 ``SandboxEndpoint``。

        Raises:
            TimeoutError: 在 ``ENDPOINT_POLL_TIMEOUT_S`` 秒内端口始终不可用。
        """
        started = time.monotonic()
        deadline = started + self.ENDPOINT_POLL_TIMEOUT_S
        last_exc: Exception | None = None
        while True:
            try:
                endpoint = await sandbox.get_endpoint(port)
                logger.info(
                    "沙箱端口 endpoint 已可用 sandbox=%s port=%s endpoint=%s 耗时%.1fs",
                    sandbox.id, port, endpoint.endpoint,
                    time.monotonic() - started,
                )
                return endpoint
            except Exception as exc:  # noqa: BLE001 - 端口未就绪时持续重试
                last_exc = exc
                if time.monotonic() >= deadline:
                    break
                logger.debug(
                    "端口 %s endpoint 暂不可用，%.0fs 后重试: %s",
                    port, self.ENDPOINT_POLL_INTERVAL_S, exc,
                )
                await asyncio.sleep(self.ENDPOINT_POLL_INTERVAL_S)
        raise TimeoutError(
            f"等待沙箱端口 {port} endpoint 可用超时（>{self.ENDPOINT_POLL_TIMEOUT_S:.0f}s），"
            f"最后错误: {last_exc}"
        ) from last_exc


__all__ = ["CloudAgentSandbox"]
