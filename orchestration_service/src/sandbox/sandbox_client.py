"""
OpenSandbox 集群外主机客户端（静态 PV 版）。

与 sandbox_client.py 的唯一差别：
- 走 csi-s3 静态 provisioning，PV 的 volumeHandle 写成 "artlib/<user_id>"
- 这样 S3 (artlib bucket) 上的目录就和 user_id 一一对应：
    artlib/alice/...
    artlib/bob/...
- 而不是 csi-s3 动态 provisioning 默认的 "pvc-<uuid>/" 这种随机前缀

为什么要这么干？
- yandex-cloud/k8s-csi-s3 v0.43.7 源码 controllerserver.go 的 CreateVolume
  把 prefix 强制写成 K8s external-provisioner 传入的 req.Name (pvc-<uuid>)，
  StorageClass 没有任何参数能覆盖这个行为，只能走静态 PV 用自定义 volumeHandle 绕过。
  upstream issue #128 跟踪这个特性，至今未合并。

部署:
    pip install opensandbox kubernetes
用法:
    from sandbox_client_static import SandboxClient
    sc = SandboxClient()              # prefix 默认 "user"
    # 自定义前缀：pvc=cm-alice-workspace-s3, pv=pv-cm-alice-s3（pv 名额外保留 'pv-' 前缀）
    # sc = SandboxClient(prefix="cm")
    # create_or_connect: 已有 RUNNING 沙箱就复用（reused=True），否则新建（reused=False）
    info = sc.create_or_connect("alice")
    # {"sandbox_id": "...", "user_id": "alice", "reused": False,
    #  "pvc": "user-alice-workspace-s3", "pv": "pv-user-alice-s3",
    #  "s3_prefix": "artlib/alice"}
    print(sc.list_sandboxes())
    sc.delete_sandbox("alice")    # PV/PVC/S3 prefix 全部保留

权限提醒:
    创建 PersistentVolume 是 cluster-scoped 操作，需要有 PV/PVC 权限。
"""
import asyncio
import hashlib
import io
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

try:
    from dotenv import load_dotenv as _load_dotenv

    _load_dotenv(os.path.join(os.path.dirname(os.path.dirname(Path(__file__).resolve())), ".env"))
except ImportError:
    pass

from kubernetes import client as k8s_client
from kubernetes.client import ApiClient, Configuration, CoreV1Api
from kubernetes.client.exceptions import ApiException
from minio import Minio
from opensandbox import Sandbox
from opensandbox.manager import SandboxManager
from opensandbox.models.execd import RunCommandOpts
from opensandbox.models.sandboxes import PVC, Volume, SandboxFilter

# 沙箱配置统一由 sandbox_config.SandboxConfig 提供：client 侧（namespace/image/
# csi_secret 等）与 session 侧（server/api_key）合一，_connection_config 直接从
# self._sandbox_cfg.to_connection_config() 导出，不再另读环境变量。
from sandbox.sandbox_config import get_sandbox_config
from sandbox.availability import (
    SandboxDisabledError,
    get_sandbox_availability,
)

# 模块级 logger。默认 INFO 级输出到 stderr，调用方可以自己 setLevel(logging.DEBUG)。
logger = logging.getLogger("sandbox_client_static")
if not logger.handlers:
    _h = logging.StreamHandler()
    _h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s | %(message)s"))
    logger.addHandler(_h)
    logger.setLevel(logging.INFO)
    logger.propagate = False


class _NoLimits(dict):
    """truthy-empty dict：骗过 SDK Sandbox.create() 里
    `resource = resource or {"cpu":"1","memory":"2Gi"}` 这行默认值注入。

    背景：opensandbox SDK (venv .../opensandbox/sandbox.py:517) 写死了
    `resource = resource or {"cpu":"1","memory":"2Gi"}`，传 {} 或 None
    都会被 or 替换成 1核/2Gi 的硬性 requests=limits，导致 K8s 节点很快撑满。

    本类把 __bool__ 强制成 True，让 `or` 表达式保留我们这个实例；
    但它本质仍是空 dict，序列化为 JSON 是 {}，server 收到空 resource_limits
    后不会给 Pod 设任何 requests/limits → Pod 跑成 K8s BestEffort QoS：
    不预留资源、也无上限，由节点按实际使用调度。

    代价：节点紧张时 BestEffort Pod 会被优先 evict。POC + 短时沙箱场景可接受。
    """

    def __bool__(self):
        return True


def _s3_join(*parts):
    """拼 S3 路径，跳过空 part，去掉多余的 '/'。"""
    return "/".join(p.strip("/") for p in parts if p)


_USER_ID_RE = re.compile(r"^[a-z0-9._-]+$")
_K8S_LABEL_VALUE_MAX_LENGTH = 63
# PV/PVC 名前缀：直接拼进 K8s 资源名（DNS-1123 规则），只允许小写字母/数字/'-'，首尾必须字母数字。
_PREFIX_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$")


def _validate_user_id(user_id):
    # 允许小写字母/数字/'.'/'_'/'-'，长度 1~50；首尾不限，前缀由 _names() 兜底。
    if not isinstance(user_id, str) or not _USER_ID_RE.match(user_id):
        raise ValueError("user_id 只允许小写字母/数字/'.'/'_'/'-': %r" % (user_id,))
    if len(user_id) > 50:
        raise ValueError("user_id 过长（>50）: %r" % (user_id,))


def _validate_prefix(prefix):
    """校验 PV/PVC 名前缀：只允许小写字母/数字/'-'，首尾必须字母数字，长度 1~40。"""
    if not isinstance(prefix, str) or not _PREFIX_RE.match(prefix) or len(prefix) > 40:
        raise ValueError(
            "prefix 必须以小写字母/数字开头和结尾，"
            "且只允许小写字母/数字/'-'，长度 1~40: %r" % (prefix,)
        )


class SandboxClient:
    """OpenSandbox 集群外主机客户端，固定 csi-s3 后端 + 静态 PV"""

    def __init__(self, cfg=None, sandbox_cfg=None, prefix="user", config_key=None):
        # prefix 决定 PV/PVC 名前缀（默认 "user"，保持线上既有命名不变）。挂存储与
        # 不挂存储两种模式的 pvc 名都从它推导，而创建/复用/删除必须用同一前缀才能
        # 反查到同一个沙箱，故固定在客户端实例上，而不是做成每次调用的参数。
        _validate_prefix(prefix)
        self._prefix = prefix
        if sandbox_cfg is None:
            # 通用调用保留 active 语义；用户与员工入口显式固定各自配置。
            sandbox_cfg = get_sandbox_config(config_key)
        self._sandbox_cfg = sandbox_cfg
        self._k8s = None
        self._lease = None
        availability = get_sandbox_availability(
            config=sandbox_cfg, require_image=False,
        )
        if not availability.enabled:
            return

        if not cfg:
            cfg = Configuration()
            cfg.host = sandbox_cfg.k8s_host
            cfg.api_key = {"BearerToken": "Bearer {}".format(sandbox_cfg.k8s_token)}
            cfg.verify_ssl = sandbox_cfg.k8s_verify_ssl

        if not cfg.verify_ssl:
            import urllib3

            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        self._k8s = CoreV1Api(ApiClient(configuration=cfg))
        self._lease = k8s_client.CoordinationV1Api(ApiClient(configuration=cfg))

    def get_availability(self, image=None):
        """返回本实例实际使用的配置能力，可指定本次创建镜像。"""
        return get_sandbox_availability(config=self._sandbox_cfg, image=image)

    async def create_or_connect(self, user_id=None, image=None, mount_storage=True,
                                command=None, command_timeout=None):
        """若已有 RUNNING 沙箱：直接复用（reused=True），不会重复创建。若没有：新建一个。

        - mount_storage=True（默认，线上既有行为）：新建并挂载该 user 的 PVC（reused=False）。
        - mount_storage=False：新建不挂载任何存储的沙箱。pvc 名同样由 user_id 推导
          （``{prefix}-{user_id}-workspace-s3``），只作索引名用，不创建任何 PV/PVC 资源。

        参数:
            user_id: 用户标识，挂存储与不挂存储两种模式均必填，决定 pvc 索引名
                     （挂存储时同时决定挂哪个 PVC = 哪个 S3 prefix）。
            image:   仅"新建"分支生效；复用时该参数被忽略。
            mount_storage: 是否挂载 PVC 存储。默认 True（保持线上既有行为不动）。
            command: 可选，创建/复用沙箱后通过 sandbox.commands.run 执行的 shell 命令字符串。
                     为 None（默认）时不执行任何命令，维持原行为。
                     注意：此参数走 commands.run，在已 Running 的沙箱里发一条命令执行，
                     不覆盖镜像 ENTRYPOINT/CMD（容器启动命令仍是 SDK 默认的
                     tail -f /dev/null 常驻空壳）。无论新建还是复用，只要传了就会执行一次。
            command_timeout: 命令执行超时；None 表示不设超时（server 端不限时）。
        返回:
            挂存储: {"sandbox_id", "user_id", "reused", "pvc", "pv", "s3_prefix", "command_result"?}
            不挂存储: {"sandbox_id", "user_id", "reused", "pvc"(索引名), "pv": None, "s3_prefix": None, "command_result"?}
            仅当传了 command 时，返回里多带 "command_result" 键，含 exit_code/text/error。
        """
        # opensandbox server 的 list 接口（它在沙箱多时是性能瓶颈）。
        # 之所以 K8s 这条路靠谱：我们建沙箱时传的 metadata（pvc/backend/...）
        # 会被 server 原样落成 Pod label，且 Pod 还自带 opensandbox.io/id=<sandbox_id>，
        # 所以一次 label_selector=pvc=<pvc> 的 list 就能 O(1) 反查到 sandbox_id。
        # backend 一并进 selector：挂/不挂存储两种模式的 pvc 名相同，必须靠
        # backend=s3|none 区分，避免复用到另一种模式的沙箱。
        availability = get_sandbox_availability(
            config=self._sandbox_cfg, image=image,
        )
        availability.require_enabled()
        storage_downgraded = mount_storage and not availability.persistent
        mount_storage = mount_storage and availability.persistent
        if availability.reason:
            logger.warning("%s", availability.reason)
        t0 = time.time()
        backend = "s3" if mount_storage else "none"
        names = self._names(user_id)
        pvc_name = names["pvc"]

        if storage_downgraded:
            async with await SandboxManager.create(
                connection_config=self._connection_config(),
            ) as manager:
                existing = await manager.list_sandbox_infos(SandboxFilter(
                    metadata={"pvc": pvc_name, "backend": "s3"}, states=None,
                ))
                if existing.sandbox_infos:
                    raise SandboxDisabledError(
                        "沙箱已禁用：已有持久化沙箱，但存储配置不可用；"
                        "为避免丢失原有工作区，不自动切换为临时沙箱。"
                    )

        found = await self._find_sandbox_pod_via_k8s(pvc_name, backend)
        if found is not None:
            sid, phase = found
            if phase == "Running":
                logger.info(
                    "K8s 快路径命中 Running，复用沙箱: id=%s user=%s 耗时 %.2fs",
                    sid, user_id, time.time() - t0,
                )
                result = self._reuse_result(user_id, names, sid, mount_storage=mount_storage)
                return await self._maybe_run_command(result, command, command_timeout)
            logger.info(
                "K8s 发现已建未 Running pod (phase=%s)，等待 Running 后复用: id=%s user=%s",
                phase, sid, user_id,
            )
            if await self._wait_pod_running(pvc_name, sid, backend):
                logger.info(
                    "等待后 pod Running，复用沙箱: id=%s user=%s 耗时 %.2fs",
                    sid, user_id, time.time() - t0,
                )
                result = self._reuse_result(user_id, names, sid, mount_storage=mount_storage)
                return await self._maybe_run_command(result, command, command_timeout)
            logger.warning("等待 pod %s Running 超时/失败，退回创建流程", sid)

        result = await self._create(user_id, image, mount_storage=mount_storage)
        return await self._maybe_run_command(result, command, command_timeout)

    async def get_sandbox(self, sandbox_id) -> Sandbox | None:
        config = self._connection_config()
        try:
            sandbox = await Sandbox.connect(sandbox_id=sandbox_id, connection_config=config)
            return sandbox
        except Exception:
            return None

    async def _maybe_run_command(self, result, command, command_timeout):
        """拿到沙箱结果后，若调用方传了 command，则连上沙箱跑一条 shell 命令并把结果合并进 result。

        - command 为 None：直接返回 result，维持原行为。
        - command 非空：用 Sandbox.connect 连上该沙箱，commands.run 执行；
          结果取 exit_code / text(stdout+stderr 合并) / error，写入 result["command_result"]。
          命令执行失败（抛异常）时不吞错，向上抛出，避免调用方误以为沙箱就绪即命令成功。
        """
        if not command:
            return result
        sandbox_id = result["sandbox_id"]
        config = self._connection_config()
        sandbox = await Sandbox.connect(sandbox_id=sandbox_id, connection_config=config)
        opts = RunCommandOpts(timeout=command_timeout) if command_timeout else RunCommandOpts()
        execution = await sandbox.commands.run(command, opts=opts)
        result["command_result"] = {
            "exit_code": execution.exit_code,
            "text": execution.text,
            "error": str(execution.error) if execution.error else None,
        }
        logger.info(
            "命令执行完成 sandbox=%s exit_code=%s",
            sandbox_id, execution.exit_code,
        )
        return result

    async def _find_sandbox_pod_via_k8s(self, pvc_name, backend):
        """用 K8s label selector 反查该 PVC 对应的沙箱 Pod，返回 (sandbox_id, phase) 元组；查不到返回 None。

        label 依据（线上实测，沙箱 Pod 自带）：
            opensandbox.io/id=<sandbox_id>   # SDK 注入，等于 Sandbox.id
            pvc=<pvc_name>                   # 我们建沙箱时传的 metadata，被 server 原样落成 label
            backend=s3|none                  # 同上；挂/不挂存储的 pvc 名相同，靠它区分两种模式

        Running 优先返回；没有 Running 时返回第一个非 Running Pod 的 (sid, phase)，
        让调用方决定是等它 Running 复用还是退回创建流程。

        失败（K8s 不可达 / 权限不足等）一律吞掉返回 None，让调用方退回正常创建流程，
        快路径只做"锦上添花"，绝不因为它挂掉而阻断创建。
        """
        try:
            res = await asyncio.to_thread(
                self._k8s.list_namespaced_pod,
                namespace=self._sandbox_cfg.namespace,
                label_selector="pvc={},backend={},opensandbox.io/id".format(pvc_name, backend),
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("K8s 快路径查询失败，退回正常创建流程: %s", e)
            return None

        first_non_running = None
        for pod in res.items or []:
            sid = (pod.metadata.labels or {}).get("opensandbox.io/id")
            if not sid:
                continue
            phase = getattr(pod.status, "phase", None)
            if phase == "Running":
                return sid, "Running"
            if first_non_running is None:
                first_non_running = (sid, phase)
        return first_non_running

    async def _wait_pod_running(self, pvc_name, sandbox_id, backend, timeout_s=300, poll_interval_s=2):
        """poll K8s 直到该 sandbox_id 的 pod 变 Running，或进入非 Running 终态/超时。
        返回 True 表示已 Running；False 表示超时或 pod Failed/Succeeded（交给调用方走 _create）。"""
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            try:
                res = await asyncio.to_thread(
                    self._k8s.list_namespaced_pod,
                    namespace=self._sandbox_cfg.namespace,
                    label_selector="pvc={},backend={},opensandbox.io/id".format(pvc_name, backend),
                )
            except Exception as e:  # noqa: BLE001
                logger.warning("等待 pod Running 查询失败，重试: %s", e)
                await asyncio.sleep(poll_interval_s)
                continue
            for pod in res.items or []:
                if (pod.metadata.labels or {}).get("opensandbox.io/id") != sandbox_id:
                    continue
                phase = getattr(pod.status, "phase", None)
                if phase == "Running":
                    return True
                if phase in ("Failed", "Succeeded"):
                    return False
            await asyncio.sleep(poll_interval_s)
        return False

    @staticmethod
    def _reuse_result(user_id, names, sandbox_id, reused=True, mount_storage=True):
        """构造返回 dict。mount_storage=False 时 pv/s3_prefix 返回 None，pvc 为索引名。"""
        return {
            "sandbox_id": sandbox_id,
            "user_id": user_id,
            "reused": reused,
            "pvc": names["pvc"],
            "pv": names["pv"] if mount_storage else None,
            "s3_prefix": names["s3_prefix"] if mount_storage else None,
        }

    def delete_sandbox(self, user_id=None, mount_storage=True):
        """删除指定沙箱，PV/PVC/S3 prefix 始终保留。

        参数:
            user_id: 用户标识，挂存储与不挂存储两种模式均必填，用于生成确定性索引。
            mount_storage: 是否删除挂载存储的沙箱，默认保持原有行为。
        返回:
            包含已删除沙箱列表及数量的字典。
        """
        # 在进入事件循环前校验参数，避免创建未等待的协程。
        self._names(user_id)
        return asyncio.run(
            self._delete(
                user_id,
                mount_storage=mount_storage,
            )
        )

    def list_sandboxes(self, user_id=None):
        if user_id is not None:
            _validate_user_id(user_id)
        return asyncio.run(self._list(user_id))

    def _names(self, user_id):
        """根据 user_id 推导各处需要的名字（挂存储与不挂存储两种模式通用）。

        pvc 名 = ``{prefix}-{user_id}-workspace-s3``，pv 名 = ``pv-{prefix}-{user_id}-s3``：
        prefix 是 __init__ 传入的 PV/PVC 名前缀（默认 "user"），pv 名额外保留 'pv-' 前缀。
        不挂存储模式不创建任何 PV/PVC，但 pvc 名同样由 user_id 推导，仅作 Pod label 索引。

        K8s DNS-1123 subdomain 规则：只允许 [a-z0-9-]，且首尾必须 [a-z0-9]。
        转换规则：
          1. '.' '_' → '-'
          2. 由于固定前缀 '{prefix}-...' / 'pv-{prefix}-...'，user_id 在 K8s 名里永远
             不会真的位于"首位"，所以转换后即使以 '-' 开头也合法（被前缀接管）
          3. 末尾如果是 '-'，则补一个 'x' 兜底（K8s 资源名末尾不能是 '-'）
          4. 测试服（s3_prefix 含 "test"）的 PV/PVC 名字加 '-dev' 后缀，
             避免和正式服同 user_id 撞名（PV 是 cluster-scoped，无 namespace 隔离）

        例（s3_prefix="qa-agent-test"，测试服，prefix="user"）：
          user_id=someone → pvc=user-someone-workspace-s3-dev  s3=qa-agent/qa-agent-test/someone
        例（s3_prefix="qa-agent-prod"，正式服，prefix="user"）：
          user_id=someone → pvc=user-someone-workspace-s3      s3=qa-agent/qa-agent-prod/someone
        """
        if not user_id:
            raise ValueError("必须传 user_id")
        _validate_user_id(user_id)
        k8s_safe = user_id.replace(".", "-").replace("_", "-")
        if k8s_safe.endswith("-"):
            k8s_safe = k8s_safe + "x"
        # 测试服加 -dev 后缀，区分同 user_id 在正式/测试服上的 PV/PVC
        env_suffix = "-dev" if "test" in self._sandbox_cfg.s3_prefix.lower() else ""
        full_prefix = _s3_join(self._sandbox_cfg.s3_bucket, self._sandbox_cfg.s3_prefix, user_id)
        pvc_name = "{}-{}-workspace-s3{}".format(self._prefix, k8s_safe, env_suffix)
        # pvc 名同时被落成 Pod label（pvc=<pvc_name>），受 label value 63 字符上限约束；
        # 超限的话 K8s 会在 Pod 创建期报错且难以定位，这里提前给出明确错误。
        if len(pvc_name) > _K8S_LABEL_VALUE_MAX_LENGTH:
            raise ValueError(
                "pvc 名过长（>%d），请缩短 user_id 或 prefix: %s"
                % (_K8S_LABEL_VALUE_MAX_LENGTH, pvc_name)
            )
        return {
            "pvc": pvc_name,
            "pv": "pv-{}-{}-s3{}".format(self._prefix, k8s_safe, env_suffix),
            "volume_handle": full_prefix,
            "s3_prefix": full_prefix,
        }

    def _seed_user_dir(self, user_id):
        """往 S3 写 <user_id>/.keep 占位对象。

        ---- 为什么用 minio-py 而不是 boto3 ----

        部分 S3 网关对 sigv4 的 body hash 校验有
        一个偏差：客户端在 x-amz-content-sha256 header 里送什么值，网关都会自己
        重新算一遍 body 的 SHA256 去比对。这个偏差在写 zero-byte 对象（put .keep
        占位、mkdir 隐式产生的 marker、CompleteMultipartUpload 的空 body）时
        100% 触发，报 XAmzContentSHA256Mismatch。

        minio-py 的实现路径不一样：它把所有 PUT 请求的 x-amz-content-sha256
        **直接写成字面量 'UNSIGNED-PAYLOAD'** 作为默认行为（minio 早期适配过各种
        S3 兼容服务端，知道 body hash 是兼容性最差的一环），同时签名计算时也按
        UNSIGNED-PAYLOAD 走，网关只校验签名本身，跳过 body hash 比对。
        """
        # S3 占位 key 跟 PV 的 volumeHandle 保持一致的层级，比如
        # s3_prefix="test" 时是 test/_demo/.keep；为空时是 _demo/.keep。
        if not (
            self._sandbox_cfg.s3_access_key.strip()
            and self._sandbox_cfg.s3_secret_key.strip()
        ):
            return
        key = _s3_join(self._sandbox_cfg.s3_prefix, user_id, ".keep")
        try:
            parsed = urlparse(self._sandbox_cfg.s3_endpoint)
            client = Minio(
                parsed.netloc,
                access_key=self._sandbox_cfg.s3_access_key,
                secret_key=self._sandbox_cfg.s3_secret_key,
                region=self._sandbox_cfg.s3_region,
                secure=(parsed.scheme == "https"),
            )

            client.put_object(
                bucket_name=self._sandbox_cfg.s3_bucket,
                object_name=key,
                data=io.BytesIO(b""),
                length=0,
            )
            logger.info("S3 占位 ok: s3://%s/%s", self._sandbox_cfg.s3_bucket, key)
        except Exception as e:
            logger.warning("S3 占位失败 s3://%s/%s: %s", self._sandbox_cfg.s3_bucket, key, e)

    async def _ensure_pv(self, user_id):
        names = self._names(user_id)
        pv_name = names["pv"]
        try:
            # kubernetes 客户端是同步阻塞 HTTPS，放到线程池中执行，避免阻塞事件循环
            await asyncio.to_thread(self._k8s.read_persistent_volume, name=pv_name)
            logger.info("PV 已存在，复用: %s (volumeHandle=%s)", pv_name, names["volume_handle"])
            return pv_name
        except ApiException as e:
            if e.status != 404:
                raise

        logger.info(
            "PV 不存在，新建: %s (volumeHandle=%s, size=%s)",
            pv_name,
            names["volume_handle"],
            self._sandbox_cfg.pvc_size,
        )
        secret_ref = k8s_client.V1SecretReference(
            name=self._sandbox_cfg.csi_secret,
            namespace="kube-system",
        )
        body = k8s_client.V1PersistentVolume(
            metadata=k8s_client.V1ObjectMeta(
                name=pv_name,
                labels={
                    "app": "opensandbox",
                    "backend": "s3",
                    "provisioning": "static",
                },
                # K8s label value 禁 '.'，原 user_id 放 annotation 留档可审计
                annotations={"opensandbox.io/raw-user-id": user_id},
            ),
            spec=k8s_client.V1PersistentVolumeSpec(
                capacity={"storage": self._sandbox_cfg.pvc_size},
                access_modes=["ReadWriteMany"],
                # 不写 storageClassName，避免被 default StorageClass 干扰；
                # 同时和 PVC 的 storageClassName="" 对齐
                storage_class_name="",
                persistent_volume_reclaim_policy="Retain",
                claim_ref=k8s_client.V1ObjectReference(
                    namespace=self._sandbox_cfg.namespace,
                    name=names["pvc"],
                ),
                csi=k8s_client.V1CSIPersistentVolumeSource(
                    driver="ru.yandex.s3.csi",
                    volume_handle=names["volume_handle"],
                    # volume_attributes 必须带 bucket，且与 11105 动态 PV 实测一致：
                    # 缺 bucket 时 geesefs 无目标 bucket 可挂 → MountDevice timeout
                    volume_attributes={
                        "bucket": self._sandbox_cfg.s3_bucket,
                        "capacity": self._sandbox_cfg.pvc_size,
                        "mounter": "geesefs",
                        "options": "--memory-limit 1000 --dir-mode 0777 --file-mode 0666",
                    },
                    controller_publish_secret_ref=secret_ref,
                    node_publish_secret_ref=secret_ref,
                    node_stage_secret_ref=secret_ref,
                ),
            ),
        )
        try:
            await asyncio.to_thread(self._k8s.create_persistent_volume, body=body)
            logger.info("PV 创建成功: %s", pv_name)
        except ApiException as e:
            if e.status != 409:
                raise
            logger.info("PV %s 已被并发进程建好（409），复用", pv_name)
        # PV 落地的同时，往 S3 写一个占位对象，让 bucket 列表立刻能看到 user 文件夹。
        await asyncio.to_thread(self._seed_user_dir, user_id)
        return pv_name

    async def _ensure_pvc(self, user_id):
        """先建 PV（带 claimRef），再建 PVC（storageClassName=""）。返回 (pvc_name, pv_name, s3_prefix)"""
        names = self._names(user_id)
        await self._ensure_pv(user_id)

        try:
            cur = await asyncio.to_thread(
                self._k8s.read_namespaced_persistent_volume_claim,
                name=names["pvc"],
                namespace=self._sandbox_cfg.namespace,
            )
            logger.info(
                "PVC 已存在，复用: %s/%s (phase=%s)",
                self._sandbox_cfg.namespace,
                names["pvc"],
                cur.status.phase,
            )
            # 已存在则直接等 Bound
            return await self._wait_bound(names, existing=cur)
        except ApiException as e:
            if e.status != 404:
                raise

        logger.info(
            "PVC 不存在，新建: %s/%s -> 绑 PV %s",
            self._sandbox_cfg.namespace,
            names["pvc"],
            names["pv"],
        )
        body = k8s_client.V1PersistentVolumeClaim(
            metadata=k8s_client.V1ObjectMeta(
                name=names["pvc"],
                labels={
                    "app": "opensandbox",
                    "backend": "s3",
                },
                annotations={"opensandbox.io/raw-user-id": user_id},
            ),
            spec=k8s_client.V1PersistentVolumeClaimSpec(
                access_modes=["ReadWriteMany"],
                storage_class_name="",  # 关键：关闭动态 provisioning，绑前面那个静态 PV
                volume_name=names["pv"],
                resources=k8s_client.V1ResourceRequirements(
                    requests={"storage": self._sandbox_cfg.pvc_size},
                ),
            ),
        )
        try:
            await asyncio.to_thread(
                self._k8s.create_namespaced_persistent_volume_claim,
                namespace=self._sandbox_cfg.namespace,
                body=body,
            )
            logger.info("PVC 创建成功: %s/%s", self._sandbox_cfg.namespace, names["pvc"])
        except ApiException as e:
            if e.status != 409:
                raise
            logger.info("PVC %s/%s 已被并发进程建好（409），复用", self._sandbox_cfg.namespace, names["pvc"])
        return await self._wait_bound(names)

    async def _wait_bound(self, names, existing=None):
        timeout_s = self._sandbox_cfg.pvc_bind_timeout_s
        for i in range(timeout_s):
            cur = existing or await asyncio.to_thread(
                self._k8s.read_namespaced_persistent_volume_claim,
                name=names["pvc"],
                namespace=self._sandbox_cfg.namespace,
            )
            existing = None  # 第二次起重新查
            if cur.status.phase == "Bound":
                logger.info(
                    "PVC Bound: %s/%s -> %s (耗时 %ds)",
                    self._sandbox_cfg.namespace,
                    names["pvc"],
                    names["pv"],
                    i,
                )
                return names["pvc"], names["pv"], names["s3_prefix"]
            logger.info(
                "PVC %s 当前 phase=%s, 等待中... (%d/%d)",
                names["pvc"],
                cur.status.phase,
                i + 1,
                timeout_s,
            )
            await asyncio.sleep(1)
        raise RuntimeError(
            "PVC %s not Bound within %ds (PV=%s, S3=%s)"
            % (names["pvc"], timeout_s, names["pv"], names["s3_prefix"])
        )

    def _connection_config(self):
        # 从当前 SandboxConfig 导出 ConnectionConfig，与 client 用同一套配置（同源）。
        get_sandbox_availability(
            config=self._sandbox_cfg, require_image=False,
        ).require_enabled()
        return self._sandbox_cfg.to_connection_config()

    async def _acquire_create_lease(self, pvc_name, timeout_s=300, ttl_s=360):
        """抢 per-user K8s Lease 锁，阻塞直到拿到或超时。ttl_s 需 > Sandbox.create 的 ready_timeout(300s)，避免 create 期间 lease 过期导致锁失效。持有者 crash 后 ttl_s 过期可被别人抢。"""
        name = self._lease_name(pvc_name)
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            try:
                await asyncio.to_thread(
                    self._lease.create_namespaced_lease,
                    self._sandbox_cfg.namespace,
                    k8s_client.V1Lease(
                        metadata=k8s_client.V1ObjectMeta(name=name),
                        spec=k8s_client.V1LeaseSpec(
                            acquire_time=datetime.now(timezone.utc),
                            lease_duration_seconds=ttl_s,
                        ),
                    ),
                )
                return name
            except ApiException as e:
                if e.status != 409:
                    raise
            try:
                cur = await asyncio.to_thread(self._lease.read_namespaced_lease, name, self._sandbox_cfg.namespace)
            except ApiException as e:
                if e.status == 404:
                    continue
                raise
            if self._lease_expired(cur, ttl_s):
                try:
                    await asyncio.to_thread(self._lease.delete_namespaced_lease, name, self._sandbox_cfg.namespace)
                except ApiException as e:
                    if e.status != 404:
                        raise
                continue
            await asyncio.sleep(1)
        raise RuntimeError("acquire lease %s timeout after %ds" % (name, timeout_s))

    async def _release_create_lease(self, name):
        try:
            await asyncio.to_thread(self._lease.delete_namespaced_lease, name, self._sandbox_cfg.namespace)
        except ApiException as e:
            if e.status != 404:
                raise

    @staticmethod
    def _lease_name(pvc_name):
        return "sandbox-create-" + hashlib.sha1(pvc_name.encode()).hexdigest()[:16]

    @staticmethod
    def _lease_expired(lease, ttl_s):
        acquire = lease.spec.acquire_time if lease.spec else None
        if acquire is None:
            return False
        if acquire.tzinfo is None:
            acquire = acquire.replace(tzinfo=timezone.utc)
        return datetime.now(timezone.utc) - acquire > timedelta(seconds=ttl_s)

    async def _create(self, user_id, image, mount_storage=True):
        t0 = time.time()
        default_image = self._sandbox_cfg.image
        logger.info(
            "==== create_or_connect 开始 user=%s image=%s mount_storage=%s ====",
            user_id,
            image or default_image,
            mount_storage,
        )
        backend = "s3" if mount_storage else "none"
        names = self._names(user_id)
        if mount_storage:
            # 挂存储：建 PV/PVC 并等 Bound，pvc_name 为真实 PVC 名
            pvc_name, _, s3_prefix = await self._ensure_pvc(user_id)
        else:
            # 不挂存储：不建任何 PVC/PV，pvc_name 仅作 label 索引用
            pvc_name = names["pvc"]
            s3_prefix = None
        config = self._connection_config()
        # K8s Lease 按复用索引串行化 Sandbox.create：同一 user 并发创建时，
        # 只有一个请求负责新建，其余请求拿锁后通过 list 命中复用。
        lock = await self._acquire_create_lease(pvc_name)
        try:
            async with await SandboxManager.create(connection_config=config) as mgr:
                # backend 一并进过滤条件：挂/不挂存储两种模式的 pvc 名相同，
                # 必须按 backend=s3|none 区分，避免复用到另一种模式的沙箱。
                page = await mgr.list_sandbox_infos(
                    SandboxFilter(
                        metadata={"pvc": pvc_name, "backend": backend},
                        states=["RUNNING"],
                    )
                )
                if page.sandbox_infos:
                    sandbox_id = page.sandbox_infos[0].id
                    logger.info(
                        "沙箱已建，复用: id=%s user=%s 总耗时 %.2fs",
                        sandbox_id,
                        user_id,
                        time.time() - t0,
                    )
                    return self._reuse_result(user_id, names, sandbox_id, True, mount_storage=mount_storage)
                if mount_storage:
                    logger.info(
                        "无沙箱，新建: user=%s image=%s mount=%s -> /workspace",
                        user_id,
                        image or default_image,
                        pvc_name,
                    )
                else:
                    logger.info(
                        "无沙箱，新建(无存储): user=%s image=%s index=%s",
                        user_id,
                        image or default_image,
                        pvc_name,
                    )
                # backend 标记存储模式：s3=挂了 PVC，none=纯容器本地层。
                # pvc 字段仍是主索引（两种模式同构），复用、删除均按它 + backend 反查。
                metadata = {
                    "pvc": pvc_name,  # 主索引：按 user 反查
                    "backend": backend,
                    "source": "external-host",
                }
                if mount_storage:
                    metadata["s3_bucket"] = self._sandbox_cfg.s3_bucket
                sandbox = await Sandbox.create(
                    image=image or default_image,
                    connection_config=config,
                    # timeout=None 表示永不超时（SDK 内部叫 "manual-cleanup" 模式），
                    # 只能靠显式调 delete_sandbox 才会 kill。
                    ready_timeout=timedelta(seconds=300),
                    resource=_NoLimits(),
                    timeout=None,
                    metadata=metadata,
                    # 挂存储：挂 PVC 到 /workspace；不挂存储：传 None，Pod 不挂任何卷
                    # （server 对 volumes=None 不生成卷挂载，Pod 用容器本地可写层）。
                    volumes=[
                        Volume(
                            name="workspace",
                            pvc=PVC(claimName=pvc_name),
                            mountPath="/workspace",
                        )
                    ] if mount_storage else None,
                )
                logger.info(
                    "沙箱创建成功: id=%s user=%s s3_prefix=%s 总耗时 %.2fs",
                    sandbox.id,
                    user_id,
                    s3_prefix,
                    time.time() - t0,
                )
                return self._reuse_result(user_id, names, sandbox.id, False, mount_storage=mount_storage)
        finally:
            await self._release_create_lease(lock)

    async def _delete(self, user_id, mount_storage=True):
        mount_storage = (
            mount_storage
            and get_sandbox_availability(config=self._sandbox_cfg).persistent
        )
        config = self._connection_config()
        killed = []
        # 创建和删除共用同一套确定性索引；backend 与创建一致，避免误删另一种模式的沙箱。
        backend = "s3" if mount_storage else "none"
        pvc_name = self._names(user_id)["pvc"]
        async with await SandboxManager.create(connection_config=config) as mgr:
            page = await mgr.list_sandbox_infos(
                SandboxFilter(
                    metadata={"pvc": pvc_name, "backend": backend},
                    states=["RUNNING"],
                )
            )
            for info in page.sandbox_infos or []:
                sandbox = await Sandbox.connect(sandbox_id=info.id, connection_config=config)
                await sandbox.kill()
                killed.append({"sandbox_id": info.id, "user_id": user_id})
            return {"killed": killed, "total": len(killed)}

    async def _list(self, user_id):
        config = self._connection_config()
        async with await SandboxManager.create(connection_config=config) as mgr:
            # 传 user_id 时按 pvc 反查；不传时列所有 RUNNING
            metadata = {"pvc": self._names(user_id)["pvc"]} if user_id else {}
            page = await mgr.list_sandbox_infos(
                SandboxFilter(metadata=metadata, states=["RUNNING"])
            )
            return [
                {
                    "sandbox_id": i.id,
                    # 沙箱 metadata 里没存 user_id，这里返回调用方传入的 user_id 即可；
                    # 不传 user_id（列所有）时，从 metadata.pvc 反推显示用。
                    "user_id": user_id or self._user_from_pvc(
                        (i.metadata or {}).get("pvc", ""), self._prefix
                    ),
                    "metadata": dict(i.metadata or {}),
                    "created_at": i.created_at.isoformat() if i.created_at else None,
                    "last_active_at": getattr(i, "last_active_at", None).isoformat()
                    if getattr(i, "last_active_at", None)
                    else None,
                }
                for i in page.sandbox_infos or []
            ]

    @staticmethod
    def _user_from_pvc(pvc_name, prefix="user"):
        """从 pvc_name 反推 K8s-safe 的用户名（仅展示用，不还原 '.'）。
        例（prefix="user"）：user-someone-workspace-s3      -> someone
                            user-someone-workspace-s3-dev  -> someone  (测试服)
        """
        # 先去掉测试服 -dev 后缀
        if pvc_name.endswith("-dev"):
            pvc_name = pvc_name[: -len("-dev")]
        head = prefix + "-"
        if pvc_name.startswith(head) and pvc_name.endswith("-workspace-s3"):
            return pvc_name[len(head) : -len("-workspace-s3")]
        return pvc_name


if __name__ == "__main__":
    TEST_USER = "top"

    sc = SandboxClient()

    # 创建/复用沙箱（幂等）
    info = sc.create_or_connect(TEST_USER)
    logger.info("create_or_connect 返回: %s", info)

    # 查看当前用户的沙箱
    logger.info("RUNNING 沙箱列表: %s", sc.list_sandboxes(TEST_USER))

    # # 删除当前用户的沙箱
    # logger.info("删除沙箱: %s", sc.delete_sandbox(TEST_USER))
