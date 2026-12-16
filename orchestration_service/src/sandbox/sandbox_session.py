"""SandboxSession - 沙箱连接的薄包装。

一个 SandboxSession 持有一个 sandbox_id 的延迟连接，并封装了 sandbox
工具集会用到的小操作 (stat / ensure_dir / has_rg / ...)。

典型用法 1: 已知 sandbox_id 直接连
    with SandboxSession(sandbox_id="sandboxx-xxx") as s:
        s.commands.run("ls /workspace")

典型用法 2: 在 agno 工具方法里，从 RunContext 拿
    def my_tool(self, ..., run_context: RunContext = None):
        with SandboxSession.for_run_context(run_context) as s:
            s.commands.run(...)

文件结构:
- _Cache 类:    进程级缓存（lookup TTL + 连接 LRU + has_rg 复用 + atexit）
- SandboxSession: 同步业务门面，所有缓存交互通过 _cache 这一个对象
- AsyncSandboxSession: 异步业务门面，使用 opensandbox 原生异步 SDK，不阻塞事件循环
"""

from __future__ import annotations

import atexit
import threading
import time
from collections import OrderedDict
from datetime import timedelta
from typing import TYPE_CHECKING, Callable, Dict, Optional, Tuple

from opensandbox.config import ConnectionConfig
from opensandbox.config.connection_sync import ConnectionConfigSync
from opensandbox.sandbox import Sandbox as SandboxAsync
from opensandbox.sync.sandbox import SandboxSync

from sandbox.sandbox_config import get_sandbox_config
from sandbox.availability import USER_SANDBOX_PROFILE, get_run_sandbox_availability

if TYPE_CHECKING:
    from agno.run import RunContext


# --------------------------------------------------------------------------
# 默认连接配置
# --------------------------------------------------------------------------
def _default_connection_config() -> ConnectionConfig:
    """惰性获取用户沙箱连接配置，不随其他用途的 active profile 切换。"""
    get_run_sandbox_availability().require_enabled()
    return get_sandbox_config(USER_SANDBOX_PROFILE).to_connection_config()


def _to_sync_config(cfg) -> ConnectionConfigSync:
    """把异步 ConnectionConfig 转成同步 ConnectionConfigSync。"""
    if isinstance(cfg, ConnectionConfigSync):
        return cfg
    if isinstance(cfg, ConnectionConfig):
        data = cfg.model_dump()
        # 异步 transport 不能给同步用
        data.pop("transport", None)
        return ConnectionConfigSync(**data)
    raise TypeError(
        f"connection_config must be ConnectionConfig or ConnectionConfigSync, "
        f"got {type(cfg).__name__}"
    )


# --------------------------------------------------------------------------
# 进程级缓存
# --------------------------------------------------------------------------
# 命中下面任一关键字的异常视为"连接级故障"，触发一次 drop + reconnect。
# 仅匹配明确的连接 / 协议层错误；业务异常不会误命中。
_DEAD_CONN_HINTS = (
    "ConnectError",
    "ConnectTimeout",
    "ReadTimeout",
    "RemoteProtocolError",
    "ClosedResourceError",
    "BrokenPipeError",
    "ConnectionReset",
    "ConnectionRefused",
)


def _looks_like_dead_conn(exc: BaseException) -> bool:
    text = type(exc).__name__ + " " + str(exc)
    return any(h in text for h in _DEAD_CONN_HINTS)


def _silent_close(sandbox: SandboxSync) -> None:
    try:
        sandbox.close()
    except Exception:
        pass


class _Cache:
    """进程级缓存：lookup (TTL) + 连接 (LRU) + has_rg (随连接淘汰)。

    所有方法线程安全。`SandboxSync.connect()` 与 `close()` 都在锁外调用，
    避免 RTT 阻塞其他用户。
    """

    def __init__(self, *, lookup_ttl: float = 60.0, conn_max: int = 256) -> None:
        self.lookup_ttl = lookup_ttl
        self.conn_max = conn_max
        self._lock = threading.Lock()
        self._conns: "OrderedDict[str, SandboxSync]" = OrderedDict()  # sid -> SandboxSync (LRU)
        self._rg: Dict[str, bool] = {}  # sid -> has_rg

    # ---------------------- 连接 (LRU) ----------------------
    def get_conn(
        self,
        sandbox_id: str,
        connection_config: ConnectionConfigSync,
        connect_timeout: timedelta,
    ) -> SandboxSync:
        """命中则 LRU touch；否则建连接，超容时淘汰最旧并 close。"""
        with self._lock:
            sandbox = self._conns.get(sandbox_id)
            if sandbox is not None:
                self._conns.move_to_end(sandbox_id)
                return sandbox

        # connect 在锁外做，避免长 RTT 阻塞其他 user
        sandbox = SandboxSync.connect(
            sandbox_id=sandbox_id,
            connection_config=connection_config,
            connect_timeout=connect_timeout,
        )

        evicted: Optional[SandboxSync] = None
        with self._lock:
            # double-check：并发下别人可能已经建好了
            existed = self._conns.get(sandbox_id)
            if existed is not None:
                self._conns.move_to_end(sandbox_id)
                _silent_close(sandbox)
                return existed
            self._conns[sandbox_id] = sandbox
            if len(self._conns) > self.conn_max:
                old_sid, evicted = self._conns.popitem(last=False)
                self._rg.pop(old_sid, None)

        if evicted is not None:
            _silent_close(evicted)
        return sandbox

    # ---------------------- has_rg ----------------------
    def has_rg(self, sandbox_id: str, probe: Callable[[], bool]) -> bool:
        """按 sandbox_id 缓存 has_rg；miss 时调 `probe()` 探测一次。"""
        with self._lock:
            cached = self._rg.get(sandbox_id)
        if cached is not None:
            return cached
        try:
            result = bool(probe())
        except Exception:
            result = False
        with self._lock:
            self._rg[sandbox_id] = result
        return result

    # ---------------------- 失效 ----------------------
    def drop(self, sandbox_id: str) -> None:
        """踢掉某个 sandbox 的连接 + has_rg + 所有指向它的 user 反向条目。"""
        if not sandbox_id:
            return
        with self._lock:
            sandbox = self._conns.pop(sandbox_id, None)
            self._rg.pop(sandbox_id, None)
        if sandbox is not None:
            _silent_close(sandbox)

    def clear(self) -> None:
        """清空全部缓存并 close 所有连接。"""
        with self._lock:
            conns = list(self._conns.values())
            self._conns.clear()
            self._rg.clear()
        for sandbox in conns:
            _silent_close(sandbox)


_cache = _Cache()
atexit.register(_cache.clear)


def reset_caches() -> None:
    """清空全部缓存（测试 / 调试 / 出问题兜底用）。"""
    _cache.clear()


# --------------------------------------------------------------------------
# SandboxSession
# --------------------------------------------------------------------------
class SandboxSession:
    """一个 sandbox 的轻量门面：方法都委托给进程级 _cache 里的 SandboxSync。

    `with` 块退出 = no-op：连接归 _cache 托管，进程退出时由 atexit 关闭。
    """

    def __init__(
        self,
        sandbox_id: str,
        default_workdir: str = "/workspace",
        connect_timeout: timedelta = timedelta(seconds=30),
        connection_config: Optional[ConnectionConfigSync] = None,
    ):
        if not sandbox_id:
            raise ValueError("sandbox_id is required")
        self.sandbox_id = sandbox_id
        self.connection_config = _to_sync_config(
            connection_config if connection_config is not None else _default_connection_config()
        )
        self.default_workdir = default_workdir
        self.connect_timeout = connect_timeout

    # ---------------------- 工厂 ----------------------
    @classmethod
    def for_run_context(
        cls,
        run_context: Optional["RunContext"],
        config_key: Optional[str] = None,
    ) -> "SandboxSession":
        """从 agno RunContext 解析 user_id -> sandbox_id 并建立 session。

        首次拿连接如果命中"看起来是死连接"的异常（缓存里那条 SandboxSync
        因 idle / 服务端重启等原因已失效），自动 drop 缓存重连一次。

        config_key: 指定用哪套沙箱配置（对应 sandbox_config registry 里的 key）。
            None 时固定走用户沙箱 default，其他用途须显式指定。
        """
        get_run_sandbox_availability(
            run_context, profile=config_key or USER_SANDBOX_PROFILE,
        ).require_enabled()
        if run_context is None or not run_context.session_state:
            raise RuntimeError(
                "SandboxSession.for_run_context: run_context is None; "
                "agno did not inject it (check param name == 'run_context')"
            )
        if not run_context.session_state.get("_session_extra_data"):
            raise RuntimeError(
                "SandboxSession.for_run_context: run_context.session_state['_session_extra_data'] is empty"
            )
        sandbox_id = run_context.session_state["_session_extra_data"].get("sandbox_id")
        if not sandbox_id:
            raise RuntimeError(
                "SandboxSession.for_run_context: run_context.session_state['_session_extra_data'].get('sandbox_id') is empty; "
            )

        connection_config = (
            get_sandbox_config(config_key).to_connection_config() if config_key else None
        )
        for attempt in range(2):
            session = cls(sandbox_id=sandbox_id, connection_config=connection_config)
            try:
                _ = session.sandbox  # 提前触发 connect，让坏连接在这里就暴露
                return session
            except Exception as e:
                if attempt == 0 and _looks_like_dead_conn(e):
                    _cache.drop(sandbox_id)
                    continue
                raise
        raise RuntimeError("for_run_context: unreachable")

    # ---------------------- 连接 ----------------------
    @property
    def sandbox(self) -> SandboxSync:
        """从缓存里拿 SandboxSync，没有就建一个。"""
        return _cache.get_conn(self.sandbox_id, self.connection_config, self.connect_timeout)

    def __enter__(self) -> "SandboxSession":
        _ = self.sandbox  # 提前触发 connect，让连接错误在 with 入口就暴露
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        # 连接归 _cache 托管，with 退出什么都不做
        return None

    # ---------------------- SDK 转发 ----------------------
    @property
    def commands(self):
        return self.sandbox.commands

    @property
    def files(self):
        return self.sandbox.files

    def stat(self, path: str):
        """探测 path 类型。返回 (kind, size)。

        kind ∈ {'dir', 'file', None}；不存在返回 (None, 0)。

        实现选用 `ls -ld` 而非 `[ -e ]` / `files.get_file_info`：
        - get_file_info path 不存在直接抛异常，不返回部分结果；返回的 mode
          字段被截位，无法可靠判 dir/file。
        - geesefs 挂载有 negative-stat-cache：先 `[ -e ]` 探到"不存在"，
          后续即便写入文件，再探仍是不存在。`ls -ld` 走 readdir+getattr
          路径对 cache 失效更敏感。
        """
        from sandbox._shutil import sh_quote, join_messages

        execution = self.commands.run(f"ls -ld --time-style=+%s -- {sh_quote(path)} 2>/dev/null")
        stdout = join_messages(execution.logs.stdout).strip()
        if execution.exit_code not in (0, None) or not stdout:
            return None, 0

        parts = stdout.split()
        if not parts:
            return None, 0
        first_char = parts[0][:1]
        kind = "dir" if first_char == "d" else "file" if first_char == "-" else None
        if kind is None:
            return None, 0

        size = 0
        if kind == "file" and len(parts) >= 5:
            try:
                size = int(parts[4])
            except ValueError:
                size = 0
        return kind, size

    def stat_and_read(self, path: str, max_size: int = 1 << 20):
        """1 次 shell 同时拿"类型 / 大小 / 内容"，供 write/edit 复用。

        返回 (kind, size, content):
            kind ∈ {'dir', 'file', None}
            size: file 时是字节数；其它情况 0
            content: file 且 size <= max_size 时是 str；其它情况 None
        """
        from sandbox._shutil import sh_quote, join_messages

        q = sh_quote(path)
        script = (
            f"if [ ! -e {q} ]; then echo MISSING; exit 0; fi; "
            f"if [ -d {q} ]; then echo DIR; exit 0; fi; "
            f"if [ ! -f {q} ]; then echo OTHER; exit 0; fi; "
            f"SIZE=$(stat -c %s -- {q} 2>/dev/null); "
            f'if [ -z "$SIZE" ]; then echo MISSING; exit 0; fi; '
            f"if [ $SIZE -gt {max_size} ]; then echo TOOBIG $SIZE; exit 0; fi; "
            f"echo FILE $SIZE; "
            f"cat -- {q}"
        )
        ex = self.commands.run(script)
        messages = ex.logs.stdout or []
        if not messages:
            return None, 0, None
        marker = messages[0].text.strip()
        if marker == "MISSING":
            return None, 0, None
        if marker == "DIR":
            return "dir", 0, None
        if marker == "OTHER":
            # symlink / socket 等当不存在处理
            return None, 0, None
        if marker.startswith("TOOBIG "):
            try:
                size = int(marker.split(None, 1)[1])
            except (IndexError, ValueError):
                size = 0
            return "file", size, None
        if marker.startswith("FILE "):
            try:
                size = int(marker.split(None, 1)[1])
            except (IndexError, ValueError):
                size = 0
            content = join_messages(messages[1:])
            return "file", size, content
        return None, 0, None

    @property
    def has_rg(self) -> bool:
        """沙箱里是否装了 ripgrep。按 sandbox_id 缓存：整个进程只探一次。"""
        return _cache.has_rg(self.sandbox_id, self._probe_rg)

    def _probe_rg(self) -> bool:
        from sandbox._shutil import join_messages

        ex = self.commands.run("command -v rg >/dev/null 2>&1 && echo Y || echo N")
        return join_messages(ex.logs.stdout).strip() == "Y"

    def ensure_dir(self, path: str) -> None:
        """幂等地保证 path 存在为一个目录（mkdir -p）。

        geesefs 挂载根不支持 chmod，所以不能用 files.create_directories
        （SDK 内部对每个传入路径会 chmod，挂载根必失败）。`mkdir -p` 是
        shell 内置幂等，对挂载根/已存在目录都安全。
        """
        if not path or path == "/":
            return
        from sandbox._shutil import sh_quote, join_messages

        ex = self.commands.run(f"mkdir -p -- {sh_quote(path)}")
        if ex.exit_code not in (0, None):
            stderr = join_messages(ex.logs.stderr).strip()
            raise RuntimeError(f"ensure_dir failed for {path} (exit={ex.exit_code}): {stderr}")


# --------------------------------------------------------------------------
# AsyncSandboxSession — 异步沙箱连接，不阻塞事件循环
# --------------------------------------------------------------------------
class AsyncSandboxSession:
    """异步版 SandboxSession，内部使用 opensandbox 原生异步 SDK。

    `async with` 块退出时自动 close 连接（释放本地 HTTP 资源，不杀远端沙箱）。

    典型用法:
        async with AsyncSandboxSession.for_run_context(run_context) as session:
            result = await session.commands.run("pytest tests/")
    """

    def __init__(
        self,
        sandbox_id: str,
        connection_config: Optional[ConnectionConfig] = None,
        connect_timeout: timedelta = timedelta(seconds=30),
    ):
        if not sandbox_id:
            raise ValueError("sandbox_id is required")
        self.sandbox_id = sandbox_id
        self.connection_config = connection_config or _default_connection_config()
        self.connect_timeout = connect_timeout
        self._sandbox: Optional[SandboxAsync] = None

    # ---------------------- 工厂 ----------------------
    @classmethod
    async def for_run_context(
        cls,
        run_context: Optional["RunContext"],
        config_key: Optional[str] = None,
    ) -> "AsyncSandboxSession":
        """从 agno RunContext 解析 sandbox_id 并建立异步连接。

        config_key: 指定用哪套沙箱配置（对应 sandbox_config registry 里的 key）。
            None 时固定走用户沙箱 default，其他用途须显式指定。
        """
        get_run_sandbox_availability(
            run_context, profile=config_key or USER_SANDBOX_PROFILE,
        ).require_enabled()
        if run_context is None or not run_context.session_state:
            raise RuntimeError(
                "AsyncSandboxSession.for_run_context: run_context is None; "
                "agno did not inject it (check param name == 'run_context')"
            )
        if not run_context.session_state.get("_session_extra_data"):
            raise RuntimeError(
                "AsyncSandboxSession.for_run_context: "
                "run_context.session_state['_session_extra_data'] is empty"
            )
        sandbox_id = run_context.session_state["_session_extra_data"].get("sandbox_id")
        if not sandbox_id:
            raise RuntimeError(
                "AsyncSandboxSession.for_run_context: "
                "run_context.session_state['_session_extra_data'].get('sandbox_id') is empty"
            )

        connection_config = (
            get_sandbox_config(config_key).to_connection_config() if config_key else None
        )
        session = cls(sandbox_id=sandbox_id, connection_config=connection_config)
        await session._connect()
        return session

    # ---------------------- 连接 ----------------------
    async def _connect(self) -> None:
        """建立到远端沙箱的异步连接。"""
        self._sandbox = await SandboxAsync.connect(
            sandbox_id=self.sandbox_id,
            connection_config=self.connection_config,
            connect_timeout=self.connect_timeout,
            skip_health_check=True,
        )

    @property
    def sandbox(self) -> SandboxAsync:
        if self._sandbox is None:
            raise RuntimeError("Sandbox not connected; call _connect() or use async with first")
        return self._sandbox

    async def __aenter__(self) -> "AsyncSandboxSession":
        if self._sandbox is None:
            await self._connect()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self._sandbox is not None:
            try:
                await self._sandbox.close()
            except Exception:
                pass

    # ---------------------- SDK 转发 ----------------------
    @property
    def commands(self):
        return self.sandbox.commands

    @property
    def files(self):
        """沙箱文件 API（与同步版 ``SandboxSession.files`` 同形）。

        转发的意义在于调用方只与门面交互，不必穿透 ``session.sandbox.files`` 去拿底层
        SDK 对象；两个门面的能力面保持一致，后续也不会有人再补一次穿透。
        """
        return self.sandbox.files
