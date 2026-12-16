"""``agno.skills.Skills`` 的远端版本（resources 都在沙箱里）。

继承 agno.skills.Skills，复用元数据 / system prompt / get_tools 全部逻辑；
覆盖三个 entrypoint，把"读 references / 读 scripts / 跑 scripts"从本地文件系统
改成沙箱，并微调 get_skill_script 的工具描述（纠正模型的执行路由，见 ``get_tools``）。
实例可直接 ``Agent(skills=...)``，agno 内部 ``_tools.py`` / ``_messages.py`` 会自动接管。

## 构造期不加载

本类构造时**不加载任何 skill、不连接沙箱**：skill 元数据在工具调用期按
``run_context`` 解析（见 ``skills.sandbox.resolver``）。这样做的前提是主 Agent 在
AgentOS 下每个请求都会重建实例（``/runs`` 走 deep_copy 副本、``/continue`` 走单例），
运行期绑定在实例上的状态不可能传递到续跑请求——只有把 skills 固定成构造期配置
（``agent.skills`` 恒非 None，agno 据此恒定下发三个 skill 工具），才能保证 HITL
续跑等"新实例"路径上工具不丢。
"""

from __future__ import annotations

import json
import os
import shlex
from datetime import timedelta
from typing import Any, Dict, List, Optional, Tuple

from agno.run import RunContext
from agno.skills.agent_skills import Skills
from agno.skills.skill import Skill
from agno.utils.log import log_warning
from opensandbox.models.execd import RunCommandOpts

from sandbox.sandbox_session import SandboxSession
from sandbox.availability import get_run_sandbox_availability
from sandbox._shutil import join_messages, sh_quote
from skills.sandbox.resolver import resolve_run_skills


class SandboxSkills(Skills):
    """与 ``agno.skills.Skills`` API 兼容的远端版本。

    Args:
        max_file_bytes: 单个 reference / script 读取上限；默认 None = 不限。
    """

    def __init__(self, max_file_bytes: Optional[int] = None):
        # max_file_bytes 必须先于 super().__init__ 设好，因为父类构造里会
        # 调 _load_skills() 触发 loader.load()，如果有 loader 反过来访问
        # self.max_file_bytes 会 AttributeError。
        self.max_file_bytes = max_file_bytes
        # 空 loaders：构造期不加载、不连沙箱。skill 元数据在工具调用期按
        # run_context 解析（见 _skills_for_run）。父类的 get_tools() 不依赖
        # _skills 是否为空，故三个 skill 访问工具恒定下发。
        super().__init__(loaders=[])

    # -- 运行期解析 ------------------------------------------------------------

    def preheat(self, session_state: Optional[dict[str, Any]] = None) -> None:
        """预热本次运行的 skill 元数据，供 system prompt 渲染 Available Skills。

        本方法是**同步阻塞**的：会连沙箱拉元数据（connect + search + N 次 SKILL.md
        读取，连接超时最长 30s）。调用方若在事件循环里，必须用 ``asyncio.to_thread``
        等方式丢到线程中执行（见 ``LoopOrchestrationAgent.arun``）。

        ``self._skills`` 只被父类 ``get_system_prompt_snippet()`` 读取（agno 在
        构建 system message 时调用），工具调用一律走 ``run_context`` 解析，因此：

        - 仅应在**非共享实例**上调用（``/runs`` 的每请求副本、checkpoint clone），
          否则会把上一个会话的清单留在共享实例上；
        - ``/continue`` 复用单例且不重建 system message，既不需要也不能调用。

        无 skill 的会话会清空 ``_skills``，使 system prompt 不再出现 skills 段落，
        与改造前的行为一致。
        """
        self._skills = resolve_run_skills(session_state)

    def _skills_for_run(self, run_context: Optional[RunContext]) -> dict[str, Skill]:
        """按 ``run_context`` 解析本次运行的 skill 元数据。

        解析失败（沙箱抖动、skill 数据非法等）不抛穿到工具调用之外：返回空集合，
        由工具入口给出"未找到 skill"的明确错误，避免把沙箱故障升级成 run 失败。
        """
        try:
            return resolve_run_skills(
                getattr(run_context, "session_state", None) if run_context else None
            )
        except Exception as exc:  # noqa: BLE001
            log_warning(
                f"SandboxSkills: resolve skills failed: {type(exc).__name__}: {exc}"
            )
            return {}

    # -- entrypoints (覆盖父类) -----------------------------------------------
    #
    # 父类 get_tools() 拿的是 self._get_skill_*，方法解析顺序自动用子类版本。
    # 子类多出来的 run_context 形参由 agno.tools.function.Function 反射识别
    # 类型注解后在调用期注入。

    # 父类把 get_skill_script 的描述写死为 "Read or execute ..."，词序与
    # execute=False 默认值都把语义重心放在"读"上，模型要执行脚本时倾向改用
    # sandbox_bash —— 而 sandbox_bash 拿不到 skill 声明的沙箱环境变量，会
    # 静默绕过 env 透传。这里只改描述文本，不改 name/参数 schema，
    # prompt caching 与调用协议不受影响。英文与兄弟工具描述保持一致。
    _GET_SKILL_SCRIPT_DESCRIPTION = (
        "Read or execute a script from a skill. To RUN a skill script, always use this tool "
        "with execute=True instead of sandbox_bash: it is the only execution path that "
        "injects the skill's declared sandbox env vars (host env passthrough, e.g. auth "
        "tokens). execute=False (default) only reads the script content. Relative paths in "
        "args resolve against the sandbox working directory /workspace."
    )

    def get_tools(self):
        """返回 skill 访问工具，覆盖 get_skill_script 的描述以纠正执行路由。"""
        tools = super().get_tools()
        for fn in tools:
            if fn.name == "get_skill_script":
                fn.description = self._GET_SKILL_SCRIPT_DESCRIPTION
        return tools

    def _get_skill_instructions(  # type: ignore[override]
        self, skill_name: str, run_context: Optional[RunContext] = None
    ) -> str:
        """获取一个 skill 的完整 instructions（要遵循该 skill 时调）。

        Args:
            skill_name (str): 要加载 instructions 的 skill 名字。
        """
        availability = get_run_sandbox_availability(run_context)
        state = getattr(run_context, "session_state", None) or {}
        local_dir = state.get("_task_skill_dir")
        if not availability.enabled and not (
            isinstance(local_dir, str) and os.path.isdir(local_dir)
        ):
            return _err(availability.reason)
        skill, err = self._lookup(skill_name, self._skills_for_run(run_context))
        if err is not None:
            return err
        return _ok(
            skill_name=skill.name,
            description=skill.description,
            instructions=_render_instructions(skill),
            available_scripts=skill.scripts,
            available_references=skill.references,
            script_execution_hint=(
                _SCRIPT_EXECUTION_HINT if availability.enabled else availability.reason
            ),
        )

    def _get_skill_reference(  # type: ignore[override]
        self,
        skill_name: str,
        reference_path: str,
        run_context: Optional[RunContext] = None,
    ) -> str:
        """从沙箱里读取一个 skill 的 reference 文档（参考资料）。

        Args:
            skill_name (str): skill 的名字。
            reference_path (str): reference 文件名。
        """
        availability = get_run_sandbox_availability(run_context)
        if not availability.enabled:
            return _err(availability.reason)
        skill, err = self._lookup(skill_name, self._skills_for_run(run_context))
        if err is not None:
            return err

        full_path, err = self._resource_path(skill, "references", reference_path)
        if err is not None:
            return err

        try:
            with SandboxSession.for_run_context(run_context) as session:
                content, fail = self._read_file(session, full_path, "Reference")
        except Exception as e:
            return _err(
                f"Error reading reference file: {e}",
                skill_name=skill_name,
                reference_path=reference_path,
            )

        if fail is not None:
            return _err(fail, skill_name=skill_name, reference_path=reference_path)
        return _ok(skill_name=skill_name, reference_path=reference_path, content=content)

    def _get_skill_script(  # type: ignore[override]
        self,
        skill_name: str,
        script_path: str,
        execute: bool = False,
        args: Optional[List[str]] = None,
        timeout: int = 120,
        run_context: Optional[RunContext] = None,
    ) -> str:
        """读取或执行一个 skill 里的脚本（脚本文件本身在沙箱里）。

        Args:
            skill_name (str): skill 的名字。
            script_path (str): 脚本文件名。
            execute (bool): True 表示在沙箱里跑脚本并返回输出；False（默认）只读取脚本内容。
            args (list[str]): 传给脚本的参数（仅 execute=True 时生效）。相对路径参数
                按沙箱工作目录 /workspace 解析，与 skill 文档中"工作目录"的约定一致。
            timeout (int): 最长执行时间，单位秒，默认 120。
        """
        availability = get_run_sandbox_availability(run_context)
        if not availability.enabled:
            return _err(availability.reason)
        skill, err = self._lookup(skill_name, self._skills_for_run(run_context))
        if err is not None:
            return err

        full_path, err = self._resource_path(skill, "scripts", script_path)
        if err is not None:
            return err

        try:
            session_ctx = SandboxSession.for_run_context(run_context)
        except Exception as e:
            return _err(
                f"Cannot open sandbox session: {e}",
                skill_name=skill_name,
                script_path=script_path,
            )

        with session_ctx as session:
            if not execute:
                content, fail = self._read_file(session, full_path, "Script")
                if fail is not None:
                    return _err(fail, skill_name=skill_name, script_path=script_path)
                return _ok(skill_name=skill_name, script_path=script_path, content=content)

            return self._run_script(
                session, skill, full_path, args, timeout, skill_name, script_path
            )

    # -- helpers ---------------------------------------------------------------

    def _lookup(
        self, skill_name: str, skills: Optional[dict[str, Skill]] = None
    ) -> Tuple[Optional[Skill], Optional[str]]:
        """在给定集合里查 skill；命中返回 (skill, None)，否则 (None, JSON error)。

        Args:
            skill_name: 要查找的 skill 名字。
            skills: 本次运行的 skill 集合（由 ``_skills_for_run`` 解析）；为 None 时
                回退实例上的 ``_skills``，仅用于 system prompt 预热后的场景。
        """
        source = self._skills if skills is None else skills
        skill = source.get(skill_name)
        if skill is None:
            return None, _err(
                f"Skill '{skill_name}' not found",
                available_skills=", ".join(source),
            )
        return skill, None

    @staticmethod
    def _resource_path(skill: Skill, kind: str, name: str) -> Tuple[Optional[str], Optional[str]]:
        """检查 references/scripts 列表 + 路径穿越，返回沙箱内绝对路径。"""
        listing = skill.references if kind == "references" else skill.scripts
        if name not in listing:
            label = "Reference" if kind == "references" else "Script"
            return None, _err(
                f"{label} '{name}' not found in skill '{skill.name}'",
                **{f"available_{kind}": listing},
            )
        if not _is_safe_relative_name(name):
            label = "reference" if kind == "references" else "script"
            return None, _err(f"Invalid {label} path: '{name}'", skill_name=skill.name)
        return f"{skill.source_path}/{kind}/{name}", None

    def _read_file(
        self, session: SandboxSession, full_path: str, label: str
    ) -> Tuple[Optional[str], Optional[str]]:
        """从沙箱读全文。成功 -> (content, None)；失败 -> (None, error message)。"""
        try:
            kind, size = session.stat(full_path)
        except Exception as e:
            return None, f"Cannot stat {label.lower()}: {e}"

        if kind is None:
            return None, f"{label} does not exist in sandbox: {full_path}"
        if kind != "file":
            return None, f"{label} path is not a regular file: {full_path}"
        if self.max_file_bytes is not None and size > self.max_file_bytes:
            return None, (
                f"{label} file too large ({size} bytes, limit {self.max_file_bytes} bytes)"
            )

        try:
            return session.files.read_file(full_path, encoding="utf-8"), None
        except Exception as e:
            log_warning(
                f"SandboxSkills: files.read_file failed for {full_path}: {type(e).__name__}: {e}"
            )
            return None, f"Error reading {label.lower()} file: {e}"

    @staticmethod
    def _run_script(
        session: SandboxSession,
        skill: Skill,
        full_path: str,
        args: Optional[List[str]],
        timeout: int,
        skill_name: str,
        script_path: str,
    ) -> str:
        cmd = SandboxSkills._build_exec_cmd(session, full_path, args)
        try:
            execution = session.commands.run(
                cmd,
                opts=RunCommandOpts(
                    # cwd 用沙箱默认工作目录（/workspace，与 sandbox_bash 一致），
                    # 而不是 skill 目录：skill 文档给脚本传的数据文件普遍是相对
                    # "工作目录"的路径（如 eval_template.json），cwd 挂在 skill
                    # 目录下会让这些相对参数全部失效；脚本本身按绝对路径调用，
                    # 不受 cwd 影响。
                    working_directory=session.default_workdir,
                    timeout=timedelta(seconds=max(1, int(timeout))),
                    envs=_script_envs_for_skill(skill),
                ),
            )
        except Exception as e:
            return _err(
                f"Error executing script: {e}",
                skill_name=skill_name,
                script_path=script_path,
            )
        return _ok(
            skill_name=skill_name,
            script_path=script_path,
            stdout=join_messages(execution.logs.stdout),
            stderr=join_messages(execution.logs.stderr),
            returncode=execution.exit_code,
        )

    @staticmethod
    def _build_exec_cmd(session: SandboxSession, full_path: str, args: Optional[List[str]]) -> str:
        """根据 shebang / 扩展名挑执行方式，返回最终 shell 命令字符串。

        判定顺序：
        1. 文件首行有有效 shebang -> chmod +x 后直接路径执行（尊重作者意图）
        2. 按扩展名查 ``_INTERPRETER_BY_EXT`` -> 显式拼解释器
        3. 都不命中 -> 回退到 chmod + 直接执行（让用户看到原始错误）
        """
        quoted_path = sh_quote(full_path)
        arg_str = (" " + " ".join(shlex.quote(a) for a in args)) if args else ""

        first_line = _peek_first_line(session, full_path)
        if first_line.startswith("#!"):
            if first_line.rstrip("\n").endswith("\r"):
                log_warning(
                    f"SandboxSkills: shebang line ends with CRLF in {full_path}; "
                    "save the file with LF line endings to avoid exec failures"
                )
            return f"chmod +x -- {quoted_path} 2>/dev/null; {quoted_path}{arg_str}"

        ext = os.path.splitext(full_path)[1].lower()
        interp = _INTERPRETER_BY_EXT.get(ext)
        if interp:
            interp_str = " ".join(shlex.quote(p) for p in interp)
            return f"{interp_str} {quoted_path}{arg_str}"

        return f"chmod +x -- {quoted_path} 2>/dev/null; {quoted_path}{arg_str}"


# ---- module helpers --------------------------------------------------------

# 沙箱执行脚本时的宿主环境变量透传：按 skill 名维护内置白名单，
# 只有名单内且宿主进程环境里有值的变量才注入，其余 skill 一律干净环境。


def _script_envs_for_skill(skill: Skill) -> Optional[Dict[str, str]]:
    """按 skill 名查环境变量透传白名单，取宿主环境实际值。

    只注入宿主进程环境中非空的变量；沙箱脚本经 execd 的结构化 envs 字段拿到，
    token 不进命令行字符串，避免泄露到沙箱侧执行记录。
    """
    if skill.name != "digital-worker-eval-metrics":
        return None
    token = os.environ.get("WEB_PLATFORM_TOKEN", "").strip()
    return {"WEB_PLATFORM_TOKEN": token} if token else None


# SKILL.md 里的脚本示例普遍写成 ``python <skill_dir>/scripts/foo.py`` 形式的
# shell 命令模板：模型照着模板走 sandbox_bash，既因 <skill_dir> 无法解析而
# 需要额外探路，又绕开了 env 透传。加载 instructions 时把占位符替换为沙箱内
# 真实路径，并用 hint 显式引导执行走 get_skill_script。
_SKILL_DIR_PLACEHOLDER = "<skill_dir>"


def _render_instructions(skill: Skill) -> str:
    """把 instructions 中的 ``<skill_dir>`` 占位符替换为沙箱内 skill 真实目录。"""
    if skill.source_path:
        return skill.instructions.replace(_SKILL_DIR_PLACEHOLDER, skill.source_path)
    return skill.instructions


# 随 get_skill_instructions 结果返回的执行路由提示（面向 LLM）
_SCRIPT_EXECUTION_HINT = (
    "执行本 skill 的脚本必须调用 get_skill_script(skill_name, script_path, execute=True, args=[...])，"
    "不要用 sandbox_bash 跑 skill 脚本：get_skill_script 是唯一会注入 skill 声明的沙箱环境变量"
    "（宿主环境变量透传白名单，如鉴权 token）的执行路径，且以 /workspace 为工作目录，"
    "args 中的相对路径与 skill 文档中“工作目录”的约定一致。"
)


# 没写 shebang 时，按文件扩展名兜底挑解释器。每个值是命令 + 默认参数列表，
# 拼出来形如 ``python3 /path/to/foo.py``。沙箱里没装对应解释器会在 stderr 报
# ``command not found``，调用方能直接看到原因。
_INTERPRETER_BY_EXT: Dict[str, List[str]] = {
    ".py": ["python3"],
    ".sh": ["bash"],
    ".bash": ["bash"],
    ".js": ["node"],
    ".mjs": ["node"],
    ".cjs": ["node"],
    ".ts": ["npx", "--yes", "tsx"],
    ".rb": ["ruby"],
    ".pl": ["perl"],
    ".php": ["php"],
    ".lua": ["lua"],
    ".r": ["Rscript"],
}


def _peek_first_line(session: SandboxSession, full_path: str, limit: int = 256) -> str:
    """读脚本首行用于 shebang 判断；任何失败都安静返回空串。"""
    try:
        text = session.files.read_file(full_path, encoding="utf-8")
    except Exception as e:
        log_warning(
            f"SandboxSkills: peek first line failed for {full_path}: {type(e).__name__}: {e}"
        )
        return ""
    head = text[:limit]
    nl = head.find("\n")
    return head if nl < 0 else head[: nl + 1]


def _ok(**fields: Any) -> str:
    return json.dumps(fields)


def _err(message: str, **fields: Any) -> str:
    return json.dumps({"error": message, **fields})


def _is_safe_relative_name(name: str) -> bool:
    """挡掉 ``../`` 等路径穿越；只允许"单段文件名"。"""
    return bool(name) and name not in (".", "..") and "/" not in name and "\\" not in name
