"""``agno.skills.loaders.local.LocalSkills`` 的远端版本。

构造期同步执行，只读元数据；instructions / scripts / references 的具体内容
留给 ``SandboxSkills`` 在工具调用期再回沙箱拉。

性能笔记
========
旧实现走 ``commands.run`` (find / ls / cat) 累计 ``2 + 4N`` 次 RTT，
单 RTT ~770ms（shell 启动开销），N=6 时 ~20s。

新实现改走 SDK 原生 ``files.search`` + ``files.read_file``：
- 1 次 search 拿到 root 下递归全量文件元信息（含 size），不进 shell；
- 每个 SKILL.md 走 1 次 read_file（HTTP 字节流，~6-15ms/次）。
N=6 时实测稳态 ~57ms，比旧实现快 ~360x。
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from agno.skills.errors import SkillValidationError
from agno.skills.loaders.base import SkillLoader
from agno.skills.skill import Skill
from agno.skills.validator import ALLOWED_FIELDS, validate_metadata
from agno.utils.log import log_debug, log_warning
from opensandbox.models.filesystem import SearchEntry

from sandbox.sandbox_session import SandboxSession

_FRONTMATTER_RE = re.compile(r"^---\s*\n(.*?)\n---\s*\n?(.*)$", re.DOTALL)


class SandboxSkillsLoader(SkillLoader):
    """从沙箱里 ``<root>/<name>/SKILL.md`` 发现 skill。

    Args:
        sandbox_id: 沙箱归属的 sandbox id。``load()`` 在预热 / 工具调用期同步执行，
            那时没有 RunContext，必须显式给一个。
        root: 沙箱内 skills 根目录，默认 ``/workspace/.skills``。
        validate: 是否启用与 agno 等价的 SKILL.md 严格校验，失败抛
            ``SkillValidationError``。默认开启。
        max_skill_md_bytes: SKILL.md 单文件大小上限；默认 None = 不限，
            行为与 agno LocalSkills 一致。
    """

    def __init__(
        self,
        sandbox_id: str,
        root: str = "/workspace/.skills",
        validate: bool = True,
        max_skill_md_bytes: Optional[int] = None,
    ):
        if not sandbox_id:
            raise ValueError("SandboxSkillsLoader: sandbox_id is required")
        self.sandbox_id = sandbox_id
        self.root = root.rstrip("/") or "/"
        self.validate = validate
        self.max_skill_md_bytes = max_skill_md_bytes

    # -- SkillLoader 接口 -----------------------------------------------------

    def load(self) -> List[Skill]:
        try:
            session = self._open_session()
        except Exception as e:
            log_warning(f"SandboxSkillsLoader: cannot connect to sandbox for {self.sandbox_id}: {e}")
            return []

        # 1) 一次性递归列 root 下所有文件，含 size。失败/root 不存在 -> 空列表。
        try:
            entries = session.files.search(SearchEntry(path=self.root, pattern="*"))
        except Exception as e:
            log_warning(f"SandboxSkillsLoader: search failed for {self.root}: {e}")
            return []

        # 2) 在内存里按 skill 名分桶。规则与旧实现保持一致：
        #    - SKILL.md 必须在 <root>/<skill>/SKILL.md
        #    - scripts/references 只取深度=1 的直接子文件，且不含隐藏文件
        index = self._build_index(entries)
        if not index:
            log_debug(f"SandboxSkillsLoader: no skill candidates under {self.root}")
            return []

        # 3) 逐个解析 + 读 SKILL.md。串行即可：
        #    - search 已经摊掉了"列目录"成本
        #    - 单次 read_file ~10ms，6 个 skill ~60ms 已经够快
        skills: List[Skill] = []
        for name in sorted(index):
            meta = index[name]
            skill = self._load_skill(session, name, meta)
            if skill is not None:
                skills.append(skill)

        log_debug(f"SandboxSkillsLoader: loaded {len(skills)}/{len(index)} skills from {self.root}")
        return skills

    # -- 索引构造 -------------------------------------------------------------

    def _build_index(self, entries) -> Dict[str, Dict[str, Any]]:
        """把扁平 entries 列表组织成 ``{skill_name: {skill_md, scripts, refs}}``。

        过滤规则与旧 `_list(... ! -name '.*')` 保持一致：跳过任何路径段
        以 '.' 开头的 entry（隐藏文件 / dotdir）。
        """
        prefix = self.root.rstrip("/") + "/"
        out: Dict[str, Dict[str, Any]] = defaultdict(
            lambda: {"skill_md": None, "skill_md_size": 0, "scripts": [], "references": []}
        )
        for e in entries:
            if not e.path.startswith(prefix):
                continue
            rel = e.path[len(prefix) :]
            parts = rel.split("/")
            if any(p.startswith(".") or not p for p in parts):
                continue

            skill = parts[0]
            # 深度=2: <skill>/SKILL.md
            if len(parts) == 2 and parts[1] == "SKILL.md":
                out[skill]["skill_md"] = e.path
                out[skill]["skill_md_size"] = getattr(e, "size", 0) or 0
            # 深度=3: <skill>/{scripts,references}/<file>
            elif len(parts) == 3 and parts[1] in ("scripts", "references"):
                out[skill][parts[1]].append(parts[2])
            # 其它深度（assets/、scripts 子目录里的文件等）忽略
        return out

    # -- 单个 skill -----------------------------------------------------------

    def _load_skill(
        self, session: SandboxSession, name: str, meta: Dict[str, Any]
    ) -> Optional[Skill]:
        skill_md_path = meta["skill_md"]
        size = meta["skill_md_size"]

        # 与旧实现的 too_big 判断对齐：在读之前就能拒掉超大文件
        too_big = self.max_skill_md_bytes is not None and size > self.max_skill_md_bytes
        kind = "file" if skill_md_path else None

        content: Optional[str] = None
        read_error: Optional[str] = None
        if skill_md_path and not too_big:
            try:
                content = session.files.read_file(skill_md_path, encoding="utf-8")
            except Exception as e:
                read_error = f"{type(e).__name__}: {e}"

        # 读文件失败（沙箱连接抖动等瞬时故障）按降级处理：跳过该 skill，
        # 不抛异常。这与 load() 顶层对 _open_session / search 失败的容错策略
        # 对齐——单个 SKILL.md 读不到只丢失该 skill，不应拖垮整条编排 run。
        # 注意：此处只覆盖"读文件抛异常"的可降级场景；too_big、缺 SKILL.md、
        # frontmatter 非法等真·数据问题仍走下方 _validate 抛 SkillValidationError。
        if read_error is not None:
            log_warning(
                f"SandboxSkillsLoader: skip {self.root}/{name} due to read error: {read_error}"
            )
            return None

        # 先解析再归一化：将 version 等非标准字段归入 metadata 子字典，
        # 避免后续 validate_metadata 因 Unexpected fields 抛异常。
        parsed_metadata: Dict[str, Any] = {}
        instructions: str = ""
        if content is not None:
            parsed_metadata, instructions = _parse_skill_md(content)
            _normalize_frontmatter(parsed_metadata)

        if self.validate:
            errors = self._validate(name, kind, size, too_big, content, read_error, parsed_metadata)
            if errors:
                raise SkillValidationError(f"Skill validation failed for '{name}'", errors=errors)

        if content is None:
            log_debug(
                f"SandboxSkillsLoader: skip {self.root}/{name} "
                f"(kind={kind}, too_big={too_big}, read_error={read_error})"
            )
            return None

        return Skill(
            name=parsed_metadata.get("name") or name,
            description=parsed_metadata.get("description", "") or "",
            instructions=instructions,
            source_path=f"{self.root}/{name}",
            scripts=sorted(meta["scripts"]),
            references=sorted(meta["references"]),
            metadata=parsed_metadata.get("metadata"),
            license=parsed_metadata.get("license"),
            compatibility=parsed_metadata.get("compatibility"),
            allowed_tools=parsed_metadata.get("allowed-tools"),
        )

    # -- 校验：与 agno.skills.validator.validate_skill_directory 等价 --------

    @staticmethod
    def _validate(
        folder_name: str,
        kind: Optional[str],
        size: int,
        too_big: bool,
        content: Optional[str],
        read_error: Optional[str],
        parsed_metadata: Dict[str, Any],
    ) -> List[str]:
        if kind is None:
            return ["Missing required file: SKILL.md"]
        if kind != "file":
            return ["SKILL.md is not a regular file"]
        if too_big:
            return [f"SKILL.md too large to load ({size} bytes)"]
        if content is None:
            return [f"Error reading SKILL.md: {read_error}"]

        errors = list(validate_metadata(parsed_metadata, skill_dir=None))
        if parsed_metadata.get("name") and parsed_metadata["name"] != folder_name:
            errors.append(
                f"Directory name '{folder_name}' must match skill name '{parsed_metadata['name']}'"
            )
        return errors

    # -- session ----------------------------------------------------------------

    def _open_session(self) -> SandboxSession:
        return SandboxSession(sandbox_id=self.sandbox_id)


# ---- module helpers --------------------------------------------------------


def _parse_skill_md(content: str) -> Tuple[Dict[str, Any], str]:
    """容错解析 SKILL.md：返回 (frontmatter, body)。失败也不抛，给空 dict。"""
    match = _FRONTMATTER_RE.match(content)
    if not match:
        return {}, content
    try:
        import yaml

        fm = yaml.safe_load(match.group(1)) or {}
        if not isinstance(fm, dict):
            fm = {}
    except Exception:
        fm = _parse_simple_frontmatter(match.group(1))
    return fm, match.group(2).strip()


def _parse_simple_frontmatter(text: str) -> Dict[str, Any]:
    """yaml 缺失时的兜底简易解析器，只认 ``key: value`` 形式。"""
    result: Dict[str, Any] = {}
    for line in text.strip().split("\n"):
        if ":" in line:
            key, value = line.split(":", 1)
            result[key.strip()] = value.strip().strip('"').strip("'")
    return result


def _normalize_frontmatter(fm: Dict[str, Any]) -> None:
    """将 SKILL.md frontmatter 中不在标准字段列表里的键归入 ``metadata`` 子字典。

    agno 规范要求 ``version``、``author`` 等扩展字段必须放在 ``metadata``
    嵌套字典内，而不是作为顶层键。此函数原地修改 dict，避免因上游 SKILL.md
    写法不规范导致 ``SkillValidationError`` 中断整个 workflow。
    """
    extra: Dict[str, Any] = {}
    for key in list(fm.keys()):
        if key not in ALLOWED_FIELDS:
            extra[key] = fm.pop(key)
    if not extra:
        return
    existing_metadata = fm.get("metadata")
    if isinstance(existing_metadata, dict):
        merged = {**existing_metadata, **extra}
    else:
        merged = extra
    fm["metadata"] = merged
