# coding=utf-8
"""QA Agent 平台知识检索工具（沙箱 + 本地降级）。

QA Agent 平台知识文档统一存放于 top 项目的团队沙箱（组沙箱）下
``/workspace/qa_agent_guide_doc/`` 目录，不再随本仓库代码维护。本工具集通过
OpenSandbox 远程沙箱访问知识库内容：

- ``list_platform_docs``：读取沙箱内 ``index.yaml`` 获取文档元数据，10 分钟缓存。
- ``search_platform_knowledge``：在沙箱内用 ripgrep 对知识目录做正则搜索。
- ``read_platform_doc``：在沙箱内用 bash 按行范围读取指定文档，并附文档页面链接
  （链接来自 ``index.yaml`` 中该文档的 ``source`` 字段）。

沙箱不可用时（未配置，或缺少持久化存储配置）自动降级为读取仓库内 ``docs/guides``
目录：格式与沙箱知识库一致（``index.yaml`` + ``*.md``），三个工具的入参与返回格式
保持不变。降级目录为空时如实返回"暂无文档"，不冒充检索成功。

沙箱连接策略：首次调用工具时通过 ``SandboxClient.create_or_connect("top")`` 主动
连接 top 项目的组沙箱，拿到 ``sandbox_id`` 后缓存到本工具实例；某次沙箱操作失败时，
清空缓存的 ``sandbox_id`` 并重新通过 ``SandboxClient`` 连接，重试一次。

设计要点：
- 不引入 RAG / 向量库：文档规模小，采用沙箱内 ripgrep 全文正则搜索 + bash 行范围读取。
- 召回不依赖元数据：直接对知识目录下 markdown 全文做正则搜索，返回命中的文件名 +
  行号 + 命中行；元数据仅用于 list 展示与 read 的页面链接附加。
- 读取不返回全文：read 按行范围读取，避免上下文膨胀与注意力稀释。
- 文档页面链接由 ``index.yaml`` 的 ``source`` 字段统一声明，read 解析后以
  ``<doc_links>`` 块附在返回末尾；无 ``source`` 时不附链接（不报错）。
- 本地降级用 Python ``re`` 逐行匹配替代 ripgrep：文档在本地磁盘，不依赖沙箱镜像和
  rg；索引缺失时按目录内 ``*.md`` 文件名兜底，只放 markdown 也能列出与检索。
"""

from __future__ import annotations

import re
import time
from datetime import timedelta
from pathlib import Path

import yaml
from agno.run import RunContext
from agno.tools.toolkit import Toolkit
from agno.utils.log import log_info, log_warning

from opensandbox.models.execd import RunCommandOpts
from sandbox._shutil import join_messages, sh_quote
from sandbox.sandbox_client import SandboxClient
from sandbox.sandbox_session import AsyncSandboxSession
from sandbox.availability import get_sandbox_availability

# top 项目的组沙箱（团队空间）user_id，对应 SandboxClient.create_or_connect 的入参。
# 与 OrchestrationWorkflow._prepare_sandbox 中由 real_user_id 派生 groupname 的逻辑
# 一致：real_user_id="top_xxx@example.com" → groupname="top"。
_GROUP_USER_ID = "top"
# 知识库在组沙箱内的固定目录与索引文件。
_QA_GUIDE_DOC_DIR = "/workspace/qa_agent_guide_doc"
_INDEX_FILE = f"{_QA_GUIDE_DOC_DIR}/index.yaml"

# 本地降级知识库目录：沙箱不可用时直接读仓库内的 docs/guides，格式与沙箱知识库
# 一致（index.yaml + *.md）。按模块位置定位，不依赖进程工作目录。
_LOCAL_DOC_DIR = Path(__file__).resolve().parents[2] / "docs" / "guides"

# 沙箱命令默认超时（秒）。
_SANDBOX_CMD_TIMEOUT_S = 15.0
# index.yaml 元数据缓存 TTL（秒）。
_INDEX_CACHE_TTL_S = 600
# search 返回的命中行数上限，超过则截断并提示用更精确的 pattern。
_MAX_MATCH_LINES = 50
# read 单次返回的行数上限，避免 LLM 一次拉取过多。
_MAX_READ_OFFSET = 200
_MAX_OUTPUT_CHARS = 8000
_OUTPUT_TRUNCATED_NOTICE = f"\n\n[输出内容已截断，最多返回 {_MAX_OUTPUT_CHARS} 个字符。]"

# 平台知识检索失败时返回给 LLM 的统一哨兵：明确"未取得依据 + 禁止编造 + 拒答指引"。
# 用 <tool_error> 哨兵让 LLM 把失败与正常内容区分开，避免把失败文本当成检索结果兜底作答
# （沙箱不可用时曾出现主 Agent 凭参数化知识编造平台操作步骤的幻觉，故加此硬约束）。
_RETRIEVAL_UNAVAILABLE = (
    "<tool_error>平台知识检索失败：知识库不可用。</tool_error>\n"
    "【重要】你未取得任何可作为依据的平台知识。请直接如实告知用户："
    "平台知识库当前不可用，无法回答该问题。"
)

# 本地降级知识库为空时的提示：知识库确实没有内容，同样禁止凭自身知识作答。
_LOCAL_EMPTY_MESSAGE = (
    "平台知识库暂无文档：沙箱知识库不可用，本地降级知识库也没有内容。"
    "【注意】未取得任何平台知识依据，禁止依据自身知识编造答案。"
)


def _limit_output(content: str, *, links: str = "") -> str:
    """限制正文与可选文档链接的总长度，截断时优先保留完整的链接块。"""
    if len(content) + len(links) <= _MAX_OUTPUT_CHARS:
        return content + links
    budget = _MAX_OUTPUT_CHARS - len(_OUTPUT_TRUNCATED_NOTICE)
    if len(links) > budget:
        links = ""
    return content[: budget - len(links)] + _OUTPUT_TRUNCATED_NOTICE + links


def _is_safe_filename(file: str) -> bool:
    """校验是否为安全的纯文件名（不含目录分隔符、穿越符，非空）。

    Args:
        file: 待校验的文件名。

    Returns:
        合法纯文件名返回 True；含 ``/``/``\\``、以 ``.`` 开头或为空返回 False。
    """
    if not file or "/" in file or "\\" in file or file.startswith("."):
        return False
    return True


def _doc_id_from_file(file: str) -> str:
    """由文件名派生稳定 doc_id（去 ``.md`` 后缀）。

    Args:
        file: 文档文件名。

    Returns:
        派生的 doc_id。
    """
    return file.removesuffix(".md")


def _build_links_block(doc_id: str, source: str) -> str | None:
    """构造文档的结构化链接块，输出文档页面链接。

    Args:
        doc_id: 文档稳定标识。
        source: 文档页面链接（index.yaml 的 source 字段）。

    Returns:
        ``<doc_links>`` 标记的链接块文本；source 为空时返回 None（不附链接）。
    """
    if not source:
        return None
    return f'<doc_links doc_id="{doc_id}">\n- 文档页面: {source}\n</doc_links>'


def _strip_base_prefix(line: str) -> str:
    """将 rg 输出行中的知识目录绝对路径前缀剥离为纯文件名。

    rg ``--with-filename`` 输出形如 ``/workspace/qa_agent_guide_doc/文件名.md:42:命中行``，
    剥离固定目录前缀后得到 ``文件名.md:42:命中行``，便于 LLM 在 read 时直接用文件名。

    Args:
        line: rg 原始输出行。

    Returns:
        剥离目录前缀后的行。
    """
    return line.removeprefix(_QA_GUIDE_DOC_DIR + "/")


def _build_read_script(path: str, start: int, end: int) -> str:
    """构造按行范围读取文档的 bash 脚本。

    单条脚本三分支处理：文件缺失 / 起始行越界 / 正常输出带行号内容，
    避免多次沙箱往返。awk ``printf`` 输出 ``行号: 内容``，与 search 的
    ``file:line:content`` 行号对齐。

    缺失/越界哨兵使用 ``__QA_DOC_*__`` 前缀的不可 content 串：内容分支每行
    都有 ``<行号>: `` 前缀（不会以该哨兵开头），但为消除对这一隐式不变量的
    依赖、让意图自解释，仍用不会出现在正文里的前缀做哨兵。

    Args:
        path: 文档在沙箱内的绝对路径（已 sh_quote 转义由调用方完成）。
        start: 起始行号（1-based）。
        end: 结束行号（含）。

    Returns:
        可在沙箱 bash 中执行的脚本字符串。
    """
    q = sh_quote(path)
    # 注意：本段为普通字符串拼接（非 f-string），awk 花括号 { } 无需转义；
    # printf 中的 \\n 在 Python 源码里是字面 \n，由 awk 解释为换行。
    return (
        "if [ ! -f " + q + " ]; then echo '__QA_DOC_MISSING__'; "
        "else total=$(awk 'END{print NR}' " + q + "); "
        "if [ " + str(start) + ' -gt "$total" ]; then echo "__QA_DOC_OUT_OF_RANGE__:$total"; '
        "else awk -v s=" + str(start) + " -v e=" + str(end)
        + ' \'NR>=s && NR<=e {printf "%d: %s\\n", NR, $0}\' ' + q + "; fi; "
        "fi"
    )


def _build_rg_command(pattern: str, targets: list[str]) -> str:
    """构造 ripgrep 搜索命令。

    Args:
        pattern: 正则表达式（由 LLM 传入，sh_quote 转义后透传给 rg）。
        targets: 搜索目标绝对路径列表（目录或文件，均已 sh_quote 转义）。

    Returns:
        可在沙箱 bash 中执行的 rg 命令字符串。
    """
    # -n 行号；--no-heading 平铺 file:line:content；--with-filename 始终输出文件名
    # （单文件搜索时 rg 默认不带文件名前缀，加 --with-filename 保证格式一致）
    parts = ["rg", "-n", "--no-heading", "--with-filename", sh_quote(pattern)]
    parts.extend(sh_quote(t) for t in targets)
    return " ".join(parts)


def _parse_index_items(data: object) -> list[dict]:
    """把 ``index.yaml`` 解析结果规整为文档元数据列表。

    Args:
        data: ``yaml.safe_load`` 的结果。

    Returns:
        文档元数据列表，每项含 ``file``/``title``/``description``/``source``/``tags``；
        结构不符的条目跳过。
    """
    files = data.get("files", []) if isinstance(data, dict) else []
    docs: list[dict] = []
    for item in files:
        if not isinstance(item, dict):
            continue
        tags = item.get("tags")
        docs.append({
            "file": str(item.get("filename", "") or "").strip(),
            "title": str(item.get("title", "") or "").strip(),
            "description": str(item.get("description", "") or "").strip(),
            "source": str(item.get("source", "") or "").strip(),
            "tags": [str(t) for t in tags] if isinstance(tags, list) else [],
        })
    return docs


def _doc_table(docs: list[dict], empty_message: str) -> str:
    """把文档元数据渲染为 markdown 表格。

    Args:
        docs: 文档元数据列表。
        empty_message: 无文档时返回的提示文本。

    Returns:
        Markdown 表格；无文档时返回 ``empty_message``。
    """
    if not docs:
        return empty_message
    lines = ["| 文件名 | 标题 | 摘要 | 标签 |", "| --- | --- | --- | --- |"]
    for d in docs:
        tags = ", ".join(str(t) for t in d["tags"]) if d["tags"] else ""
        lines.append(
            f"| {d['file']} | {d['title'] or '（无）'} | "
            f"{d['description'] or '（无）'} | {tags or '（无）'} |"
        )
    return _limit_output("\n".join(lines))


def _format_matches(lines: list[str]) -> str:
    """按命中行数上限截断并拼装搜索结果。

    Args:
        lines: 已格式化为 ``文件名:行号:内容`` 的命中行。

    Returns:
        可直接返回给模型的命中文本，超限时附截断提示。
    """
    output = "\n".join(lines[:_MAX_MATCH_LINES])
    if len(lines) > _MAX_MATCH_LINES:
        output += (
            f"\n\n⚠️ 命中行数较多，已截断（最多 {_MAX_MATCH_LINES} 行）。"
            "请使用更精确的正则表达式缩小范围。"
        )
    return _limit_output(output)


def _with_doc_links(body: str, file: str, source: str) -> str:
    """给读取结果附加文档页面链接块。

    Args:
        body: 带行号前缀的文档片段。
        file: 文档文件名。
        source: 文档页面链接；为空时不附链接。

    Returns:
        正文，或正文 + ``<doc_links>`` 链接块。
    """
    links_block = _build_links_block(_doc_id_from_file(file), source)
    return _limit_output(body, links=f"\n\n{links_block}" if links_block else "")


def _local_md_files() -> list[Path]:
    """返回本地降级知识库下的 markdown 文件。

    Returns:
        按文件名排序的文档路径；目录不存在或没有文档时返回空列表。
    """
    if not _LOCAL_DOC_DIR.is_dir():
        return []
    return sorted(
        (
            path for path in _LOCAL_DOC_DIR.glob("*.md")
            if path.is_file() and not path.name.startswith(".")
        ),
        key=lambda path: path.name,
    )


def _read_local_docs() -> list[dict]:
    """读取本地降级知识库的文档元数据。

    优先解析 ``index.yaml``（与沙箱知识库同一格式）；索引缺失或解析为空时按目录内
    ``*.md`` 文件名兜底，保证只放 markdown 也能被列出与检索。

    Returns:
        文档元数据列表，结构与沙箱路径一致；目录为空时返回空列表。
    """
    index_file = _LOCAL_DOC_DIR / "index.yaml"
    if index_file.is_file():
        try:
            data = yaml.safe_load(index_file.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
            log_warning(f"本地知识库 index.yaml 读取或解析失败: {exc}")
            data = None
        docs = _parse_index_items(data)
        if docs:
            return docs
    return [
        {"file": path.name, "title": "", "description": "", "source": "", "tags": []}
        for path in _local_md_files()
    ]


def _local_source(file: str) -> str:
    """从本地 index.yaml 查文档页面链接。

    Args:
        file: 文档文件名。

    Returns:
        页面链接；索引缺失、未命中或读取失败时返回空串。
    """
    for doc in _read_local_docs():
        if doc["file"] == file:
            return doc["source"]
    return ""


def _search_local_knowledge(pattern: str, names: list[str] | None) -> str:
    """在本地降级知识库中按行做正则搜索。

    Args:
        pattern: 正则表达式（Python ``re`` 语法）。
        names: 限定搜索的文档文件名；None 表示搜索整个目录。

    Returns:
        与沙箱路径同格式的命中文本，或空知识库/非法正则/无命中的提示。
    """
    md_files = _local_md_files()
    if not md_files:
        return _LOCAL_EMPTY_MESSAGE
    paths = [_LOCAL_DOC_DIR / name for name in names] if names else md_files
    try:
        regex = re.compile(pattern)
    except re.error as exc:
        return _limit_output(f"正则表达式非法或搜索出错：{exc}")
    hits: list[str] = []
    for path in paths:
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            log_warning(f"本地知识库读取失败 {path.name}: {exc}")
            continue
        for lineno, line in enumerate(text.splitlines(), start=1):
            if regex.search(line):
                hits.append(f"{path.name}:{lineno}:{line}")
    if not hits:
        return (
            "未检索到匹配内容。请尝试更换或放宽正则表达式，"
            "或先用更通用的关键词定位文档。"
        )
    return _format_matches(hits)


def _read_local_doc(file: str, start: int, end: int) -> str:
    """从本地降级知识库按行范围读取文档。

    输出格式与沙箱路径一致（``行号: 内容`` + ``<doc_links>`` 链接块）。

    Args:
        file: 文档文件名（已通过安全校验）。
        start: 起始行号（1-based）。
        end: 结束行号（含）。

    Returns:
        文档片段与链接块；文件缺失、读取失败或行号越界时返回提示。
    """
    path = _LOCAL_DOC_DIR / file
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return _limit_output(f"文档不存在：{file}。请确认文件名（来自 search 结果）。")
    except (OSError, UnicodeDecodeError) as exc:
        log_warning(f"read_platform_doc 读取本地知识库失败: {exc}")
        return _RETRIEVAL_UNAVAILABLE
    lines = text.splitlines()
    if start > len(lines):
        return _limit_output(f"起始行号 {start} 超出文档总行数 {len(lines)}。")
    body = "\n".join(
        f"{lineno}: {line}"
        for lineno, line in enumerate(lines[start - 1:end], start=start)
    )
    return _with_doc_links(body, file, _local_source(file))


class QAPlatformKnowledgeTools(Toolkit):
    """QA Agent 平台知识检索工具（沙箱 + 本地降级）。

    提供三个工具供主 Agent 在回答平台使用、功能介绍、数字员工接入等问题时使用：
    - ``list_platform_docs``：读取沙箱内 ``index.yaml`` 列出文档元数据，10 分钟缓存。
    - ``search_platform_knowledge``：在沙箱内用 ripgrep 全文正则搜索，定位命中文档与行号。
    - ``read_platform_doc``：在沙箱内用 bash 按行范围读取文档片段，并自动附文档页面链接
      （从 ``index.yaml`` 的 ``source`` 字段读取）。

    沙箱不可用时三个工具统一降级为读取仓库内 ``docs/guides``，入参与返回格式不变。
    典型用法：先 list 了解文档主题 → search 定位（拿到 file:line）→ read 取片段，作答时附链接。
    """

    def __init__(self) -> None:
        tools = [
            (self.list_platform_docs, "list_platform_docs"),
            (self.search_platform_knowledge, "search_platform_knowledge"),
            (self.read_platform_doc, "read_platform_doc"),
        ]
        super().__init__(
            name="qa_platform_knowledge_tools",
            async_tools=tools,
            instructions=(
                "仅当用户询问 QA Agent 平台自身的功能、使用流程、数字员工接入或平台基建时使用平台知识工具。"
                "必要时先 `list_platform_docs`，再 `search_platform_knowledge`，最后 `read_platform_doc` 读取命中片段。"
                "通用技术问题、项目代码、业务数据、组知识库、外部系统或需要实际执行的任务，不属于平台知识问答。"
                "回答必须基于读到的文档，并附上 `<doc_links>` 中的链接。不得依赖自身知识作答或编造链接。"
                "工具失败或无命中时，如实说明知识库暂不可用或未检索到结果，并给出替代途径。"
            ),
            add_instructions=True,
        )
        # top 组沙箱客户端（与 OrchestrationWorkflow 同一实现）。
        self._sandbox_client: SandboxClient | None = None
        # 缓存的组沙箱 sandbox_id；沙箱操作失败时置 None 触发重连。
        self._group_sandbox_id: str | None = None
        # index.yaml 元数据缓存：(加载时间戳, 文档元数据列表)。
        self._index_cache: tuple[float, list[dict]] | None = None

    # ------------------------------------------------------------------
    # 沙箱连接
    # ------------------------------------------------------------------
    async def _acquire_sandbox_id(self) -> str:
        """获取 top 组沙箱的 sandbox_id，缓存后复用。

        缓存为空时通过 ``SandboxClient.create_or_connect("top")`` 主动连接；
        已有沙箱 RUNNING 则复用（返回同一 sandbox_id），否则新建。

        Returns:
            top 组沙箱的 sandbox_id。

        Raises:
            RuntimeError: create_or_connect 未返回 sandbox_id。
        """
        if self._group_sandbox_id:
            return self._group_sandbox_id
        get_sandbox_availability().require_enabled()
        if self._sandbox_client is None:
            self._sandbox_client = SandboxClient(config_key="default")
        ret = await self._sandbox_client.create_or_connect(_GROUP_USER_ID, None)
        sid = ret.get("sandbox_id", "")
        if not sid:
            raise RuntimeError("SandboxClient.create_or_connect 未返回 sandbox_id")
        self._group_sandbox_id = sid
        log_info(f"QA 知识库已连接 top 组沙箱: sandbox_id={sid}")
        return sid

    async def _run_in_group_sandbox(self, command: str):
        """在 top 组沙箱执行 bash 命令，返回 opensandbox Execution。

        沙箱操作抛异常（连接/网络层失败）时清空缓存 sandbox_id 重新连接并重试一次；
        rg/cat 等命令自身的非零退出码不视为沙箱失败，由调用方按 exit_code 解析。

        Args:
            command: 可在沙箱 bash 中执行的命令字符串。

        Returns:
            opensandbox Execution 对象（含 logs.stdout/logs.stderr/exit_code）。

        Raises:
            Exception: 重试一次仍失败时抛出最后一次异常，由调用方翻译为提示。
        """
        last_exc: Exception | None = None
        for attempt in range(2):
            sid = await self._acquire_sandbox_id()
            try:
                async with AsyncSandboxSession(sandbox_id=sid) as session:
                    opts = RunCommandOpts(
                        working_directory="/workspace",
                        timeout=timedelta(seconds=_SANDBOX_CMD_TIMEOUT_S),
                    )
                    return await session.commands.run(command, opts=opts)
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                log_warning(f"top 组沙箱命令执行失败(attempt {attempt + 1})，重置连接重试: {exc}")
                # 清空缓存，下次 _acquire_sandbox_id 重新通过 client 连接
                self._group_sandbox_id = None
                continue
        raise last_exc  # type: ignore[misc]

    # ------------------------------------------------------------------
    # index.yaml 元数据
    # ------------------------------------------------------------------
    async def _get_index_docs(self) -> list[dict]:
        """读取沙箱内 ``index.yaml`` 获取文档元数据，10 分钟缓存。

        缓存未命中或已过期时通过沙箱 ``cat`` 读取并解析；读取失败或解析失败返回空列表
        （由调用方决定如何提示），不更新缓存。

        Returns:
            文档元数据列表，每项含 ``file``、``title``、``description``、``source``、``tags``。
        """
        now = time.time()
        if self._index_cache is not None:
            ts, docs = self._index_cache
            if now - ts < _INDEX_CACHE_TTL_S:
                return docs

        execution = await self._run_in_group_sandbox(f"cat -- {sh_quote(_INDEX_FILE)}")
        stdout = join_messages(execution.logs.stdout or [])
        # exit_code 非 0（文件缺失/沙箱异常）或输出为空：不更新缓存，返回空
        if execution.exit_code not in (0, None) or not stdout.strip():
            return []
        try:
            data = yaml.safe_load(stdout)
        except yaml.YAMLError:
            return []
        docs = _parse_index_items(data)
        self._index_cache = (now, docs)
        return docs

    async def _lookup_source(self, file: str) -> str:
        """从 index.yaml 缓存中查 file 的页面链接 source。

        Args:
            file: 文档文件名。

        Returns:
            source 链接；未命中或读取失败返回空串。
        """
        try:
            docs = await self._get_index_docs()
        except Exception:  # noqa: BLE001
            return ""
        for d in docs:
            if d["file"] == file:
                return d.get("source", "")
        return ""

    # ------------------------------------------------------------------
    # 工具方法
    # ------------------------------------------------------------------
    async def list_platform_docs(self, run_context: RunContext) -> str:
        """列出所有 QA Agent 平台知识文档的文件名与元数据。

        仅在回答 QA Agent 平台自身问题时调用。沙箱可用时读取沙箱内 ``index.yaml``
        （结果缓存 10 分钟），沙箱不可用时读取本地降级目录 ``docs/guides``；返回
        文件名、标题、摘要和标签，用于在全文检索前选择相关文档；与平台无关的任务不要调用。

        Returns:
            Markdown 表格格式的文档清单（文件名、标题、摘要、标签）。无文档或读取失败时返回提示。
        """
        if not get_sandbox_availability().persistent:
            return _doc_table(_read_local_docs(), _LOCAL_EMPTY_MESSAGE)
        try:
            docs = await self._get_index_docs()
        except Exception as exc:  # noqa: BLE001
            log_warning(f"list_platform_docs 读取 index.yaml 失败: {exc}")
            return _RETRIEVAL_UNAVAILABLE
        return _doc_table(
            docs,
            "平台知识库暂无文档（index.yaml 为空或读取失败）。"
            "【注意】未取得任何平台知识依据，禁止依据自身知识编造答案。",
        )

    async def search_platform_knowledge(
        self, run_context: RunContext, pattern: str, files: list[str] | None = None
    ) -> str:
        """用正则表达式搜索 QA Agent 平台知识文档全文。

        沙箱可用时用沙箱内 ripgrep 搜索，沙箱不可用时扫描本地 ``docs/guides``。
        仅用于平台功能、使用流程、数字员工接入和平台基建问答。具体任务执行、
        项目/团队知识库和通用技术问题不要调用。返回 ``file:line:content``，
        命中后使用 ``read_platform_doc`` 读取相关片段。

        Args:
            pattern: 正则表达式（ripgrep 语法）。例如 ``定时任务|周期执行`` 、
                ``cron``、``沙箱`` 等。可用 ``|`` 表示或、``()`` 分组等。
            files: 可选，限定搜索的文档文件名列表（仅文件名、不含目录，如
                ``["digital-worker-onboarding.md"]``）。为空时搜索全部文档；非空时
                只搜指定文件（含目录分隔/穿越符的非法文件名自动跳过，全部非法时返回提示）。

        Returns:
            命中行列表（每行 ``文件名:行号:命中内容``）；无命中、未安装 ripgrep 或出错时返回提示。
        """
        availability = get_sandbox_availability()
        if not pattern or not pattern.strip():
            return "请提供有效的正则表达式用于搜索。"

        # 文件名过滤在沙箱与本地降级两条路径上共用同一套校验，避免口径不一致
        names: list[str] | None = None
        if files:
            names = [f for f in files if _is_safe_filename(f)]
            if not names:
                return "指定的文件名均非法，请先用不传 files 的搜索确认可用文件名。"

        if not availability.persistent:
            return _search_local_knowledge(pattern, names)

        # 确定搜索目标：names 非空时限定为指定文件
        targets = (
            [f"{_QA_GUIDE_DOC_DIR}/{name}" for name in names]
            if names else [_QA_GUIDE_DOC_DIR]
        )

        cmd = _build_rg_command(pattern, targets)
        try:
            execution = await self._run_in_group_sandbox(cmd)
        except Exception as exc:  # noqa: BLE001
            log_warning(f"search_platform_knowledge 沙箱执行失败: {exc}")
            return _RETRIEVAL_UNAVAILABLE

        exit_code = execution.exit_code
        stdout = join_messages(execution.logs.stdout or [])
        stderr = join_messages(execution.logs.stderr or [])

        # 127 = 命令未找到：沙箱未安装 ripgrep，返回明确错误而非静默失败
        if exit_code == 127 or (
            stderr and "not found" in stderr.lower() and "rg" in stderr.lower()
        ):
            return (
                "知识库搜索依赖 ripgrep（rg），当前沙箱未安装，无法执行搜索。"
                "请在沙箱镜像中安装 ripgrep 后重试。"
            )
        # rg 退出码：0=有命中，1=无命中，2=错误（如非法正则）
        if exit_code == 2:
            return _limit_output(f"正则表达式非法或搜索出错：{stderr.strip() or '未知错误'}")
        if not stdout.strip():
            return (
                "未检索到匹配内容。请尝试更换或放宽正则表达式，"
                "或先用更通用的关键词定位文档。"
            )

        # 剥离知识目录绝对路径前缀为纯文件名，便于 LLM 在 read 时直接用
        return _format_matches([_strip_base_prefix(line) for line in stdout.splitlines()])

    async def read_platform_doc(
        self, run_context: RunContext, file: str, start: int, offset: int
    ) -> str:
        """读取指定平台知识文档的指定行范围，并附文档页面链接。

        仅在已通过 ``search_platform_knowledge`` 命中目标文档后调用，读取命中行
        附近的片段（建议 start 取命中行号前后、offset 取 10-30 行）。不要在没有
        search 命中结果的情况下凭空调用本工具。

        通过沙箱内 bash（awk）按行范围读取，沙箱不可用时读取本地降级目录
        ``docs/guides``；返回内容每行带行号前缀，便于与 search 结果对照。

        文档页面链接从 ``index.yaml`` 中该文档的 ``source`` 字段读取并附加；文档无
        ``source`` 时不附链接（不报错）。

        Args:
            file: 文档文件名（如 ``sandbox-guide.md``），仅文件名、不含目录，
                须为 search 结果中出现的文件名。
            start: 起始行号（1-based，与 search 输出的行号一致）。
            offset: 读取的行数，超过 200 行会自动截断。

        Returns:
            指定行范围内容（带行号前缀）+ 末尾 ``<doc_links>`` 链接块（有 source 时）。
            文件不存在、文件名非法或行号越界时返回提示。
        """
        if not _is_safe_filename(file):
            return _limit_output(
                f"文件名非法或不允许：{file}。仅支持 qa_agent_guide_doc/ 下的文档文件名。"
            )

        # 规范化参数：start 从 1 起，offset 限上限
        start = max(1, int(start))
        offset = max(1, min(int(offset), _MAX_READ_OFFSET))
        end = start + offset - 1

        if not get_sandbox_availability().persistent:
            return _read_local_doc(file, start, end)

        path = f"{_QA_GUIDE_DOC_DIR}/{file}"
        script = _build_read_script(path, start, end)
        try:
            execution = await self._run_in_group_sandbox(script)
        except Exception as exc:  # noqa: BLE001
            log_warning(f"read_platform_doc 沙箱执行失败: {exc}")
            return _RETRIEVAL_UNAVAILABLE

        stdout = join_messages(execution.logs.stdout or [])
        # awk 退出码非 0 视为读取异常
        if execution.exit_code not in (0, None):
            stderr = join_messages(execution.logs.stderr or [])
            return _limit_output(f"读取文档失败：{stderr.strip() or '未知错误'}")

        stripped = stdout.strip()
        if stripped == "__QA_DOC_MISSING__":
            return _limit_output(f"文档不存在：{file}。请确认文件名（来自 search 结果）。")
        if stripped.startswith("__QA_DOC_OUT_OF_RANGE__:"):
            total = stripped.split(":", 1)[1]
            return _limit_output(f"起始行号 {start} 超出文档总行数 {total}。")

        body = stdout
        if not body.strip():
            return _limit_output(f"文档 {file} 在指定行范围内无内容。")

        # 附文档页面链接（来自 index.yaml 的 source）
        return _with_doc_links(body, file, await self._lookup_source(file))
