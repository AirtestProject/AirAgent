# coding=utf-8
"""子 Agent 专用工具集。

当前包含多模态子 Agent 调用工具：
  - ``call_multimodal_subagent``: 主 Agent 阻塞调用多模态子 Agent（vlm_model），
    以流式运行并把子 Agent 运行事件透传给请求方，返回最终纯文本分析结果。

设计考量：
  - 独立于 TaskToolkit 单独成模块，避免把"单次子 Agent 调用"混入"计划编排"职责。
  - 工具为 async-generator，运行时子 Agent 事件逐条 yield 透传，主 Agent 阻塞
    直到子 Agent 结束（复用 task_execute_tool 的流式透传模式）。
  - 记账复用 ``loop_agent`` scope、``agent_id="multimodal_sub_agent"`` 区分，
    参照 ``session_summary._record_title_agent_metrics`` 直接落库。
"""

from __future__ import annotations

from typing import Any, AsyncIterator

import httpx

from agno.exceptions import RunCancelledException
from agno.media import Image
from agno.run import RunContext
from agno.run.agent import RunOutput
from agno.tools.toolkit import Toolkit
from agno.utils.log import log_error, log_warning

from agents.multimodal_sub_agent import build_multimodal_sub_agent
from digital_worker.ids import rewrite_run_id
from settings import get_settings
from utils.cancel_registry import get_cancel_registry
from utils.chat_images import resolve_user_image_uris

# 单张图片预取大小上限（字节）。超过视为超大附件，避免大图拖垮请求 / 拉爆 token。
# 可通过环境变量 MULTIMODAL_MAX_IMAGE_BYTES 覆盖（生产环境按需要调整）。
MAX_IMAGE_BYTES = get_settings().multimodal.max_image_bytes
# 预取图片的 HTTP 超时（秒）。
_IMAGE_FETCH_TIMEOUT = get_settings().multimodal.image_fetch_timeout
# 并发预取图片的最大连接数。
_IMAGE_FETCH_MAX_CONNECTIONS = 8


def _looks_like_image(content: bytes, content_type: str) -> bool:
    """按 content-type 与魔数双重判断字节是否为合法图片。

    仅靠 content-type 可能被伪造（如文本被标成 image/png），仅靠魔数无法覆盖
    所有格式，故两者结合：content-type 缺失/泛化时用魔数兜底，魔数不认识时
    信任 content-type。对 HTML 错误页、纯文本等明显非图片内容能可靠拦截。

    Args:
        content: 已下载的字节。
        content_type: 响应头 content-type（可能为空）。

    Returns:
        bool: 判定为图片时返回 True。
    """
    ctype = (content_type or "").lower()
    if ctype.startswith("image/"):
        # 明确的图片 content-type，信任之（webp 等魔数不在白名单也能放行）。
        return True
    head = content[:16]
    magic_signatures = (
        b"\x89PNG\r\n\x1a\n",  # PNG
        b"\xff\xd8\xff",  # JPEG
        b"GIF87a",
        b"GIF89a",
        b"BM",  # BMP
        b"RIFF",  # WEBP (RIFF....WEBP)
    )
    if head.startswith(magic_signatures):
        return True
    return False


def _extract_workflow_run_id(run_context: RunContext | None) -> str | None:
    """从 run_context 中读取顶层工作流 run_id。

    OrchestrationWorkflow 在 ``_prepare_loop_agent_input`` 阶段把自身 run_id
    写入 ``session_state["_workflow_run_id"]``；session_state 中没有该键时回退到
    ``_parent_run_id``，覆盖旧 DAG 执行器直接调用本工具的路径。

    Args:
        run_context: agno 运行上下文。

    Returns:
        str: 顶层工作流 run_id；无法获取时返回 None。
    """
    if run_context is None:
        return None
    workflow_run_id = getattr(run_context, "workflow_run_id", None)
    if isinstance(workflow_run_id, str) and workflow_run_id:
        return workflow_run_id
    if run_context.session_state is None:
        return None
    return run_context.session_state.get(
        "_workflow_run_id"
    ) or run_context.session_state.get("_parent_run_id")


class SubagentTools(Toolkit):
    """子 Agent 调用工具集，供主 Agent（LoopOrchestrationAgent）挂载。"""

    def __init__(self) -> None:
        """初始化工具集并注册工具。"""
        super().__init__(
            name="SubagentTools",
            async_tools=[
                (self.call_multimodal_subagent, "call_multimodal_subagent"),
            ],
            instructions=(
                "涉及识图、图片内容理解、OCR 或基于图片回答时，直接调用 `call_multimodal_subagent`，"
                "只在 `image_indexes` 中传本轮 `<user_images>` 段列出的图片序号（可传多个），"
                "并在 `instruction` 中说明具体问题。不要传图片 URL，不要猜测图片内容或当作普通文本任务。"
                "该段不存在说明本轮没有可分析的图片，不要调用该工具，直接告知用户需要先上传图片附件。"
            ),
            add_instructions=True,
        )

    async def _fetch_images(
        self, uris: list[str]
    ) -> tuple[list[Image], list[dict[str, str]]]:
        """预取并校验图片，返回可用的 Image 列表与失败的详情。

        异常防护：
          - 下载失败（网络/404/超时）：记录具体 uri 与原因；
          - 非图片内容（content-type 非 image/ 且魔数不匹配）：记录"不是合法图片"；
          - 超大附件（超过 ``MAX_IMAGE_BYTES``）：记录"超过大小上限"，不拉取到内存。

        Args:
            uris: 待校验的图片 uri 列表。

        Returns:
            tuple[list[Image], list[dict]]:
              - 第一个元素：校验通过的图片（以 bytes 传入，避免二次拉取/鉴权问题）；
              - 第二个元素：失败项列表，每项含 ``uri`` / ``name`` / ``reason``。
        """
        images: list[Image] = []
        failures: list[dict[str, str]] = []

        timeout = httpx.Timeout(_IMAGE_FETCH_TIMEOUT)
        async with httpx.AsyncClient(
            timeout=timeout,
            limits=httpx.Limits(
                max_connections=_IMAGE_FETCH_MAX_CONNECTIONS,
                max_keepalive_connections=_IMAGE_FETCH_MAX_CONNECTIONS,
            ),
            follow_redirects=True,
        ) as client:
            for uri in uris:
                try:
                    async with client.stream("GET", uri) as resp:
                        if resp.status_code >= 400:
                            failures.append(
                                {
                                    "uri": uri,
                                    "name": "",
                                    "reason": f"下载失败（HTTP {resp.status_code}）",
                                }
                            )
                            continue
                        resp.raise_for_status()
                        length = resp.headers.get("content-length")
                        try:
                            size = int(length) if length else 0
                        except (TypeError, ValueError):
                            size = 0
                        content_type = resp.headers.get("content-type", "")
                        body = bytearray()
                        # 响应头仅用于提前拒绝超大文件，读取时仍按实际大小限制。
                        if size <= MAX_IMAGE_BYTES:
                            async for chunk in resp.aiter_bytes(chunk_size=64 * 1024):
                                size = len(body) + len(chunk)
                                if size > MAX_IMAGE_BYTES:
                                    break
                                body.extend(chunk)
                except Exception as exc:  # noqa: BLE001
                    failures.append(
                        {"uri": uri, "name": "", "reason": f"无法访问（{type(exc).__name__}）"}
                    )
                    continue
                if size > MAX_IMAGE_BYTES:
                    failures.append(
                        {
                            "uri": uri,
                            "name": "",
                            "reason": (
                                f"超过大小上限（{size} 字节 > {MAX_IMAGE_BYTES} 字节），"
                                "请压缩后重试"
                            ),
                        }
                    )
                    continue

                if not body:
                    failures.append({"uri": uri, "name": "", "reason": "内容为空"})
                    continue
                if not _looks_like_image(body, content_type):
                    failures.append(
                        {"uri": uri, "name": "", "reason": "不是合法的图片文件"}
                    )
                    continue
                images.append(Image(content=bytes(body)))

        return images, failures

    async def call_multimodal_subagent(
        self,
        image_indexes: list[int],
        instruction: str,
        run_context: RunContext | None = None,
    ) -> AsyncIterator[Any]:
        """调用多模态子 Agent 识别图片，阻塞等待结果并流式透传事件。

        主 Agent 在用户输入包含图片、需要理解图片内容时调用本工具。子 Agent
        使用 ``vlm_model``，以流式运行，其运行事件（含流式内容与模型请求事件）
        会带 ``multimodal`` 前缀透传给请求方；工具阻塞直到子 Agent 结束。

        图片 URL 不接受模型传入、只按序号从会话态取（见 ``utils/chat_images``）：
        签名链接很长，模型复述时抄错一个字符就会下载 403。

        结果传递契约（避免重复进入主 Agent 上下文）：子 Agent 的最终内容只经
        流式 ``RunContentEvent`` 透传——agno 会把事件内容捕获进 tool result 给
        主 LLM。本工具自身**不再** yield 最终内容字符串，也不透传末尾 RunOutput
        （否则 ``str(RunOutput)`` 与内容字符串会与流式内容重复进入上下文）。
        仅在异常/取消/无结果/图片部分失败时 yield 状态提示文本。

        Args:
            image_indexes: 本轮图片序号列表（从 1 开始，对应 ``<user_images>`` 段的编号）。
            instruction: 本次识图的具体问题或要求；无问题时可用通用描述。
            run_context: agno 运行上下文（框架自动注入）。

        Yields:
            RunOutputEvent: 子 Agent 的流式运行事件（已加 multimodal 前缀）；
            str: 参数校验失败、异常、取消、无结果或图片部分失败时的状态提示文本。
        """
        # 参数校验：URL 一律来自会话态，模型只给序号。
        available_uris = resolve_user_image_uris(getattr(run_context, "session_state", None))
        if not available_uris:
            yield "[参数校验失败] 本轮没有可分析的图片附件，未调用多模态子 Agent。"
            return
        if not instruction or not instruction.strip():
            yield "[参数校验失败] `instruction` 不能为空，请说明要识别的具体问题。"
            return

        # 序号越界/重复/非法只忽略对应项，避免一个坏序号让整次调用失败。
        clean_uris: list[str] = []
        for index in image_indexes or []:
            if not isinstance(index, int) or not 1 <= index <= len(available_uris):
                continue
            uri = available_uris[index - 1]
            if uri not in clean_uris:
                clean_uris.append(uri)
        if not clean_uris:
            yield (
                "[参数校验失败] `image_indexes` 无效：本轮共 "
                f"{len(available_uris)} 张图片，序号取值范围 1-{len(available_uris)}。"
            )
            return

        sub_agent = build_multimodal_sub_agent()
        workflow_run_id = _extract_workflow_run_id(run_context)

        # 预取并校验图片：拦截非图片、超大、不可访问的附件，并给出具体原因。
        images, failures = await self._fetch_images(clean_uris)
        if failures:
            detail = "; ".join(
                f"{f['uri']}（{f['reason']}）" for f in failures
            )
            if not images:
                yield (
                    "[执行失败] 提供的图片均无法使用，未调用多模态子 Agent。\n"
                    f"失败明细：{detail}\n"
                    "请确认图片附件可正常访问、格式合法且未超过大小上限。"
                )
                return
            # 部分失败：记录但继续处理可用的图片，结果末尾附加提示。
            log_warning(
                "call_multimodal_subagent 部分图片校验失败: %s", detail
            )

        # 子 Agent 终态事件不透传给前端（避免被误读为主 Agent 完成），仅用于内部收尾。
        _TERMINAL_EVENT_NAMES = {
            "RunCompleted",
            "RunError",
            "RunCancelled",
            "TeamRunCompleted",
            "TeamRunError",
            "TeamRunCancelled",
        }

        final_output: RunOutput | None = None
        # 主 Agent 取消时级联取消本地子 Agent：把子 Agent 的 run_id 登记到
        # cancel_registry（parent=主 Agent run_id），父级 /cancel 时 cascade_cancel
        # 会 acancel_run 子 Agent，使其内部 araise_if_cancelled 抛出
        # RunCancelledException 干净终止。RunStarted 事件携带子 Agent run_id，
        # 捕获到后即登记；register_child 内部有 cancel-before-start 检查。
        cancel_registry = get_cancel_registry()
        parent_run_id = getattr(run_context, "run_id", None)
        registered_sub_run_id: str | None = None
        try:
            async for event in sub_agent.arun(
                instruction,
                images=images,
                session_id=getattr(run_context, "session_id", None),
                stream=True,
                stream_events=True,
                # 必须显式开启：否则事件流末尾不会 yield 最终 RunOutput，
                # final_output 恒为 None，导致记账落库与结果返回都失效。
                yield_run_output=True,
            ):
                # 事件透传：加 multimodal 步骤前缀，便于前端与主 Agent 事件区分。
                # ``rewrite_run_id`` 就地改写 ``event.run_id`` 并返回原始 run_id。
                # 级联取消必须登记子 Agent 的真实 run_id（agno 的 ``acancel_run``
                # 按内部 run_id 索引），因此登记时使用返回值，不能用改写后的值，
                # 否则父级 /cancel 级联不到子 Agent。
                original_run_id = rewrite_run_id(event, "multimodal", workflow_run_id)
                if isinstance(event, RunOutput):
                    final_output = event
                    continue
                event_name = getattr(event, "event", "")
                # 首个 RunStarted 事件捕获子 Agent 实际 run_id 并登记级联取消。
                if (
                    registered_sub_run_id is None
                    and event_name == "RunStarted"
                ):
                    registered_sub_run_id = original_run_id
                    await cancel_registry.register_child(
                        parent_run_id, registered_sub_run_id
                    )
                if event_name in _TERMINAL_EVENT_NAMES:
                    continue
                yield event
        except RunCancelledException:
            # 主 Agent 取消级联到子 Agent：不当作失败，直接透传取消语义，
            # 由主 Agent loop 感知并进入 cancelled 状态。
            log_warning(
                "call_multimodal_subagent 收到取消信号（父 run=%s 子 run=%s）",
                parent_run_id,
                registered_sub_run_id,
            )
            yield "\n\n[已取消] 多模态子 Agent 运行被取消。"
            return
        except Exception as exc:  # noqa: BLE001
            log_error("call_multimodal_subagent 执行异常: error=%s", exc)
            yield f"\n\n[执行失败] 多模态子 Agent 异常: {exc}"
            return
        finally:
            # 子 Agent 进入终态后立即解除级联登记，避免 cancel_registry 残留。
            await cancel_registry.unregister_child(
                parent_run_id, registered_sub_run_id
            )

        content = getattr(final_output, "content", None) if final_output is not None else None
        if content is None or str(content).strip() == "":
            yield "\n\n[无结果] 多模态子 Agent 未返回有效内容。"
            return

        if failures:
            detail = "; ".join(
                f"{f['uri']}（{f['reason']}）" for f in failures
            )
            yield f"\n\n[提示] 以下图片未参与本次分析：{detail}"
