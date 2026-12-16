# coding=utf-8
"""mailbox 的入站投递端点（单一端点，路径 ``/api/mailbox/envelopes``）。

职责边界：

- 校验（必填字段、信封类型、来源+content+payload 合计体积、内容安全扫描——扫描对象同样
  为合计文本）；
- 幂等入队（``message_id`` 是**唯一**幂等键，不设第二套键名或别名）；
- 入队成功**立即返回 202**，不阻塞发送方等待邮件被消费；
- ``message`` 信封声明 ``trigger_new_run``（缺省真）时，**脱离请求**做一次"空闲会话唤醒"
  判定（会话当前轮次已结束则以该邮件渲染文本为输入自动起一轮 run，见
  ``agent_mailbox.wakeup``）。判定与启动都不进入响应时延，失败也不改变 202 与 ``action``
  的结论；未注入 orchestrator（例如只用扫描器构造路由的单测）时不做唤醒。

**投递成功只表示"已入队"，不等于"已进入模型上下文"**——进入上下文只发生在 Agent 侧的
安全点。端点不涉及投递方身份或信任信息的声明与校验：不要求此类字段，也不依据它改变
入队语义（调用方可达性由部署环境保证）。

失败语义遵循"写侧失败返回、绝不假成功"：校验失败 4xx、超长 413、满额 429、
扫描失败/存储不可用 503，均不写入 mailbox。

=== 202 响应契约 ===

``status`` 只表示"请求已被处理"；**投递是否生效、是否要重投，一律以 ``action`` 为准**
（``action == "accepted"`` 即成功）：

| 字段 | 含义 |
|---|---|
| ``status`` | 固定 ``accepted``：请求已被受理处理（不是"投递已生效"） |
| ``message_id`` | 结果所指向记录的键；未新建时是**已存在/被合并到**的那条记录的键 |
| ``envelope_type`` / ``session_id`` | 结果所指向记录的真值（未新建时取库里那条，用于识别撞键） |
| ``created`` | **事实**：本次是否新建了一条记录。MUST NOT 当作"是否被接收" |
| ``reason`` | ``created=false`` 的原因：``duplicate_key`` / ``session_merged``；否则 null |
| ``state`` | 结果所指向记录的状态：``pending`` / ``claimed`` / ``processed`` |
| ``payload_matches`` | 仅在 ``reason=duplicate_key`` 时有意义：本次载荷与库中记录是否等价（``steer`` 不存正文，恒 true） |
| ``action`` | 投递方要执行的动作：``accepted`` / ``retry`` / ``resend_new_key`` / ``key_conflict`` |

映射规则与理由集中在 :func:`agent_mailbox.schema.resolve_ingest_action`（契约层纯函数，
可按表驱动方式测试）。调用方遇未知 ``action`` 取值时 MUST 保守处理（不重投 + 告警）。
本端点在**网络层**未被受理时（超时、5xx）仍由调用方用**同一个 ``message_id``** 重试，
该层幂等由 ``message_id`` 保证，与本响应的 ``action`` 无关。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any
from uuid import uuid4

from agno.utils.log import log_debug, log_warning
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict

from agent_mailbox import store, wakeup
from agent_mailbox.schema import (
    DEFAULT_MAILBOX_SOURCE,
    STEER_MAILBOX_SOURCE,
    EnvelopeType,
    MailboxEnvelope,
    max_content_bytes,
    session_quota,
)
from utils.content_guardrail import scan_content

# mailbox 入站投递的唯一边界路径（本能力的规范路径）。
INGEST_PATH = "/api/mailbox/envelopes"

# 唤醒触发后台任务的强引用集合（任务结束即丢弃）。
_WAKEUP_TRIGGER_TASKS: set[Any] = set()


class MailboxIngestRequest(BaseModel):
    """入站投递报文。

    ``extra="allow"``：投递方可能携带各种业务字段（含身份/信任类字段），这些字段
    一律**被忽略**——既不影响入队语义，也不参与任何判断。投递方身份不在本能力契约内。

    Attributes:
        message_id: 幂等键（唯一键名）。同一封邮件重投必须复用同一个值；缺失时由服务端
            生成（此时不保证幂等）。
        session_id: 投递目标会话。
        envelope_type: ``steer`` 或 ``message``。
        content: ``message`` 必填；``steer`` 不携带正文（即使携带也会被丢弃）。
        payload: 结构化附加信息（如 ``job_id``、产物引用）。
        source: 来源标注（自由字符串，**不限制取值**），缺省 ``async_task_callback``。
            它决定注入时选用哪个语义模板；与信封类型绑定的取值只有一个——
            ``steer``：``envelope_type=steer`` 时该字段被忽略（来源一律置为 ``steer``），
            ``envelope_type=message`` 时该取值被拒绝（``4xx``）。
        trigger_new_run: 空闲会话唤醒资格，缺省 ``True``，**仅对 ``message`` 有意义**：
            ``envelope_type=message`` 且该值为真时，若目标会话当前轮次已结束，系统会以该
            邮件的渲染文本为输入自动触发新一轮 run（见 ``agent_mailbox.wakeup``）。
            ``envelope_type=steer`` 时该字段被忽略（信封模型会把它强制为 ``False``）。
    """

    model_config = ConfigDict(extra="allow")

    message_id: str | None = None
    session_id: str | None = None
    envelope_type: str | None = None
    content: str | None = None
    payload: dict[str, Any] | None = None
    source: str | None = None
    trigger_new_run: bool | None = None


def _resolve_idempotency_key(body: MailboxIngestRequest) -> tuple[str, bool]:
    """解析幂等键。

    Returns:
        tuple[str, bool]: ``(message_id, 是否为服务端生成)``。调用方未提供时由服务端生成，
        并在日志中标注"此时不保证幂等"——重复投递会各生成一个键、各落一条邮件。
    """
    if body.message_id and str(body.message_id).strip():
        return str(body.message_id).strip(), False
    return uuid4().hex, True


def _combined_text(envelope: MailboxEnvelope) -> str | None:
    """信封中会占用存储（并因此接受体积上限与安全扫描）的全部文本。

    口径是 ``source`` + ``content`` + ``payload`` 的合计，与字段是否参与注入渲染无关：

    - ``payload`` 是结构化附加信息，不参与渲染但会落库；
    - ``source`` 只用于选择注入模板，同样是库表列；
    - 二者若不计入，就等于给"不参与渲染的字段"开了一条**无上限、免扫描**的旁路，
      外部数据入库前一律过扫描是保守且更易审计的口径。

    序列化失败时回退 ``str()``，保证对象总能计量。

    Args:
        envelope: 已构造的信封（steer 的 content 为 None，只剩来源与 payload）。

    Returns:
        str: 合计文本；三部分全为空时返回 None。
    """
    parts: list[str] = []
    if envelope.source:
        parts.append(envelope.source)
    if envelope.content:
        parts.append(envelope.content)
    if envelope.payload:
        try:
            parts.append(json.dumps(envelope.payload, ensure_ascii=False, sort_keys=True))
        except (TypeError, ValueError):
            parts.append(str(envelope.payload))
    text = "\n".join(parts)
    return text or None


def _resolve_envelope(body: MailboxIngestRequest) -> MailboxEnvelope:
    """校验报文并构造信封；校验失败抛 :class:`fastapi.HTTPException`。"""
    session_id = (body.session_id or "").strip()
    if not session_id:
        raise HTTPException(status_code=400, detail="session_id is required")

    raw_type = (body.envelope_type or "").strip()
    if raw_type not in {item.value for item in EnvelopeType}:
        raise HTTPException(
            status_code=400,
            detail="envelope_type must be one of: steer, message",
        )
    envelope_type = EnvelopeType(raw_type)

    content: str | None = None
    if envelope_type is EnvelopeType.message:
        if not (body.content or "").strip():
            raise HTTPException(
                status_code=400, detail="content is required for message envelope"
            )
        content = body.content
    # steer 信封只承载"存在待处理用户干预"这一事实，绝不落正文（正文事实源在 QA 后端）。
    elif body.content:
        log_debug("agent mailbox: dropping content of steer envelope")

    # 来源是自由字符串：不做取值白名单校验，缺省取 DEFAULT_MAILBOX_SOURCE。
    # 两处与信封类型绑定的判定：
    # - steer 信封：来源由信封模型强制为 "steer"（见 MailboxEnvelope._force_steer_source），
    #   此处只记录"声明值被忽略"这一事实；
    # - message 信封：来源 "steer" 是保留取值，**拒绝**而不是静默改写——该取值会让邮件
    #   套上"用户干预"语义，若归一成别的来源，投递方声明的值与库中记录不一致，难以排查。
    source = (body.source or "").strip() or DEFAULT_MAILBOX_SOURCE
    if envelope_type is EnvelopeType.steer:
        if source != STEER_MAILBOX_SOURCE:
            log_debug(
                "agent mailbox: steer envelope forces source to "
                f"'{STEER_MAILBOX_SOURCE}' (declared source ignored)"
            )
    elif source == STEER_MAILBOX_SOURCE:
        raise HTTPException(
            status_code=400,
            detail=f"source '{STEER_MAILBOX_SOURCE}' is reserved for steer envelope",
        )

    message_id, generated = _resolve_idempotency_key(body)
    if generated:
        log_debug("agent mailbox: message_id missing, generated one (not idempotent)")

    # 唤醒资格只对 message 有意义：steer 报文中声明该字段时忽略并记日志（不像保留来源那样
    # 4xx 拒绝——它不改变任何已声明语义，拒绝只会让既有投递方在升级后突然收到 4xx）。
    # 兜底赋值给 steer 信封的 False 由信封模型的不变量保证（见 MailboxEnvelope 的校验）。
    trigger_new_run = True if body.trigger_new_run is None else bool(body.trigger_new_run)
    if envelope_type is EnvelopeType.steer and body.trigger_new_run:
        log_debug(
            "agent mailbox: steer envelope ignores trigger_new_run "
            "(forced to false)"
        )

    # urgency 不开放给入站投递方声明：入站邮件一律取信封默认值 normal（紧急度若要参与
    # 策略，应由服务端按业务规则判定，而不是由外部调用方自报）。
    envelope = MailboxEnvelope(
        message_id=message_id,
        envelope_type=envelope_type,
        session_id=session_id,
        source=source,
        content=content,
        payload=body.payload,
        trigger_new_run=trigger_new_run,
    )

    # 体积上限按 source + content + payload 序列化后的**合计**字节数校验（含 steer 的
    # payload，它不参与渲染但占用存储）。合计口径天然满足 DB 侧仅针对 content 列的
    # CHECK 约束（合计 ≤ 上限 ⇒ content ≤ 上限）。
    combined = _combined_text(envelope)
    if combined is not None:
        size = len(combined.encode("utf-8"))
        limit = max_content_bytes()
        if size > limit:
            raise HTTPException(
                status_code=413,
                detail=(
                    f"envelope too large: {size} bytes (source+content+payload) "
                    f"> limit {limit} bytes"
                ),
            )
    return envelope


async def _scan_or_reject(scanner: Any, content: str) -> None:
    """对投递内容做安全扫描；未扫描成功一律拒绝（返回 503 让发送方重试）。"""
    try:
        scan = await scanner(content)
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        log_warning(f"agent mailbox: content safety scan failed: {exc}")
        raise HTTPException(
            status_code=503, detail="Content safety scan is unavailable"
        ) from exc
    if not isinstance(scan, dict) or not isinstance(scan.get("safe"), bool):
        log_warning("agent mailbox: content safety scan returned an invalid result")
        raise HTTPException(status_code=503, detail="Content safety scan is unavailable")
    if not scan["safe"]:
        log_warning(f"agent mailbox: content rejected issues={scan.get('issues', [])}")
        raise HTTPException(
            status_code=400, detail="Content failed content safety scan"
        )


def _schedule_wakeup(orchestrator: Any, session_id: str) -> None:
    """把"空闲会话唤醒"放到脱离请求的后台任务里执行（fire-and-forget）。

    为什么脱离请求：投递契约是"入队即成功、立即 202"，唤醒判定与新 run 的启动都不应计入
    响应时延；唤醒失败也 MUST NOT 改变投递结论——邮件已在库中，仍可由后续路径（该会话的
    下一次 run 的 T0 drain、run 收尾检查或下一次投递）消费。

    任务引用记入模块级集合并在结束时丢弃，避免被 GC 提前回收（与 agno background
    producer 的既有取向一致）。

    Args:
        orchestrator: 编排 workflow 实例（唤醒以它为宿主：取会话读写入口、`deep_copy()`
            出执行入口副本）。
        session_id: 目标会话标识。
    """
    try:
        task = asyncio.create_task(
            _arun_wakeup_trigger(orchestrator, session_id),
            name=f"mailbox-wakeup-trigger-{session_id}",
        )
    except RuntimeError as exc:  # 无运行中的事件循环（如被同步调用）
        log_warning(f"agent mailbox: wakeup scheduling skipped for {session_id}: {exc}")
        return
    _WAKEUP_TRIGGER_TASKS.add(task)
    task.add_done_callback(_WAKEUP_TRIGGER_TASKS.discard)


async def _arun_wakeup_trigger(orchestrator: Any, session_id: str) -> None:
    """执行唤醒判定并把任何异常遏制在后台任务内（绝不影响投递响应）。"""
    try:
        await wakeup.trigger_from_ingest(orchestrator, session_id)
    except Exception as exc:  # noqa: BLE001 - 后台任务的异常必须就地吞掉
        log_warning(
            f"agent mailbox: wakeup trigger failed for {session_id}: {exc}"
        )


def get_agent_mailbox_router(scanner: Any = None, *, orchestrator: Any = None) -> APIRouter:
    """构造 mailbox 入站路由器（单一端点）。

    Args:
        scanner: 内容安全扫描器（可 await 的 ``scan_content``）。传入可调用对象时优先
            使用，缺省用 ``utils.content_guardrail.scan_content``。
        orchestrator: **空闲会话唤醒的宿主**：``message`` 且声明 ``trigger_new_run`` 时，
            入队后脱离请求调用 ``agent_mailbox.wakeup.trigger_from_ingest``（见
            ``_schedule_wakeup``）。为 None 时不做任何唤醒（行为与引入本能力前一致）。

    Returns:
        APIRouter: 已注册 ``POST /api/mailbox/envelopes`` 的路由器；
        只接受 POST，其他方法由 FastAPI 返回 405。
    """
    resolved_scanner = scanner if callable(scanner) else scan_content

    router = APIRouter(tags=["Internal"])

    async def _ingest(body: MailboxIngestRequest) -> dict[str, Any]:
        """收下一条投递：校验 → 扫描 → 幂等入队 → 立即 202。"""
        if not store.is_available():
            raise HTTPException(
                status_code=503, detail="Agent mailbox store is unavailable"
            )
        envelope = _resolve_envelope(body)
        # 安全扫描对象同样是 source+content+payload 合计文本（口径与体积上限一致：
        # payload / 来源虽不参与渲染，但会落库，不扫等于留下免扫描的旁路）。
        # steer 的合计文本当前不参与注入渲染，不扫。
        if envelope.envelope_type is EnvelopeType.message:
            scan_text = _combined_text(envelope)
            if scan_text is not None:
                await _scan_or_reject(resolved_scanner, scan_text)

        try:
            result = await store.enqueue(envelope)
        except store.MailboxContentTooLargeError as exc:
            raise HTTPException(status_code=413, detail=str(exc)) from exc
        except store.MailboxQuotaExceededError as exc:
            raise HTTPException(
                status_code=429,
                detail=f"mailbox quota exceeded: {exc}; limit={session_quota()}",
            ) from exc
        except store.MailboxUnavailableError as exc:
            raise HTTPException(
                status_code=503, detail="Agent mailbox store is unavailable"
            ) from exc
        except Exception as exc:  # noqa: BLE001
            log_warning(f"agent mailbox: enqueue failed: {exc}")
            raise HTTPException(
                status_code=503, detail="Agent mailbox enqueue failed"
            ) from exc

        # 空闲会话唤醒：message 且声明开启、且注入了 orchestrator 时，脱离请求做一次判定
        # （入站触发入口）。判定与启动都不进入响应时延，失败也不改变上面的投递结论
        # （见 _schedule_wakeup）。
        if (
            orchestrator is not None
            and envelope.envelope_type is EnvelopeType.message
            and envelope.trigger_new_run
        ):
            _schedule_wakeup(orchestrator, result.session_id)

        return {
            "status": "accepted",
            "message_id": result.message_id,
            "envelope_type": result.envelope_type.value,
            "session_id": result.session_id,
            "created": result.created,
            "reason": result.reason.value if result.reason is not None else None,
            "state": result.state.value,
            "payload_matches": result.payload_matches,
            "action": result.action.value,
        }

    router.add_api_route(
        INGEST_PATH,
        _ingest,
        methods=["POST"],
        status_code=202,
        summary="Accept a mailbox envelope",
        description=(
            "校验后幂等入队并立即返回 202。投递成功仅表示已入队，"
            "不等于已进入模型上下文；投递方以响应中的 action 决定下一步动作"
            "（accepted 即视为成功，其余需重试或换新 message_id 重投）。"
        ),
    )
    return router
