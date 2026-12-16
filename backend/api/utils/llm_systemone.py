"""SystemOne（TypeSafe 统计分类器）LLM 接口客户端。

与 ``api/utils/openai_compatible.py``（OpenAI 兼容 chat 客户端）不是同一套协议：无流式、请求体是
``{state, model, questions}``、响应是 ``answers.<qid>``，故不能复用 ``OpenAIClient``。

契约：
- 端点 ``POST {LLM_SYSTEMONE_BASE_URL}``
- 鉴权 ``Bearer <app_id>.<app_key>``
- 模型走别名（``LLM_SYSTEMONE_MODEL``）；⚠️ 传版本号会 400
- 三原语：``noul``（是非概率）/ ``choice``（≤255 选项）/ ``score``（≤10 档）
- 无流式；计费只算 input

用法::

    from api.utils.llm_systemone import ask, choice_question

    result = ask(
        dialog=[{"role": "user", "content": "记住这个"}],
        questions={"intent": choice_question(
            "判断用户意图", {"memory_command": "明确命令", "task": "下达任务"})},
    )
    answer = result.answers["intent"]
    answer.choice, answer.confidence, answer.probabilities

同步实现，从 webhook / 线程 / 定时任务发起均可；在 async 上下文里用 ``sync_to_async``
包一层，不要就地阻塞事件循环。失败一律抛 ``SystemOneError`` 的子类（见该类文档）。
"""
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import httpx
from django.conf import settings

logger = logging.getLogger(__name__)

__all__ = [
    "SystemOneError",
    "SystemOneUnavailable",
    "SystemOneResponseError",
    "Answer",
    "SystemOneResult",
    "QUESTION_NOUL",
    "QUESTION_CHOICE",
    "QUESTION_SCORE",
    "MAX_CHOICES",
    "MAX_SCORE_LEVELS",
    "choice_question",
    "noul_question",
    "ask",
]

QUESTION_NOUL = "noul"
QUESTION_CHOICE = "choice"
QUESTION_SCORE = "score"

MAX_CHOICES = 255        # choice 型选项上限
MAX_SCORE_LEVELS = 10    # score 型档位上限

# 本地 proxy 不校验 key，给个占位值避免空请求头（同 bots/llm.py::_client）。
_PLACEHOLDER_API_KEY = "sk-no-auth-required"
_SNIPPET_LIMIT = 300


class SystemOneError(Exception):
    """调用失败基类。调用方捕本类即可，子类之分只用于日志级别。"""


class SystemOneUnavailable(SystemOneError):
    """暂时不可用：超时 / 连接失败 / 429 / 5xx。可重试或降级到其他实现。"""


class SystemOneResponseError(SystemOneError):
    """要人排查：4xx（如 403 权限未开、model 传了版本号）、URL 配错、重定向、响应不合契约。"""


@dataclass
class Answer:
    """单个 question 的回答。

    ``choice`` / ``confidence`` / ``probabilities`` 是 choice 型的字段；noul / score 型
    的字段名尚未确认，用 ``raw``。
    """
    question_id: str
    choice: Optional[str] = None
    confidence: Optional[float] = None
    probabilities: Dict[str, float] = field(default_factory=dict)
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass
class SystemOneResult:
    """一次请求的完整回执。"""
    answers: Dict[str, Answer] = field(default_factory=dict)
    model: Optional[str] = None          # 服务端回的真实版本号，非请求别名
    input_tokens: Optional[int] = None
    cost_cny: Optional[float] = None
    latency_s: float = 0.0               # 仅 HTTP 往返，不含解析
    raw: Dict[str, Any] = field(default_factory=dict)


def choice_question(instructions: str, criteria: Dict[str, str]) -> Dict[str, Any]:
    """构造 ``choice`` 型问题。

    Args:
        instructions: 判别说明。
        criteria: ``{选项名: 说明}``，保序。选项名即 ``Answer.choice`` 的取值。

    Raises:
        ValueError: 选项为空或超过 ``MAX_CHOICES``（本地先拦，省一次 400 往返）。
    """
    if not criteria:
        raise ValueError("choice 型问题至少需要 1 个选项")
    if len(criteria) > MAX_CHOICES:
        raise ValueError(f"choice 型选项上限 {MAX_CHOICES}，收到 {len(criteria)} 个")
    return {"type": QUESTION_CHOICE, "instructions": instructions, "criteria": dict(criteria)}


def noul_question(instructions: str) -> Dict[str, Any]:
    """构造 ``noul`` 型问题（是非概率）。概率从 ``Answer.raw`` 取。"""
    return {"type": QUESTION_NOUL, "instructions": instructions}


# score 型没有构造器：档位如何声明尚未确认，直接传原始 dict 给 ask()，别凭猜构造签名。


def ask(
    *,
    questions: Dict[str, Dict[str, Any]],
    dialog: Optional[List[Dict[str, str]]] = None,
    state: Optional[Dict[str, Any]] = None,
    model: Optional[str] = None,
    timeout: Optional[float] = None,
    base_url: Optional[str] = None,
    api_key: Optional[str] = None,
    client: Optional[httpx.Client] = None,
) -> SystemOneResult:
    """发一次 SystemOne 请求，返回解析后的答案。

    Args:
        questions: ``{qid: question}``，question 用 ``choice_question`` / ``noul_question``
            构造；score 型直接传原始 dict。
        dialog: ``[{"role": "user"|"assistant", "content": "..."}]``，会包成
            ``state={"dialog": dialog}``。
        state: 直接传完整 state；与 ``dialog`` 同时给时以本参数为准。
        model: 默认 ``settings.LLM_SYSTEMONE_MODEL``。传版本号而非别名会 400。
        timeout: 默认 ``settings.LLM_SYSTEMONE_TIMEOUT``。
        base_url / api_key: 默认取 ``LLM_SYSTEMONE_*`` 配置；key 为空时用占位值（不校验
            key 的本地 proxy）。
        client: 复用外部 ``httpx.Client`` 以共享连接池。

    Returns:
        SystemOneResult

    Raises:
        ValueError: questions 为空、或 question 缺 ``type`` / ``instructions``。
        SystemOneUnavailable: 超时 / 连接失败 / 429 / 5xx。
        SystemOneResponseError: 4xx、URL 配错、重定向、响应不合契约或缺所请求的 qid。
    """
    if not questions:
        raise ValueError("questions 不能为空")
    for qid, question in questions.items():
        if not isinstance(question, dict) or "type" not in question:
            raise ValueError(f"question {qid!r} 缺 type 字段")
        if not question.get("instructions"):
            raise ValueError(f"question {qid!r} 缺 instructions")

    if state is None:
        state = {"dialog": list(dialog or [])}
    elif dialog:
        logger.warning("llm_systemone.ask(): 同时传了 state 与 dialog，按 state 处理并忽略 dialog")

    resolved_url, resolved_key, resolved_model, resolved_timeout = _resolve(
        base_url=base_url, api_key=api_key, model=model, timeout=timeout)

    payload = {"state": state, "model": resolved_model, "questions": questions}
    headers = {"Authorization": f"Bearer {resolved_key}", "Content-Type": "application/json"}

    started = time.perf_counter()
    raw = _post_json(resolved_url, headers=headers, payload=payload,
                     timeout=resolved_timeout, client=client)
    latency_s = round(time.perf_counter() - started, 3)

    result = _parse(raw, latency_s=latency_s, requested_qids=list(questions.keys()))
    logger.debug("llm_systemone: model=%s latency=%.3fs tokens=%s cost=%s",
                 result.model, result.latency_s, result.input_tokens, result.cost_cny)
    return result


def _resolve(*, base_url, api_key, model, timeout):
    """参数优先，未传则取 settings。默认值只在 settings 定义一处，本模块不重复。

    key 做 strip：本地 settings/env 里手滑带个首尾空白（常见如行尾空格），
    会以非法 Authorization header 在 httpx 层炸成 LocalProtocolError，
    错误信息还看不到"多了一个空格"，在此提前拦掉。
    """
    url = (base_url or settings.LLM_SYSTEMONE_BASE_URL).rstrip('/')
    key = (api_key or settings.LLM_SYSTEMONE_API_KEY or _PLACEHOLDER_API_KEY).strip()
    model = model or settings.LLM_SYSTEMONE_MODEL
    if timeout is None:
        timeout = settings.LLM_SYSTEMONE_TIMEOUT
    return url, key, model, float(timeout)


def _post_json(url, *, headers, payload, timeout, client=None):
    """本模块唯一的 HTTP 出口（测试在此打桩）。httpx 异常与状态码一律归一成下方两类。"""
    try:
        if client is not None:
            resp = client.post(url, json=payload, headers=headers, timeout=timeout)
        else:
            with httpx.Client(timeout=timeout) as temp_client:
                resp = temp_client.post(url, json=payload, headers=headers)
    except httpx.TimeoutException as exc:
        raise SystemOneUnavailable(f"SystemOne 超时（{timeout}s）：{exc}") from exc
    except (httpx.InvalidURL, httpx.UnsupportedProtocol) as exc:
        # 配置错（URL 畸形 / 缺 scheme）。httpx 里 InvalidURL 不是 HTTPError 子类，
        # 不单独接就会以原生异常逃出本模块。
        raise SystemOneResponseError(
            f"SystemOne 端点配置有误：{type(exc).__name__}: {exc}（url={url!r}）") from exc
    except httpx.HTTPError as exc:
        raise SystemOneUnavailable(f"SystemOne 连接失败：{type(exc).__name__}: {exc}") from exc

    if 300 <= resp.status_code < 400:
        # httpx 默认不跟随重定向，3xx 多为端点配错（如打到登录页）。
        raise SystemOneResponseError(
            f"SystemOne 返回重定向：HTTP {resp.status_code} "
            f"Location={resp.headers.get('location')!r}（端点是否配错？）")
    if resp.status_code == 429 or resp.status_code >= 500:
        raise SystemOneUnavailable(
            f"SystemOne 暂时不可用：HTTP {resp.status_code} {_snippet(resp)}")
    if resp.status_code >= 400:
        # 常见来源：key 未开通 systemone 权限（403）、model 传了版本号（400）
        raise SystemOneResponseError(
            f"SystemOne 请求被拒：HTTP {resp.status_code} {_snippet(resp)}")

    try:
        return resp.json()
    except ValueError as exc:
        raise SystemOneResponseError(f"SystemOne 响应不是 JSON：{_snippet(resp)}") from exc


def _parse(raw, *, latency_s, requested_qids):
    if not isinstance(raw, dict):
        raise SystemOneResponseError(f"SystemOne 响应不是对象：{str(raw)[:200]}")

    raw_answers = raw.get("answers")
    if not isinstance(raw_answers, dict):
        raise SystemOneResponseError(f"SystemOne 响应缺 answers：{str(raw)[:_SNIPPET_LIMIT]}")

    answers: Dict[str, Answer] = {}
    for qid, item in raw_answers.items():
        if not isinstance(item, dict):
            item = {}
        probabilities = item.get("probabilities")
        answers[str(qid)] = Answer(
            question_id=str(qid),
            choice=item.get("choice"),
            confidence=_as_float(item.get("confidence")),
            probabilities=({str(k): _as_float(v) for k, v in probabilities.items()}
                           if isinstance(probabilities, dict) else {}),
            raw=item,
        )

    # 缺 qid 抛错而非当 None：否则上层会把「服务异常」读成「模型给了空答案」。
    missing = [qid for qid in requested_qids if qid not in answers]
    if missing:
        raise SystemOneResponseError(
            f"SystemOne 响应缺问题 {missing} 的答案：{str(raw)[:_SNIPPET_LIMIT]}")

    usage = raw.get("usage") or {}
    llm_data = raw.get("data") or {}
    cost = (llm_data.get("cost") or {}).get("total_credit")

    return SystemOneResult(
        answers=answers,
        model=raw.get("model"),
        input_tokens=usage.get("input_tokens"),
        cost_cny=_as_float(cost),
        latency_s=latency_s,
        raw=raw,
    )


def _as_float(value) -> Optional[float]:
    """宽松转 float：协议里 ``total_credit`` 是字符串，如 ``"0.0168951"``。"""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _snippet(resp) -> str:
    try:
        text = resp.text
    except Exception:  # pragma: no cover - 读 body 失败不该掩盖原始错误
        return "<无法读取响应体>"
    return text[:_SNIPPET_LIMIT]
