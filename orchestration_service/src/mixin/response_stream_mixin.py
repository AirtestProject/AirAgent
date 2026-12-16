"""通用异步响应流及其钩子；响应循环与 agno 3.1.12 保持一致。

能力通过 ``ResponseStreamMixin.register_hook`` 按顺序注册工厂；模型也可单独配置
``response_stream_hook_factories``。每条流独立创建钩子，
钩子直接加工本流消息，已发生的外部消费不会因后续钩子失败而回滚。
框架升级时只需在此核对响应循环、工具结果卸载、指标与 checkpoint 行为。
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any, AsyncIterator, Awaitable, Callable, ClassVar, TYPE_CHECKING

from agno.metrics import MessageMetrics, accumulate_model_metrics
from agno.models.base import MessageData, _log_messages
from agno.models.message import Message
from agno.models.response import ModelResponse, ModelResponseEvent
from agno.run.agent import RunOutput, RunOutputEvent
from agno.run.team import TeamRunOutput, TeamRunOutputEvent
from agno.tools.function import Function, FunctionCall
from agno.utils.log import log_debug, log_error, log_info, log_warning
from pydantic import BaseModel

if TYPE_CHECKING:
    from agno.compression.manager import CompressionManager
    from agno.offload.store import ResultStore


class ResponseStreamBoundary(StrEnum):
    """消息可加工的边界；工具批次边界位于 checkpoint 之前。"""

    BEFORE_CACHE = "before_cache"
    BEFORE_REQUEST = "before_request"
    AFTER_TOOL_BATCH = "after_tool_batch"
    BEFORE_FINISH = "before_finish"


@dataclass
class ResponseStreamContext:
    """本流的活动上下文；消息和运行态始终指向框架正在使用的对象。"""

    model: Any
    messages: list[Message]
    run_response: RunOutput | TeamRunOutput | None
    after_tool_results: Callable[[ModelResponse], Awaitable[None]] | None
    will_pause_for_hitl: bool = False


@dataclass(frozen=True)
class ResponseStreamHookResult:
    """边界的待交付事件；仅结束候选点读取继续循环的决定。"""

    events: tuple[Any, ...] = ()
    continue_response: bool = False


@dataclass(frozen=True)
class ModelSendOutcome:
    """一次模型调用的发送事实；响应到达后发生异常仍保留响应证据。"""

    send_started: bool
    response_seen: bool
    error: BaseException | None


class ResponseStreamHook:
    """每条响应流独占的钩子；业务降级由实现方处理，取消始终向上传播。"""

    def __init__(self, context: ResponseStreamContext) -> None:
        """保存本流上下文；构造阶段不执行外部操作。"""
        self.context = context

    async def on_boundary(
        self, boundary: ResponseStreamBoundary
    ) -> ResponseStreamHookResult:
        """加工边界上的消息并返回事件；默认不修改消息或循环决定。"""
        return ResponseStreamHookResult()

    async def before_send(self) -> None:
        """缓存未命中、压缩结束后准备发送；异常阻止本次模型调用。"""

    async def after_send(self, outcome: ModelSendOutcome) -> tuple[Any, ...]:
        """发送准备或调用退出时收口；异常退出时返回的事件不再交付。"""
        return ()

    async def close(self, error: BaseException | None) -> None:
        """流退出时释放资源；不通过此回调交付事件。"""


class ResponseStreamMixin:
    """维护唯一的响应循环，按显式注册的工厂创建和清理流级钩子。"""

    response_stream_hook_factories: ClassVar[
        tuple[Callable[[ResponseStreamContext], ResponseStreamHook], ...]
    ] = ()
    _hooks_frozen: ClassVar[bool] = False

    @classmethod
    def freeze_hooks(cls) -> None:
        """应用接收请求前固定模型钩子集合。"""
        cls._hooks_frozen = True

    @classmethod
    def register_hook(
        cls, factory: Callable[[ResponseStreamContext], ResponseStreamHook]
    ) -> None:
        """启动期按顺序注册钩子工厂；重复装配同一工厂不重复执行。"""
        if factory not in cls.response_stream_hook_factories:
            if cls._hooks_frozen:
                raise RuntimeError("运行期禁止注册模型钩子")
            cls.response_stream_hook_factories += (factory,)

    @staticmethod
    def _will_pause_for_hitl(
        function_calls: list[FunctionCall],
        run_response: RunOutput | TeamRunOutput | None,
    ) -> bool:
        """按框架的暂停条件判断本批次是否存在未解决的人机交互需求。"""
        return bool(
            any(
                call.function.requires_confirmation
                or call.function.external_execution
                or call.function.requires_user_input
                for call in function_calls
            )
            or (
                run_response is not None
                and run_response.requirements
                and any(not req.is_resolved() for req in run_response.requirements)
            )
        )

    async def aresponse_stream(
        self,
        messages: list[Message],
        response_format: dict | type[BaseModel] | None = None,
        tools: list[Function | dict] | None = None,
        tool_choice: str | dict[str, Any] | None = None,
        tool_call_limit: int | None = None,
        stream_model_response: bool = True,
        run_response: RunOutput | TeamRunOutput | None = None,
        send_media_to_model: bool = True,
        compression_manager: CompressionManager | None = None,
        result_store: ResultStore | None = None,
        after_tool_results: Callable[[ModelResponse], Awaitable[None]] | None = None,
    ) -> AsyncIterator[ModelResponse | RunOutputEvent | TeamRunOutputEvent]:
        """执行模型和工具循环；钩子顺序、缓存粒度与既有注入位置保持一致。"""
        context = ResponseStreamContext(self, messages, run_response, after_tool_results)
        hooks: list[ResponseStreamHook] = []
        stream_error: BaseException | None = None
        try:
            for factory in self.response_stream_hook_factories:
                hooks.append(factory(context))
            for hook in hooks:
                result = await hook.on_boundary(ResponseStreamBoundary.BEFORE_CACHE)
                for event in result.events:
                    yield event

            cache_key = None
            if self.cache_response:
                cache_key = self._get_model_cache_key(
                    messages, stream=True, response_format=response_format, tools=tools
                )
                cached_data = self._get_cached_model_response(cache_key)
                if cached_data:
                    log_info("Cache hit for async streaming model response")
                    for response in self._streaming_responses_from_cache(
                        cached_data["streaming_responses"]
                    ):
                        yield response
                    return
                log_info("Cache miss for async streaming model response")

            streaming_responses: list[ModelResponse] = []
            log_debug(
                f"{self.get_provider()} Async Response Stream Start",
                center=True, symbol="-",
            )
            log_debug(f"Model: {self.id}", center=True, symbol="-")
            _log_messages(messages)
            tool_dicts = self._format_tools(tools) if tools is not None else []
            functions = {
                tool.name: tool for tool in tools if isinstance(tool, Function)
            } if tools is not None else {}
            compress_tool_results = (
                compression_manager is not None
                and compression_manager.compress_tool_results
            )
            function_call_count = 0

            while True:
                for hook in hooks:
                    result = await hook.on_boundary(ResponseStreamBoundary.BEFORE_REQUEST)
                    for event in result.events:
                        yield event
                if compress_tool_results and await compression_manager.ashould_compress(
                    messages, tools, model=self, response_format=response_format
                ):
                    yield ModelResponse(
                        event=ModelResponseEvent.compression_started.value
                    )
                    await compression_manager.acompress(
                        messages,
                        run_metrics=run_response.metrics if run_response else None,
                    )
                    yield ModelResponse(
                        event=ModelResponseEvent.compression_completed.value,
                        compression_stats=compression_manager.stats.copy(),
                    )

                assistant_message = Message(role=self.assistant_message_role)
                stream_data = MessageData()
                model_response = ModelResponse()
                yield ModelResponse(event=ModelResponseEvent.model_request_started.value)

                send_started = False
                response_seen = False
                send_error: BaseException | None = None
                send_events: list[Any] = []
                try:
                    for hook in hooks:
                        await hook.before_send()
                    send_started = True
                    if stream_model_response:
                        stream_data.response_metrics = MessageMetrics()
                        stream_data.response_metrics.start_timer()
                        self._ensure_message_metrics_initialized(assistant_message)
                        try:
                            async for delta in self.aprocess_response_stream(
                                messages=messages,
                                assistant_message=assistant_message,
                                stream_data=stream_data,
                                response_format=response_format,
                                tools=tool_dicts,
                                tool_choice=tool_choice or self._tool_choice,
                                run_response=run_response,
                                compress_tool_results=compress_tool_results,
                            ):
                                response_seen = True
                                if self.cache_response and isinstance(delta, ModelResponse):
                                    streaming_responses.append(delta)
                                yield delta
                        finally:
                            if run_response is not None and assistant_message.metrics is not None:
                                metrics_response = ModelResponse()
                                metrics_response.response_usage = assistant_message.metrics
                                accumulate_model_metrics(
                                    metrics_response, self, self.model_type, run_response.metrics
                                )
                    else:
                        self._ensure_message_metrics_initialized(assistant_message)
                        await self._aprocess_model_response(
                            messages=messages,
                            assistant_message=assistant_message,
                            model_response=model_response,
                            response_format=response_format,
                            tools=tool_dicts,
                            tool_choice=tool_choice or self._tool_choice,
                            run_response=run_response,
                            compress_tool_results=compress_tool_results,
                        )
                        response_seen = True
                        if run_response is not None and model_response.response_usage is not None:
                            accumulate_model_metrics(
                                model_response, self, self.model_type, run_response.metrics
                            )
                        if self.cache_response:
                            streaming_responses.append(model_response)
                        yield model_response
                except BaseException as exc:
                    send_error = exc
                    raise
                finally:
                    outcome = ModelSendOutcome(send_started, response_seen, send_error)
                    for hook in hooks:
                        try:
                            send_events.extend(await hook.after_send(outcome))
                        except Exception as exc:
                            log_warning(
                                f"模型发送收尾失败 hook={type(hook).__name__}: {exc}"
                            )
                # 退出异常路径不再 yield，避免生成器关闭期间交付事件。
                for event in send_events:
                    yield event

                messages.append(assistant_message)
                assistant_message.log(metrics=True)
                metrics = assistant_message.metrics
                yield ModelResponse(
                    event=ModelResponseEvent.model_request_completed.value,
                    input_tokens=metrics.input_tokens if metrics else None,
                    output_tokens=metrics.output_tokens if metrics else None,
                    total_tokens=metrics.total_tokens if metrics else None,
                    time_to_first_token=metrics.time_to_first_token if metrics else None,
                    reasoning_tokens=metrics.reasoning_tokens if metrics else None,
                    cache_read_tokens=metrics.cache_read_tokens if metrics else None,
                    cache_write_tokens=metrics.cache_write_tokens if metrics else None,
                )

                if assistant_message.tool_calls is not None:
                    function_calls = self.get_function_calls_to_run(
                        assistant_message=assistant_message,
                        messages=messages, functions=functions,
                    )
                    function_call_results: list[Message] = []
                    async for response in self.arun_function_calls(
                        function_calls=function_calls,
                        function_call_results=function_call_results,
                        current_function_call_count=function_call_count,
                        function_call_limit=tool_call_limit,
                        result_store=result_store,
                    ):
                        if self.cache_response and isinstance(response, ModelResponse):
                            streaming_responses.append(response)
                        yield response
                    function_call_count += self._limit_charge_for(
                        function_call_results, result_store
                    )
                    if stream_data.extra is not None:
                        extra = stream_data.extra
                    elif model_response.extra is not None:
                        extra = model_response.extra
                    else:
                        extra = {}
                    self.format_function_call_results(
                        messages=messages,
                        function_call_results=function_call_results,
                        compress_tool_results=compress_tool_results,
                        **extra,
                    )
                    if any(
                        msg.images or msg.videos or msg.audio or msg.files
                        for msg in function_call_results
                    ):
                        self._handle_function_call_media(
                            messages=messages,
                            function_call_results=function_call_results,
                            send_media_to_model=send_media_to_model,
                        )
                    for tool_result in function_call_results:
                        tool_result.log(
                            metrics=True, use_compressed_content=compress_tool_results
                        )
                    context.will_pause_for_hitl = self._will_pause_for_hitl(
                        function_calls, run_response
                    )
                    for hook in hooks:
                        result = await hook.on_boundary(
                            ResponseStreamBoundary.AFTER_TOOL_BATCH
                        )
                        for event in result.events:
                            yield event
                    if any(msg.stop_after_tool_call for msg in function_call_results):
                        break
                    if context.after_tool_results is not None:
                        try:
                            await context.after_tool_results(model_response)
                        except Exception as exc:
                            log_error(f"after_tool_results callback failed: {exc}")
                    if self._will_pause_for_hitl(function_calls, run_response):
                        break
                    continue

                continue_response = False
                for hook in hooks:
                    result = await hook.on_boundary(ResponseStreamBoundary.BEFORE_FINISH)
                    continue_response |= result.continue_response
                    for event in result.events:
                        yield event
                if continue_response:
                    continue
                break

            log_debug(
                f"{self.get_provider()} Async Response Stream End",
                center=True, symbol="-",
            )
            if self.cache_response and cache_key and streaming_responses:
                self._save_streaming_responses_to_cache(cache_key, streaming_responses)
        except BaseException as exc:
            stream_error = exc
            raise
        finally:
            for hook in reversed(hooks):
                try:
                    await hook.close(stream_error)
                except Exception as exc:
                    log_warning(f"模型响应流清理失败 hook={type(hook).__name__}: {exc}")
