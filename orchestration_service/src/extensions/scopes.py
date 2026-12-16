"""处理器资源作用域；只管理打开和关闭，不生成终态或代替业务收尾。"""

from contextlib import AsyncExitStack, asynccontextmanager
from inspect import isawaitable
from typing import Any, AsyncIterator, Awaitable, Callable, Iterable

from agno.utils.log import log_warning


@asynccontextmanager
async def processor_scope(
    openers: Iterable[Callable[[], Any | Awaitable[Any]]],
) -> AsyncIterator[tuple[Any, ...]]:
    """顺序打开，逆序关闭；部分打开失败也释放此前对象，None 表示不参与。

    打开函数可以同步构造或异步创建尝试；返回对象必须有异步 close(error)。
    宿主必须让作用域覆盖后台执行和完整消费期。退出栈保证一个关闭失败后仍尝试
    关闭其他对象；普通清理错误只记录类型，控制异常继续传播。
    """
    async with AsyncExitStack() as stack:
        processors = []
        for opener in openers:
            processor = opener()
            if isawaitable(processor):
                processor = await processor
            if processor is None:
                continue

            async def close_processor(exc_type, error, traceback, owned=processor):
                """忽略普通清理失败；不抑制原始异常，也不记录可能含秘密的异常正文。"""
                try:
                    await owned.close(error)
                except Exception as exc:
                    log_warning(f"扩展资源清理失败：{type(exc).__name__}")
                return False

            stack.push_async_exit(close_processor)
            processors.append(processor)
        yield tuple(processors)
