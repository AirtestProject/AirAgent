# coding=utf-8
"""tiktoken 离线词表缓存回归测试。

覆盖 `assets/tiktoken_cache/` 预置词表的三条不变量：

1. 缓存文件名必须是 ``sha1(词表 URL)``——tiktoken 只按这个名字查缓存；
2. 内容 sha256 必须等于 ``tiktoken_ext.openai_public.py::o200k_base`` 声明的
   ``expected_hash``，否则 tiktoken 会删掉缓存文件并重新联网下载；
3. 缓存命中时构造编码器**不应触碰网络**：把 ``tiktoken.load.read_file``
   换成必然失败的桩后，``get_encoding("o200k_base")`` 仍须成功。

背景：agno 的上下文压缩会用 token 计数判断是否压缩，模型 id 不在 tiktoken 映射表时
兜底 ``o200k_base``；运行期下载（``requests.get`` 无 timeout）会卡在 TLS 握手，并且
同步阻塞事件循环，因此词表必须随镜像离线预置。
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Iterator

import pytest
import tiktoken
import tiktoken.load
import tiktoken.registry

# 与 tiktoken_ext/openai_public.py::o200k_base 保持一致，改动需同步 assets/tiktoken_cache/README.md
O200K_URL = "https://openaipublic.blob.core.windows.net/encodings/o200k_base.tiktoken"
O200K_SHA256 = "446a9538cb6c348e3516120d7c08b09f57c36495e2acfffe59a5bf8b0cfb1a2d"
CACHE_DIR = Path(__file__).resolve().parents[1] / "assets" / "tiktoken_cache"


@pytest.fixture
def offline_cache(monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """把 tiktoken 缓存目录指向仓库内预置词表，并让任何真实下载立即失败。"""

    def _no_network(blobpath: str) -> bytes:
        raise AssertionError(f"缓存未命中，尝试联网下载: {blobpath}")

    monkeypatch.setenv("TIKTOKEN_CACHE_DIR", str(CACHE_DIR))
    monkeypatch.setattr(tiktoken.load, "read_file", _no_network)
    yield CACHE_DIR


def test_vendored_cache_file_name_and_hash(offline_cache: Path) -> None:
    """预置词表的文件名（sha1(url)）与内容 sha256 必须符合 tiktoken 约定。"""
    cache_file = offline_cache / hashlib.sha1(O200K_URL.encode()).hexdigest()
    assert cache_file.is_file(), f"缺少预置词表文件: {cache_file}"

    data = cache_file.read_bytes()
    # 行尾被转换（Windows 上 core.autocrlf=true 的默认行为）同样会让 sha256 校验失败，
    # 单独断言一次以便定位；防护写在 .gitattributes（assets/tiktoken_cache/[0-9a-f]* -text）
    assert b"\r\n" not in data, "词表文件被做了行尾转换，检查 .gitattributes 是否生效"
    assert hashlib.sha256(data).hexdigest() == O200K_SHA256


def test_read_file_cached_hits_vendored_file(offline_cache: Path) -> None:
    """read_file_cached 应直接命中预置文件，不进入 read_file（网络）分支。"""
    data = tiktoken.load.read_file_cached(O200K_URL, O200K_SHA256)
    assert len(data) == offline_cache.joinpath(hashlib.sha1(O200K_URL.encode()).hexdigest()).stat().st_size


def test_encoding_constructs_offline(offline_cache: Path) -> None:
    """清掉进程内编码器缓存后，构造 o200k_base 必须完全离线完成。"""
    saved_encodings = dict(tiktoken.registry.ENCODINGS)
    tiktoken.registry.ENCODINGS.pop("o200k_base", None)
    try:
        encoding = tiktoken.get_encoding("o200k_base")
        assert encoding.name == "o200k_base"
        assert encoding.decode(encoding.encode_ordinary("hello world")) == "hello world"
    finally:
        # 还原进程级注册表，避免影响同进程内的其它测试
        tiktoken.registry.ENCODINGS.clear()
        tiktoken.registry.ENCODINGS.update(saved_encodings)
