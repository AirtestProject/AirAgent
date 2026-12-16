# tiktoken 离线词表缓存

本目录存放**预下载**的 tiktoken 编码词表，随镜像一起分发（见根目录 `Dockerfile`），
使运行期完全不需要访问外网。

## 为什么需要它

agno 的上下文压缩（`src/agents/loop_orchestration_agent.py` 里的
`CompressionManager`，压缩阈值由配置项 `compress_token_limit` 控制，默认 500000）
在每次模型请求前都要做 token 计数，
最终走到 `agno/utils/tokens.py::_get_tiktoken_encoding(model_id)`：

1. `tiktoken.encoding_for_model(model_id)` 只认识 OpenAI 官方模型名；本项目所有模型 id
   （`deepseek-flash`、`deepseek-v4-pro`、`kimi-k2.6`、`claude-opus-4-8`、`gemini-3.1-pro`、
   `glm-5.2`、`gpt-5.6-luna` 等）都不在映射表中，抛 `KeyError`；
2. 于是兜底调用 `tiktoken.get_encoding("o200k_base")`；
3. `o200k_base` 的构造器从 `https://openaipublic.blob.core.windows.net/encodings/o200k_base.tiktoken`
   下载 3.6MB 词表，`requests.get` **没有 timeout**；
4. 默认缓存目录是 `tempfile.gettempdir()/data-gym-cache`（容器内即 `/tmp/data-gym-cache`），
   每次容器重建都会丢失，于是**每个新 Pod 的首个请求**都要重新下载；
5. 该计数发生在 `Model.acount_tokens` 内部（同步实现，未走线程池），会**阻塞整个事件循环**，
   而服务是单 worker 启动（`Dockerfile` 中 `--workers 1`）。

出网受限时（公司网络 / K8s egress 策略），上述下载会长时间卡在 TLS 握手，表现为首个请求
延迟极长；网络拒绝连接时则直接以模型调用异常失败。把词表固化进镜像后，这条路径只读本地
文件，既不联网也不受网络策略影响。

## 目录约定

tiktoken 的 `read_file_cached`（`tiktoken/load.py`）按 **`sha1(词表 URL)`** 作为缓存文件名
查找，并用构造器声明的 `sha256` 校验内容，因此本目录内的文件**必须逐字保持原样**，
文件名不能改、内容不能改（改了会被判定校验失败并删除后重新联网下载）。

同样出于这个原因，词表文件在根目录 `.gitattributes` 中被标记为 `-text -diff`：Windows 上
`core.autocrlf=true` 会把文本文件的行尾转成 CRLF，导致 sha256 校验失败并重新触发联网下载。
规则 `assets/tiktoken_cache/[0-9a-f]*` 覆盖本目录下所有 sha1 命名的词表文件，
**新增词表时无需改 `.gitattributes`**（同目录的 `README.md` 是文本，不受影响）。

| 编码 | 词表 URL | 缓存文件名（sha1(url)） | 内容 sha256 |
| --- | --- | --- | --- |
| `o200k_base` | `https://openaipublic.blob.core.windows.net/encodings/o200k_base.tiktoken` | `fb374d419588a4632f3f557e76b4b70aebbca790` | `446a9538cb6c348e3516120d7c08b09f57c36495e2acfffe59a5bf8b0cfb1a2d` |

以上 URL 与 sha256 来自 `.venv/Lib/site-packages/tiktoken_ext/openai_public.py::o200k_base`。
当前只预置 `o200k_base`：本项目的模型 id 全部兜底到该编码。若将来引入会命中
`cl100k_base`（如 `gpt-4`、`gpt-3.5-turbo`）或其它编码的模型 id，用下面的脚本把对应词表
补进本目录，并同步更新**四处**：本文件的表格、根目录 `Dockerfile` 的构建期校验
（`RUN python -c ...`）、`tests/test_tiktoken_offline_cache.py` 中的 URL/哈希常量，
以及 `Dockerfile` 里的 `TIKTOKEN_CACHE_DIR` 说明（仅在目录约定变化时需要）。

本文件不会被打进镜像（已在 `.dockerignore` 中排除），镜像内的 `/app/.tiktoken-cache`
只包含词表文件本身。

## 重新下载 / 补充其它编码

在仓库根目录执行（需要能访问上述 CDN；脚本自身会校验 sha256）：

```powershell
.\.venv\Scripts\python.exe -c @"
import hashlib, os, requests

# 需要补充时按 openai_public.py 中的 URL 与 expected_hash 追加
targets = {
    'o200k_base': (
        'https://openaipublic.blob.core.windows.net/encodings/o200k_base.tiktoken',
        '446a9538cb6c348e3516120d7c08b09f57c36495e2acfffe59a5bf8b0cfb1a2d',
    ),
}
cache_dir = os.path.join('assets', 'tiktoken_cache')
for name, (url, expected_sha256) in targets.items():
    data = requests.get(url, timeout=60).content
    actual = hashlib.sha256(data).hexdigest()
    assert actual == expected_sha256, f'{name} sha256 不匹配: {actual}'
    path = os.path.join(cache_dir, hashlib.sha1(url.encode()).hexdigest())
    with open(path, 'wb') as f:
        f.write(data)
    print(f'{name}: {len(data)} bytes -> {path}')
"@
```

## 如何验证

`tests/test_tiktoken_offline_cache.py` 会校验文件名与 sha256，并在把
`tiktoken.load.read_file` 替换为必然失败的桩之后构造编码器，确保缓存命中路径不触碰网络。
容器内可以这样确认实际使用的缓存目录：

```bash
kubectl exec <pod> -- ls -l /app/.tiktoken-cache
```
