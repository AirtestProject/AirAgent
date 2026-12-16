# coding=utf-8
"""本轮用户图片的会话态载体：prompt 只给序号，URL 由服务端自己取。

S3 预签名链接动辄上千字符，让模型把 URL 原样抄进工具参数极易抄错——线上出现过
``X-Amz-Credential`` 被抄成 ``Amz-Credential``，请求 403 失败。因此主 Agent prompt
的 ``<user_images>`` 段只列序号与文件名，模型调用工具时只回报序号；URL 的权威来源
始终是会话态里的附件（``_session_extra_data["attachments"]``）。

序号与 URL 的对应关系靠 :func:`collect_user_images` 单点生成：prompt 渲染与
会话态写入都调用它，入参相同即为同一份列表。
"""

from __future__ import annotations

from typing import Any

from schema.task import TaskContext

# 本轮图片 URL 列表的会话态键：每次运行以本轮结果覆盖（含空列表），工具按序号取值。
STATE_KEY_USER_IMAGE_URIS = "_user_image_uris"


def collect_user_images(
    task_context: TaskContext,
    extra_data: dict[str, Any] | None = None,
) -> list[tuple[str, str]]:
    """按出现顺序返回本轮图片的 ``(uri, 文件名)`` 列表。

    主来源是会话附件（``_session_extra_data["attachments"]``，``file_type`` 以
    ``image/`` 开头）；此外兼容 ``task_context.inputs`` 的 ``InputPart(type="image")``。
    两个来源合并去重，保持出现顺序。

    Args:
        task_context: 任务上下文。
        extra_data: 会话附加数据（``_session_extra_data``），含 ``attachments``。

    Returns:
        list[tuple[str, str]]: ``(uri, 文件名)`` 列表；无图片时为 []。
    """
    images: list[tuple[str, str]] = []
    seen: set[str] = set()

    def _append(uri: Any, name: Any) -> None:
        text = str(uri or "").strip()
        if text and text not in seen:
            seen.add(text)
            images.append((text, str(name or "").strip()))

    for attachment in (extra_data or {}).get("attachments") or []:
        if isinstance(attachment, dict):
            file_type = str(attachment.get("file_type", "") or "")
            uri = attachment.get("url", "")
            name = attachment.get("name", "")
        else:
            file_type = str(getattr(attachment, "file_type", "") or "")
            uri = getattr(attachment, "url", "")
            name = getattr(attachment, "name", "")
        if file_type.lower().startswith("image/"):
            _append(uri, name)

    for part in task_context.inputs:
        if part.type == "image" and part.uri:
            _append(str(part.uri), "")

    return images


def store_user_images(
    session_state: dict[str, Any],
    images: list[tuple[str, str]],
) -> None:
    """把本轮图片 URL 写入会话态，供工具按序号取图。

    每轮都写入（无图片时写空列表），避免上一轮的图片序号残留在会话态里。

    Args:
        session_state: 主 Agent 运行态。
        images: :func:`collect_user_images` 的返回列表。
    """
    session_state[STATE_KEY_USER_IMAGE_URIS] = [uri for uri, _ in images]


def resolve_user_image_uris(session_state: Any) -> list[str]:
    """读取本轮图片 URL 列表，与 prompt ``<user_images>`` 段的序号一一对应。

    Args:
        session_state: 主 Agent 运行态，可能为 None 或非 dict。

    Returns:
        list[str]: 图片 URL 列表；无会话态或数据格式非法时返回 []。
    """
    if not isinstance(session_state, dict):
        return []
    uris = session_state.get(STATE_KEY_USER_IMAGE_URIS)
    if not isinstance(uris, list):
        return []
    return [str(uri) for uri in uris if str(uri).strip()]


__all__ = [
    "STATE_KEY_USER_IMAGE_URIS",
    "collect_user_images",
    "resolve_user_image_uris",
    "store_user_images",
]
