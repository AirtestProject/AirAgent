import type { ChatMessageFile, SessionAttachmentItem } from '@domain/chat-file';

function extensionOf(fileName: string): string {
  const i = fileName.lastIndexOf('.');
  if (i < 0 || i === fileName.length - 1) return '';
  return fileName.slice(i + 1).toLowerCase();
}

/** 将接口 file_type 与文件名粗映射为 MIME，供预览/图标逻辑使用 */
export function sessionAttachmentToMime(fileTypeHint: string | undefined, fileName: string): string {
  const hint = (fileTypeHint || '').toLowerCase();
  const ext = extensionOf(fileName);

  if (hint === 'image' || ['jpg', 'jpeg', 'png', 'gif', 'webp', 'svg', 'bmp', 'ico'].includes(ext)) {
    if (ext === 'png') return 'image/png';
    if (ext === 'gif') return 'image/gif';
    if (ext === 'webp') return 'image/webp';
    if (ext === 'svg') return 'image/svg+xml';
    if (ext === 'bmp') return 'image/bmp';
    return 'image/jpeg';
  }
  if (hint === 'video' || ['mp4', 'webm', 'mov', 'mkv', 'mpeg', 'mpg'].includes(ext)) {
    if (ext === 'webm') return 'video/webm';
    return 'video/mp4';
  }
  if (hint === 'audio' || ['mp3', 'wav', 'ogg', 'm4a', 'aac', 'flac'].includes(ext)) {
    if (ext === 'wav') return 'audio/wav';
    if (ext === 'ogg') return 'audio/ogg';
    return 'audio/mpeg';
  }
  if (hint === 'pdf' || ext === 'pdf') return 'application/pdf';
  return 'application/octet-stream';
}

export function sessionAttachmentItemToChatMessageFile(item: SessionAttachmentItem): ChatMessageFile {
  const name = item.name?.trim() || 'attachment';
  const url = item.url?.trim() || '';
  const type = sessionAttachmentToMime(item.fileType, name);
  const isImage = type.startsWith('image/');
  const size = typeof item.size === 'number' && item.size >= 0 ? item.size : 0;

  return {
    name,
    size,
    type,
    url: url || undefined,
    preview: isImage && url ? url : undefined
  };
}

/** 同一 runId 下多条附件合并为一条用户消息的 files */
export function groupSessionAttachmentsByRunId(items: SessionAttachmentItem[] | null | undefined): Record<string, ChatMessageFile[]> {
  const out: Record<string, ChatMessageFile[]> = {};
  if (!Array.isArray(items)) return out;

  for (const raw of items) {
    const runId = raw.runId?.trim();
    if (!runId) continue;
    const file = sessionAttachmentItemToChatMessageFile(raw);
    if (!out[runId]) out[runId] = [];
    out[runId].push(file);
  }
  return out;
}
