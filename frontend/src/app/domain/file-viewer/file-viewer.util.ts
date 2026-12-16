import { FILE_VIEWER_EXTENSIONS, FILE_VIEWER_MAX_PREVIEW_BYTES } from './file-viewer.types';

/** 从文件名解析小写扩展名（不含点）。 */
export function getFileExtension(filename: string | null | undefined): string {
  const clean = String(filename || '')
    .split(/[?#]/)[0]
    .trim();
  const lower = clean.toLowerCase();
  if (lower.endsWith('.tar.gz')) return 'tgz';
  if (lower.endsWith('.tar.bz2')) return 'tbz2';
  if (lower.endsWith('.tar.xz')) return 'txz';
  const dot = lower.lastIndexOf('.');
  return dot === -1 ? '' : lower.slice(dot + 1);
}

/** 是否可用 File Viewer 预览（PDF / Office / 压缩包等）。 */
export function isFileViewerPreviewable(filename: string | null | undefined): boolean {
  const ext = getFileExtension(filename);
  return (FILE_VIEWER_EXTENSIONS as readonly string[]).includes(ext);
}

/**
 * 是否超出在线预览体积上限。
 * size 未知（null/undefined/非正数）时不拦截，交由引擎侧处理。
 */
export function isFileViewerSizeExceeded(size: number | null | undefined): boolean {
  return typeof size === 'number' && Number.isFinite(size) && size > FILE_VIEWER_MAX_PREVIEW_BYTES;
}
