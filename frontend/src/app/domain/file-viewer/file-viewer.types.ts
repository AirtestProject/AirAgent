/** File Viewer 支持在线预览的扩展名（不含旧版二进制 .ppt）。 */
export const FILE_VIEWER_EXTENSIONS = [
  'pdf',
  'doc',
  'docx',
  'dot',
  'dotx',
  'docm',
  'rtf',
  'odt',
  'xls',
  'xlsx',
  'xlsm',
  'xlsb',
  'csv',
  'tsv',
  'ods',
  'pptx',
  'pptm',
  'potx',
  'potm',
  'ppsx',
  'ppsm',
  'odp',
  'zip',
  'zipx',
  'rar',
  '7z',
  'tar',
  'gz',
  'gzip',
  'tgz',
  'bz2',
  'bzip2',
  'xz',
  'txz',
  'jar',
  'war',
  'ear',
  'apk',
  'cbz',
  'cbr',
  'iso',
  'cab',
] as const;

export type FileViewerExtension = (typeof FILE_VIEWER_EXTENSIONS)[number];

/** 自托管 Worker / WASM 根路径（对应 src/assets/file-viewer） */
export const FILE_VIEWER_ASSET_BASE = '/assets/file-viewer/';

/** 在线预览体积上限（与业务约定一致；须低于 File Viewer 默认 320MB 引擎上限） */
export const FILE_VIEWER_MAX_PREVIEW_BYTES = 300 * 1024 * 1024;

export const FILE_VIEWER_SIZE_EXCEEDED_MESSAGE = '文件过大，暂不支持在线预览';
