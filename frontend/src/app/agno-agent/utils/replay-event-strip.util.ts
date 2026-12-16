import { ReplayImageCacheService } from '../../services/chat/replay-image-cache.service';

/** 工具结果超长：保留此前缀，尾部加截断说明（正文不走此阈值） */
const REPLAY_TOOL_RESULT_BYTES = 8 * 1024;
/** images.content 超过此长度才剥离并写入 IndexedDB；小图留在时间线内存里 */
const REPLAY_CONTENT_OMIT_BYTES = 8 * 1024;
const WALK_MAX_DEPTH = 8;
const TOOL_RESULT_KEYS = new Set(['result', 'data', 'blob', 'b64', 'base64', 'output']);
const TOOL_CONTAINER_KEYS = new Set(['tool', 'tools', 'tool_call', 'tool_calls', 'function', 'function_call']);

const IMAGE_DATA_URL_RE = /^data:image\//i;
/** 前 120 字几乎全是 base64 字符集，且总长 ≥ 8KB → 疑似二进制 */
const BASE64_PREFIX_RE = /^[A-Za-z0-9+/=\s]{80,}$/;
const TOOL_TRUNCATE_SUFFIX = '（后续内容已被超长截断处理）';

export function stripReplayEventPayload(event: unknown, imageCache?: ReplayImageCacheService): unknown {
  if (!event || typeof event !== 'object') return event;
  const rec = event as Record<string, unknown>;
  stashToolImagesFromEvent(rec, imageCache);
  stripValue(rec, '', 0, false);
  return rec;
}

/**
 * 前端解析的 tool-call 图片（老格式）：
 *   event.images | event.tool.images | event.tools[].images
 *   { id, content, mimeType|mime_type, url?, filepath? }
 * content = 二次 base64，无 data: 前缀。
 */
export function stashToolImagesFromEvent(event: unknown, imageCache?: ReplayImageCacheService): void {
  if (!event || typeof event !== 'object') return;
  const rec = event as Record<string, unknown>;
  const cache = imageCache ?? ReplayImageCacheService.peek();
  const runId = String(rec['run_id'] ?? rec['runId'] ?? rec['workflow_run_id'] ?? rec['workflowRunId'] ?? '');
  persistImagesOnRecord(rec, runId, pickToolCallId(rec), cache);
}

/** 解析后的 WorkflowToolCallImage[]：有 content 即 put；超门槛再从对象上摘掉 */
export function stashParsedToolImages(
  runId: string,
  toolCallId: string,
  images: Array<{ id?: string; mimeType?: string; content?: string; url?: string; contentOmitted?: boolean; contentBytes?: number }> | undefined,
  imageCache?: ReplayImageCacheService,
): void {
  if (!images?.length) return;
  const cache = imageCache ?? ReplayImageCacheService.peek();
  persistImageList(images as Record<string, unknown>[], runId, toolCallId, cache);
}

function pickToolCallId(rec: Record<string, unknown>): string {
  const nested = rec['tool'];
  const tool = nested && typeof nested === 'object' && !Array.isArray(nested) ? (nested as Record<string, unknown>) : {};
  const direct = tool['tool_call_id'] ?? tool['toolCallId'] ?? rec['tool_call_id'] ?? rec['toolCallId'];
  if (typeof direct === 'string' && direct.trim()) return direct.trim();
  const tools = rec['tools'];
  if (Array.isArray(tools)) {
    for (const item of tools) {
      if (!item || typeof item !== 'object' || Array.isArray(item)) continue;
      const row = item as Record<string, unknown>;
      const nestedId = row['tool_call_id'] ?? row['toolCallId'];
      if (typeof nestedId === 'string' && nestedId.trim()) return nestedId.trim();
    }
  }
  return '';
}

function persistImagesOnRecord(
  rec: Record<string, unknown>,
  runId: string,
  toolCallId: string,
  imageCache?: ReplayImageCacheService,
): void {
  const seen = new Set<unknown>();
  persistImageList(rec['images'], runId, toolCallId, imageCache, seen);
  const nested = rec['tool'];
  const tool = nested && typeof nested === 'object' && !Array.isArray(nested) ? (nested as Record<string, unknown>) : null;
  if (tool) {
    persistImageList(tool['images'], runId, toolCallId, imageCache, seen);
  }
  const tools = rec['tools'];
  if (Array.isArray(tools)) {
    for (const item of tools) {
      if (!item || typeof item !== 'object' || Array.isArray(item)) continue;
      const row = item as Record<string, unknown>;
      const nestedId = String(row['tool_call_id'] ?? row['toolCallId'] ?? toolCallId).trim();
      persistImageList(row['images'], runId, nestedId || toolCallId, imageCache, seen);
    }
  }
}

function guessMimeFromDataUrl(value: string): string {
  const match = /^data:(image\/[a-zA-Z0-9.+-]+);/i.exec(value);
  return match?.[1] || 'image/png';
}

function persistImageList(
  raw: unknown,
  runId: string,
  toolCallId: string,
  imageCache?: ReplayImageCacheService,
  seen?: Set<unknown>,
): void {
  if (!Array.isArray(raw)) return;
  if (seen) {
    if (seen.has(raw)) return;
    seen.add(raw);
  }
  const safeToolId = (toolCallId || '').trim();
  if (!safeToolId) return;
  raw.forEach((item, index) => {
    if (!item || typeof item !== 'object' || Array.isArray(item)) return;
    const img = item as Record<string, unknown>;
    const content = typeof img['content'] === 'string' ? img['content'] : undefined;
    const dataUrl = typeof img['url'] === 'string' && IMAGE_DATA_URL_RE.test(img['url']) ? img['url'] : undefined;
    const payload = content || dataUrl;
    if (!payload) return;
    const imageId = String(img['id'] ?? '').trim() || `omitted-${index}`;
    img['id'] = imageId;
    const mimeType =
      typeof img['mimeType'] === 'string'
        ? img['mimeType']
        : typeof img['mime_type'] === 'string'
          ? String(img['mime_type'])
          : guessMimeFromDataUrl(payload);
    if (payload.length < REPLAY_CONTENT_OMIT_BYTES) return;
    imageCache?.put(runId, safeToolId, imageId, { mimeType, content: payload });
    if (content) img['content'] = undefined;
    if (dataUrl) img['url'] = undefined;
    img['contentOmitted'] = true;
    img['contentBytes'] = payload.length;
  });
}

function isLikelyBinaryString(value: string): boolean {
  if (IMAGE_DATA_URL_RE.test(value)) return true;
  return value.length >= REPLAY_TOOL_RESULT_BYTES && BASE64_PREFIX_RE.test(value.slice(0, 120));
}

function truncateToolResult(value: string): string {
  if (value.length <= REPLAY_TOOL_RESULT_BYTES) return value;
  return `${value.slice(0, REPLAY_TOOL_RESULT_BYTES)}${TOOL_TRUNCATE_SUFFIX}`;
}

function stripHeavyString(value: string, key: string, inTool: boolean): unknown {
  if (!inTool) return value;
  if (value.length < 256) return value;
  if (TOOL_RESULT_KEYS.has(key) || key === 'content' || isLikelyBinaryString(value)) {
    return truncateToolResult(value);
  }
  return value;
}

function stripValue(value: unknown, key: string, depth: number, inTool: boolean): unknown {
  if (depth > WALK_MAX_DEPTH || value == null) return value;
  if (typeof value === 'string') {
    return stripHeavyString(value, key, inTool);
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      value[i] = stripValue(value[i], key, depth + 1, inTool);
    }
    return value;
  }
  if (typeof value !== 'object') return value;
  const rec = value as Record<string, unknown>;
  if (rec['omitted'] === true && typeof rec['bytes'] === 'number') return value;
  if (rec['contentOmitted'] === true) return value;
  for (const k of Object.keys(rec)) {
    if (k === 'contentOmitted' || k === 'contentBytes') continue;
    rec[k] = stripValue(rec[k], k, depth + 1, inTool || TOOL_CONTAINER_KEYS.has(k));
  }
  return rec;
}
