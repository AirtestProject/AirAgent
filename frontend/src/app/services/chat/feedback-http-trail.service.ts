import { Injectable } from '@angular/core';

/** 报障快照里的一条 HTTP 记录。不含 Authorization 等鉴权头。 */
export interface FeedbackHttpRecord {
  at: string;
  method: string;
  url: string;
  params?: unknown;
  body?: unknown;
  status: number | null;
  ok: boolean;
  durationMs: number;
  response?: unknown;
  error?: string;
}

const QUEUE_LIMIT = 10;
const STRING_CHAR_LIMIT = 50;
const ARRAY_ITEM_LIMIT = 50;
const MAX_DEPTH = 8;
/** rundetail：已有 runs 事件缓存，不再重复记 */
const EXCLUDED_PATH_MARKERS = [
  '/agent/chat-session/runs',
];

/**
 * 最近 10 次 HTTP。内存滚动队列，刷新清空。
 * 报障时由快照服务抄走。
 */
@Injectable({
  providedIn: 'root',
})
export class FeedbackHttpTrailService {
  private readonly records: FeedbackHttpRecord[] = [];

  shouldRecord(url: string): boolean {
    const path = stripUrl(url);
    return !EXCLUDED_PATH_MARKERS.some((marker) => path.includes(marker));
  }

  record(entry: Omit<FeedbackHttpRecord, 'params' | 'body' | 'response'> & {
    params?: unknown;
    body?: unknown;
    response?: unknown;
  }): void {
    const item: FeedbackHttpRecord = {
      at: entry.at,
      method: entry.method,
      url: stripUrl(entry.url),
      status: entry.status,
      ok: entry.ok,
      durationMs: entry.durationMs,
    };
    const params = sanitizePayload(entry.params);
    if (params !== undefined) item.params = params;
    const body = sanitizePayload(entry.body);
    if (body !== undefined) item.body = body;
    if (entry.error) item.error = clipString(String(entry.error));
    else {
      const response = sanitizePayload(entry.response);
      if (response !== undefined) item.response = response;
    }

    this.records.push(item);
    if (this.records.length > QUEUE_LIMIT) {
      this.records.shift();
    }
  }

  snapshot(): FeedbackHttpRecord[] {
    return this.records.map((item) => ({ ...item }));
  }
}

function stripUrl(url: string): string {
  try {
    if (/^https?:\/\//i.test(url)) {
      const parsed = new URL(url);
      return `${parsed.pathname}${parsed.search}`;
    }
  } catch {
    // fall through
  }
  return url;
}

/**
 * 保留对象/数组结构；叶子长字符串截到 50 字；
 * 数组最多 50 项；递归最深 8 层。
 */
function sanitizePayload(value: unknown, depth = 0, seen?: WeakSet<object>): unknown {
  if (value === undefined || value === null) return value;
  if (typeof value === 'string') return clipString(value);
  if (typeof value === 'number' || typeof value === 'boolean') return value;
  if (typeof FormData !== 'undefined' && value instanceof FormData) {
    const keys: string[] = [];
    value.forEach((_v, key) => {
      if (!keys.includes(key)) keys.push(key);
    });
    return { __type: 'FormData', keys };
  }
  if (typeof Blob !== 'undefined' && value instanceof Blob) {
    return { __type: 'Blob', size: value.size, mime: value.type || '' };
  }
  if (typeof ArrayBuffer !== 'undefined' && value instanceof ArrayBuffer) {
    return { __type: 'ArrayBuffer', byteLength: value.byteLength };
  }
  if (depth >= MAX_DEPTH) {
    return Array.isArray(value)
      ? { __maxDepth: true, length: value.length }
      : { __maxDepth: true };
  }

  const visited = seen ?? new WeakSet<object>();
  if (typeof value === 'object') {
    if (visited.has(value as object)) return { __cycle: true };
    visited.add(value as object);
  }

  if (Array.isArray(value)) {
    const items = value
      .slice(0, ARRAY_ITEM_LIMIT)
      .map((item) => sanitizePayload(item, depth + 1, visited));
    if (value.length > ARRAY_ITEM_LIMIT) {
      items.push({ __omitted: value.length - ARRAY_ITEM_LIMIT });
    }
    return items;
  }

  if (typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>)) {
      out[key] = sanitizePayload(
        (value as Record<string, unknown>)[key],
        depth + 1,
        visited,
      );
    }
    return out;
  }

  return clipString(String(value));
}

function clipString(value: string): string {
  return value.length > STRING_CHAR_LIMIT
    ? `${value.slice(0, STRING_CHAR_LIMIT)}…`
    : value;
}
