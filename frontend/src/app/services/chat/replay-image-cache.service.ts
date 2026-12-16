import { Injectable } from '@angular/core';

export interface ReplayCachedImage {
  mimeType: string;
  content: string;
}

const DB_NAME = 'qa-agent-replay-images';
const STORE = 'images';
const DB_VERSION = 2;

/**
 * 回放大图不进 JS 堆：strip 时写成 IndexedDB Blob，点开卡片再读。
 * 内存里不常驻 base64。
 */
@Injectable({ providedIn: 'root' })
export class ReplayImageCacheService {
  private static instance: ReplayImageCacheService | null = null;
  private dbPromise: Promise<IDBDatabase> | null = null;
  private keysByRun = new Map<string, string[]>();
  private writtenKeys = new Set<string>();

  constructor() {
    ReplayImageCacheService.instance = this;
    void this.openDb().then(() => {
      console.log('[ReplayImageCache] IndexedDB ready', DB_NAME, STORE, location.origin);
    }).catch((err) => {
      console.warn('[ReplayImageCache] IndexedDB 打开失败', err);
    });
  }

  static peek(): ReplayImageCacheService | undefined {
    return ReplayImageCacheService.instance ?? undefined;
  }

  static toolKey(toolCallId: string, imageId: string): string {
    return `tool::${toolCallId}::${imageId}`;
  }

  put(runId: string, toolCallId: string, imageId: string, blob: ReplayCachedImage): void {
    const safeToolId = (toolCallId || '').trim();
    const safeImageId = (imageId || '').trim();
    if (!safeToolId || !safeImageId || !blob?.content) return;
    const key = ReplayImageCacheService.toolKey(safeToolId, safeImageId);
    if (this.writtenKeys.has(key)) return;
    this.writtenKeys.add(key);
    if (runId) {
      const list = this.keysByRun.get(runId) ?? [];
      if (!list.includes(key)) list.push(key);
      this.keysByRun.set(runId, list);
    }
    void this.idbPut(key, { mimeType: blob.mimeType, payload: new Blob([blob.content]) });
    console.log('[ReplayImageCache] put', {
      key,
      bytes: blob.content.length,
      mimeType: blob.mimeType,
    });
  }

  async get(_runId: string, toolCallId: string, imageId: string): Promise<ReplayCachedImage | undefined> {
    if (!toolCallId || !imageId) return undefined;
    return this.idbGet(ReplayImageCacheService.toolKey(toolCallId, imageId));
  }

  clearRun(runId: string): void {
    if (!runId) return;
    const keys = this.keysByRun.get(runId) ?? [];
    this.keysByRun.delete(runId);
    void this.idbDelete(keys);
  }

  clearAll(): void {
    this.keysByRun.clear();
    this.writtenKeys.clear();
    void this.idbClear();
  }

  private openDb(): Promise<IDBDatabase> {
    if (this.dbPromise) return this.dbPromise;
    this.dbPromise = new Promise((resolve, reject) => {
      const req = indexedDB.open(DB_NAME, DB_VERSION);
      req.onupgradeneeded = () => {
        const db = req.result;
        if (!db.objectStoreNames.contains(STORE)) {
          db.createObjectStore(STORE);
        } else if (req.transaction) {
          req.transaction.objectStore(STORE).clear();
        }
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => {
        this.dbPromise = null;
        reject(req.error);
      };
    });
    return this.dbPromise;
  }

  private async idbPut(key: string, record: { mimeType: string; payload: Blob }): Promise<void> {
    try {
      const db = await this.openDb();
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction(STORE, 'readwrite');
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
        tx.objectStore(STORE).put(record, key);
      });
    } catch (err) {
      console.warn('[ReplayImageCache] IndexedDB 写入失败', key, err);
    }
  }

  private async idbGet(key: string): Promise<ReplayCachedImage | undefined> {
    try {
      const db = await this.openDb();
      const record = await new Promise<{ mimeType: string; payload: Blob } | undefined>((resolve, reject) => {
        const tx = db.transaction(STORE, 'readonly');
        const req = tx.objectStore(STORE).get(key);
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
      if (!record?.payload) return undefined;
      const content = await record.payload.text();
      return { mimeType: record.mimeType, content };
    } catch {
      return undefined;
    }
  }

  private async idbDelete(keys: string[]): Promise<void> {
    if (!keys.length) return;
    try {
      const db = await this.openDb();
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction(STORE, 'readwrite');
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
        const store = tx.objectStore(STORE);
        for (const key of keys) store.delete(key);
      });
    } catch {
      // ignore
    }
  }

  private async idbClear(): Promise<void> {
    try {
      const db = await this.openDb();
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction(STORE, 'readwrite');
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
        tx.objectStore(STORE).clear();
      });
    } catch {
      // ignore
    }
  }
}
