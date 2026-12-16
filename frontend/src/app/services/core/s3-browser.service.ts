import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { map } from 'rxjs/operators';
import { HttpEvent, HttpClient, HttpHeaders } from '@angular/common/http';
import { environment } from '../../../environments/environment';
import { HttpClientService } from './httpClient.service';

export type CollectStatus =
  | 'not_collected'
  | 'collected'
  | 'pending'
  | 'rejected';

export interface S3BrowserTreeItem {
  name: string;
  type: 'dir' | 'file';
  size?: number;
  lastModified?: string;
  /** 已收录内容是否发生修改（后端字段 modified；缺省时保持 undefined） */
  modified?: boolean;
  /** 收录到团队素材库状态（后端字段 collect_status；缺省时保持 undefined） */
  collectStatus?: CollectStatus;
}

/** 收录请求条目 */
export interface PersonalKbCollectItem {
  path: string;
  type: 'file' | 'dir';
}

/** 收录响应单条 entry */
export interface PersonalKbCollectEntry {
  id: number;
  path: string;
  reviewStatus: CollectStatus;
  reviewStatusDisplay?: string;
  preReviewStatus?: string;
}

/** 收录响应 */
export interface PersonalKbCollectResponse {
  collectedCount: number;
  errorCount: number;
  errors: string[];
  entries: PersonalKbCollectEntry[];
}

/** 单个目录管理员（review=true 时由后端附带） */
export interface S3BrowserDirAdmin {
  username: string;
  lastName?: string;
  email?: string;
}

/** 目录树条目（type=dir + review=true 场景），可携带管理员信息 */
export interface S3BrowserDirTreeItem extends S3BrowserTreeItem {
  type: 'dir';
  admins?: S3BrowserDirAdmin[];
}

export interface S3BrowserFileResponse {
  type: 'image' | 'binary' | 'text' | string;
  filename: string;
  size?: number;
  lastModified?: string;
  url?: string;
  message?: string;
  content?: string;
}

export interface S3BrowserDownloadFileResponse {
  url: string;
  filename?: string;
  size?: number;
}

export interface S3BrowserDeleteResponse {
  deletedCount: number;
}

export interface S3BrowserUpdateFileResponse {
  key: string;
  size?: number;
}

export interface S3BrowserMkdirResponse {
  prefix: string;
  message?: string;
}

export interface S3BrowserUploadResponse {
  key: string;
  size?: number;
  filename?: string;
}

export interface S3BrowserBatchUploadEntry {
  file: File;
  relativePath: string;
}

export interface S3BrowserMoveToGroupResponse {
  copiedCount: number;
  destinationPrefix?: string;
  conflict?: boolean;
  conflictingKeys?: string[];
  message?: string;
}

@Injectable({
  providedIn: 'root',
})
export class S3BrowserService {
  private base = (environment.serverHost ?? '').replace(/\/$/, '');

  constructor(private http: HttpClientService, private rawHttp: HttpClient) {}

  /**
   * 收录文件/目录到团队素材库（批量）。
   * 后端会递归收录 type=dir 下的所有文件，并返回每个 entry 的实际 review_status。
   */
  collectPersonalKb(items: PersonalKbCollectItem[]): Observable<PersonalKbCollectResponse> {
    return (this.http.post(`${this.base}/agent/s3-browser/personal-kb/collect`, { items }) as Observable<unknown>).pipe(
      map((res) => {
        const r = (res && typeof res === 'object' ? res : {}) as Record<string, unknown>;
        const entriesRaw = Array.isArray(r.entries) ? (r.entries as unknown[]) : [];
        const entries: PersonalKbCollectEntry[] = entriesRaw
          .filter((e) => !!e && typeof e === 'object')
          .map((e) => {
            const obj = e as Record<string, unknown>;
            const rawStatus = obj.reviewStatus !== undefined ? obj.reviewStatus : obj.review_status;
            const status: CollectStatus =
              rawStatus === 'collected' ||
              rawStatus === 'not_collected' ||
              rawStatus === 'pending' ||
              rawStatus === 'rejected'
                ? rawStatus
                : 'pending';
            return {
              id: typeof obj.id === 'number' ? obj.id : 0,
              path: String(obj.path ?? ''),
              reviewStatus: status,
              reviewStatusDisplay: obj.reviewStatusDisplay ? String(obj.reviewStatusDisplay) : obj.review_status_display ? String(obj.review_status_display) : undefined,
              preReviewStatus: obj.preReviewStatus ? String(obj.preReviewStatus) : obj.pre_review_status ? String(obj.pre_review_status) : undefined,
            };
          })
          .filter((e) => !!e.path);
        return {
          collectedCount: typeof r.collectedCount === 'number' ? r.collectedCount : typeof r.collected_count === 'number' ? r.collected_count : 0,
          errorCount: typeof r.errorCount === 'number' ? r.errorCount : typeof r.error_count === 'number' ? r.error_count : 0,
          errors: Array.isArray(r.errors) ? (r.errors as string[]).map(String) : [],
          entries,
        };
      })
    );
  }

  /** 撤销收录：将已提交的个人知识库收录项撤回未收录状态 */
  withdrawPersonalKbCollect(paths: string[]): Observable<unknown> {
    return this.http.deleteWithBody(`${this.base}/agent/s3-browser/personal-kb/collect`, { paths });
  }

  getTree(groupName: string, path?: string, root: 'personal' | 'group' = 'personal'): Observable<S3BrowserTreeItem[]> {
    const params: Record<string, string> = { groupName, root };
    const normalizedPath = (path ?? '').trim();
    if (normalizedPath) {
      params.path = normalizedPath;
    }
    return (this.http.get(`${this.base}/agent/s3-browser/tree`, params) as Observable<unknown>).pipe(
      map((res) => {
        if (!Array.isArray(res)) return [];
        return res
          .filter((row) => !!row && typeof row === 'object')
          .map((row) => {
            const item = row as Record<string, unknown>;
            const rawStatus = item.collectStatus !== undefined ? item.collectStatus : item.collect_status;
            const collectStatus: CollectStatus | undefined =
              rawStatus === 'collected' ||
              rawStatus === 'not_collected' ||
              rawStatus === 'pending' ||
              rawStatus === 'rejected'
                ? rawStatus
                : undefined;
            return {
              name: String(item.name ?? ''),
              type: (item.type === 'dir' ? 'dir' : 'file') as 'dir' | 'file',
              size: typeof item.size === 'number' ? item.size : undefined,
              lastModified: item.lastModified ? String(item.lastModified) : item.last_modified ? String(item.last_modified) : undefined,
              modified: item.modified === true,
              collectStatus,
            };
          })
          .filter((item) => !!item.name);
      })
    );
  }

  /**
   * 仅返回目录类型的树（type=dir），并附带每个目录的管理员信息（review=true）。
   * 主要供 KBPilot 配置页的"目录管理员"管理使用。
   *
   * 该接口为「惰性」实现：每次只返回 `path` 所指当前层级的直接子目录，
   * 以及这些子目录上已配置的 admins（内联在每条 item 上）。要查看更深层级的
   * admins，前端需要 drill in（用更深的 path 再次调用），与 directories 写接口
   * 协同时也只能针对当前所在层级 upsert。
   */
  getDirTreeWithReview(groupName: string, path?: string, root: 'personal' | 'group' = 'group'): Observable<S3BrowserDirTreeItem[]> {
    const params: Record<string, string> = {
      groupName,
      root,
      type: 'dir',
      review: 'true',
    };
    const normalizedPath = (path ?? '').trim();
    if (normalizedPath) {
      params.path = normalizedPath;
    }
    return (this.http.get(`${this.base}/agent/s3-browser/tree`, params) as Observable<unknown>).pipe(
      map((res) => {
        if (!Array.isArray(res)) return [];
        return res
          .filter((row) => !!row && typeof row === 'object')
          .map((row) => {
            const item = row as Record<string, unknown>;
            const adminsRaw = Array.isArray(item.admins) ? (item.admins as unknown[]) : [];
            const admins: S3BrowserDirAdmin[] = adminsRaw
              .filter((a) => !!a && typeof a === 'object')
              .map((a) => {
                const u = a as Record<string, unknown>;
                return {
                  username: String(u.username ?? ''),
                  lastName: u.lastName ? String(u.lastName) : undefined,
                  email: u.email ? String(u.email) : undefined,
                };
              })
              .filter((a) => !!a.username);
            return {
              name: String(item.name ?? ''),
              type: 'dir' as const,
              size: typeof item.size === 'number' ? item.size : undefined,
              lastModified: item.lastModified ? String(item.lastModified) : item.last_modified ? String(item.last_modified) : undefined,
              admins: admins.length ? admins : undefined,
            };
          })
          .filter((item) => !!item.name);
      })
    );
  }

  getFile(groupName: string, path: string, root: 'personal' | 'group' = 'personal'): Observable<S3BrowserFileResponse> {
    const params: Record<string, string> = { groupName, path: (path || '').trim(), root };
    return (this.http.get(`${this.base}/agent/s3-browser/file`, params) as Observable<unknown>).pipe(
      map((res) => {
        const item = res && typeof res === 'object' ? (res as Record<string, unknown>) : {};
        return {
          type: String(item.type ?? ''),
          filename: String(item.filename ?? ''),
          size: typeof item.size === 'number' ? item.size : undefined,
          lastModified: item.lastModified ? String(item.lastModified) : item.last_modified ? String(item.last_modified) : undefined,
          url: item.url ? String(item.url) : undefined,
          message: item.message ? String(item.message) : undefined,
          content: item.content ? String(item.content) : undefined,
        };
      })
    );
  }

  getDownloadFile(groupName: string, path: string, root: 'personal' | 'group' = 'personal'): Observable<S3BrowserDownloadFileResponse> {
    const params: Record<string, string> = {
      groupName,
      path: (path || '').trim(),
      root,
    };

    return (this.http.get(`${this.base}/agent/s3-browser/download`, params) as Observable<unknown>).pipe(
      map((res) => {
        const item = res && typeof res === 'object' ? (res as Record<string, unknown>) : {};
        return {
          url: String(item.url ?? ''),
          filename: item.filename ? String(item.filename) : undefined,
          size: typeof item.size === 'number' ? item.size : undefined,
        };
      })
    );
  }

  downloadDirectoryZip(groupName: string, path = '', root: 'personal' | 'group' = 'personal'): Observable<Blob> {
    const params: Record<string, string> = { groupName, root };
    const normalizedPath = (path || '').trim();
    if (normalizedPath) {
      params.path = normalizedPath;
    }
    return this.http.getBlob(`${this.base}/agent/s3-browser/download`, params);
  }

  deletePath(
    groupName: string,
    path: string,
    type: 'file' | 'dir',
    root: 'personal' | 'group' = 'personal'
  ): Observable<S3BrowserDeleteResponse> {
    const params: Record<string, string> = {
      groupName,
      path: (path || '').trim(),
      type,
      root,
    };

    return (this.http.delete(`${this.base}/agent/s3-browser/delete`, params) as Observable<unknown>).pipe(
      map((res) => {
        const item = res && typeof res === 'object' ? (res as Record<string, unknown>) : {};
        return {
          deletedCount: typeof item.deletedCount === 'number' ? item.deletedCount : 0,
        };
      })
    );
  }

  updateFileText(
    groupName: string,
    path: string,
    content: string,
    root: 'personal' | 'group' = 'personal'
  ): Observable<S3BrowserUpdateFileResponse> {
    const data: Record<string, string> = {
      groupName,
      path: (path || '').trim(),
      content,
      root,
    };

    return (this.http.put(`${this.base}/agent/s3-browser/file`, data) as Observable<unknown>).pipe(
      map((res) => {
        const item = res && typeof res === 'object' ? (res as Record<string, unknown>) : {};
        return {
          key: String(item.key ?? ''),
          size: typeof item.size === 'number' ? item.size : undefined,
        };
      })
    );
  }

  mkdir(groupName: string, path: string, root: 'personal' | 'group' = 'personal'): Observable<S3BrowserMkdirResponse> {
    const data: Record<string, string> = {
      groupName,
      path: (path || '').trim(),
      root,
    };

    return (this.http.post(`${this.base}/agent/s3-browser/mkdir`, data) as Observable<unknown>).pipe(
      map((res) => {
        const item = res && typeof res === 'object' ? (res as Record<string, unknown>) : {};
        return {
          prefix: String(item.prefix ?? ''),
          message: item.message ? String(item.message) : undefined,
        };
      })
    );
  }

  uploadFile(groupName: string, file: File, path = '', root: 'personal' | 'group' = 'personal'): Observable<S3BrowserUploadResponse> {
    const form = new FormData();
    form.append('group_name', groupName);
    form.append('file', file);
    form.append('root', root);
    const normalizedPath = (path || '').trim();
    if (normalizedPath) {
      form.append('path', normalizedPath);
    }
    // HTML 文件需要指定 content_type，确保 S3 按 text/html 提供
    const contentType = this.resolveContentType(file.name);
    if (contentType) {
      form.append('content_type', contentType);
    }

    return (
      this.http.postRaw(`${this.base}/agent/s3-browser/upload`, form, undefined, undefined, {
        skipTransformData: true,
      }) as Observable<unknown>
    ).pipe(
      map((res) => {
        const item = res && typeof res === 'object' ? (res as Record<string, unknown>) : {};
        return {
          key: String(item.key ?? ''),
          size: typeof item.size === 'number' ? item.size : undefined,
          filename: item.filename ? String(item.filename) : undefined,
        };
      })
    );
  }

  uploadFileWithProgress(
    groupName: string,
    file: File,
    path = '',
    root: 'personal' | 'group' = 'personal'
  ): Observable<HttpEvent<unknown>> {
    const form = new FormData();
    form.append('group_name', groupName);
    form.append('file', file);
    form.append('root', root);
    const normalizedPath = (path || '').trim();
    if (normalizedPath) {
      form.append('path', normalizedPath);
    }
    // HTML 文件需要指定 content_type，确保 S3 按 text/html 提供
    const contentType = this.resolveContentType(file.name);
    if (contentType) {
      form.append('content_type', contentType);
    }

    return this.http.postRaw(`${this.base}/agent/s3-browser/upload`, form, undefined, undefined, {
      skipTransformData: true,
      observe: 'events',
      reportProgress: true,
    }) as Observable<HttpEvent<unknown>>;
  }

  uploadFilesWithRelativePathsWithProgress(
    groupName: string,
    entries: S3BrowserBatchUploadEntry[],
    path = '',
    root: 'personal' | 'group' = 'personal'
  ): Observable<HttpEvent<unknown>> {
    const form = new FormData();
    form.append('group_name', groupName);
    form.append('root', root);

    const normalizedPath = (path || '').trim();
    if (normalizedPath) {
      form.append('path', normalizedPath);
    }

    for (const entry of entries) {
      form.append('files', entry.file);
      form.append('relative_paths', entry.relativePath);
      // 每个文件对应一个 content_type（顺序匹配），无需指定时传空字符串
      form.append('content_types', this.resolveContentType(entry.file.name) || '');
    }

    return this.http.postRaw(`${this.base}/agent/s3-browser/upload`, form, undefined, undefined, {
      skipTransformData: true,
      observe: 'events',
      reportProgress: true,
    }) as Observable<HttpEvent<unknown>>;
  }

  moveToGroup(groupName: string, path: string, type: 'file' | 'dir', force = false): Observable<S3BrowserMoveToGroupResponse> {
    const data: Record<string, string | boolean> = {
      groupName,
      path: (path || '').trim(),
      type,
      force,
    };

    return (this.http.post(`${this.base}/agent/s3-browser/move-to-group`, data) as Observable<unknown>).pipe(
      map((res) => {
        const item = res && typeof res === 'object' ? (res as Record<string, unknown>) : {};
        const conflicting = item.conflictingKeys;
        return {
          copiedCount: typeof item.copiedCount === 'number' ? item.copiedCount : 0,
          destinationPrefix: item.destinationPrefix ? String(item.destinationPrefix) : undefined,
          conflict: typeof item.conflict === 'boolean' ? item.conflict : undefined,
          conflictingKeys: Array.isArray(conflicting) ? conflicting.map((value) => String(value)) : undefined,
          message: item.message ? String(item.message) : undefined,
        };
      })
    );
  }

  /**
   * 根据文件扩展名推断需要显式指定的 Content-Type。
   * 仅返回 S3 默认推断可能不正确的类型（如 .html），
   * 其他类型返回空字符串，由 S3/后端自动推断。
   */
  private resolveContentType(filename: string): string {
    const ext = (filename || '').split('.').pop()?.toLowerCase();
    switch (ext) {
      case 'html':
      case 'htm':
        return 'text/html';
      case 'css':
        return 'text/css';
      case 'js':
        return 'application/javascript';
      case 'json':
        return 'application/json';
      case 'svg':
        return 'image/svg+xml';
      case 'xml':
        return 'application/xml';
      default:
        return '';
    }
  }

  /**
   * 工作区图片 URL 解析缓存。
   * key: `${root}::${groupName}::${workspacePath}`，value: 解析后的签名 URL。
   * 永久缓存；若签名 URL 过期导致 <img> error，调用方应清除缓存并重试。
   */
  private workspaceImageUrlCache = new Map<string, string>();

  /**
   * 解析工作区图片路径为签名 URL。
   * 优先从缓存读取；缓存未命中时调用 getFile 接口获取。
   * @param groupName 工作区组名
   * @param workspacePath 工作区相对路径，如 "lhq_Test/00001-1436735470.png"
   * @param root 'group'（组目录，默认）或 'personal'（个人目录）
   * @returns 签名 URL 的 Promise；解析失败时 reject
   */
  resolveWorkspaceImageUrl(groupName: string, workspacePath: string, root: 'group' | 'personal' = 'group'): Promise<string> {
    const cacheKey = `${root}::${groupName}::${workspacePath}`;
    const cached = this.workspaceImageUrlCache.get(cacheKey);
    if (cached) {
      return Promise.resolve(cached);
    }
    return new Promise((resolve, reject) => {
      this.getFile(groupName, workspacePath, root).subscribe({
        next: (data) => {
          if (data.url) {
            this.workspaceImageUrlCache.set(cacheKey, data.url);
            resolve(data.url);
          } else {
            reject(new Error('No URL in response'));
          }
        },
        error: (err) => reject(err),
      });
    });
  }

  /**
   * 清除工作区图片 URL 缓存（如签名 URL 过期时调用）。
   */
  clearWorkspaceImageUrlCache(groupName?: string, workspacePath?: string, root?: 'group' | 'personal'): void {
    if (groupName && workspacePath) {
      const r = root ?? 'group';
      this.workspaceImageUrlCache.delete(`${r}::${groupName}::${workspacePath}`);
    } else {
      this.workspaceImageUrlCache.clear();
    }
  }
}
