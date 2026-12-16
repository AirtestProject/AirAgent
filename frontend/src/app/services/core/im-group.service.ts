import { Injectable } from '@angular/core';
import { HttpErrorResponse } from '@angular/common/http';
import { Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from './httpClient.service';

/** Redmine 工单成员 */
export interface RedmineTicketMember {
  email: string;
  name: string;
  /** 字段含义，如"指派给" */
  field: string;
}

/** GET /bots/sessions/{id}/redmine-ticket 响应（已驼峰化） */
export interface RedmineTicket {
  issueId: string;
  host: string;
  sourceUrl: string;
  title: string;
  members: RedmineTicketMember[];
  /** enriched / pending 等 */
  enrichmentStatus: string;
}

/** GET /bots/sessions/{id}/Im-group 响应（已驼峰化） */
export interface ImGroupInfo {
  /** 已建群则非空，未建群为 null */
  imGroupId: string | null;
  groupName?: string;
  status?: string;
  mode?: string;
  members?: Array<{ email: string; success: boolean; failReason: string }>;
  lastContextMsgId?: string;
  createdAt?: string;
  doneAt?: string | null;
  lastResumedAt?: string | null;
}

/** POST /bots/sessions/{id}/create-Im-group 响应（已驼峰化） */
export interface CreateImGroupResponse {
  created: boolean;
  imGroupId?: string;
  groupName?: string;
  status?: string;
  members?: Array<{ email: string; success: boolean; failReason: string }>;
  archiveAt?: string;
  /** created=false 时的失败原因 code */
  message?: string;
  /** created=false 时若群已存在，后端回传的已有群信息 */
  group?: {
    imGroupId: string;
    groupName: string;
    status?: string;
    mode?: string;
    members?: Array<{ email: string; success: boolean; failReason: string }>;
  };
}

/**
 * Im 澄清群相关接口。
 * 端点：/bots/sessions/{session_id}/redmine-ticket、/create-Im-group
 * 依赖 HttpClientService 自动 snake_case ↔ camelCase 转换。
 */
@Injectable({ providedIn: 'root' })
export class ImGroupService {
  private readonly base = `${environment.serverHost}/bots/sessions`;

  constructor(private http: HttpClientService) {}

  /** 获取 Redmine 工单预览（含成员列表） */
  getRedmineTicket(sessionId: string): Observable<RedmineTicket> {
    return this.http.get(`${this.base}/${sessionId}/redmine-ticket`) as Observable<RedmineTicket>;
  }

  /** 按 url 同步刷新 Redmine 工单（成员以最新返回为准） */
  refreshRedmineTicket(sessionId: string, url: string): Observable<RedmineTicket> {
    return this.http.post(`${this.base}/${sessionId}/redmine-ticket/refresh`, { url }) as Observable<RedmineTicket>;
  }

  /** 查询当前 session 是否已建 Im 群（未建群返回 404 或 ImGroupId 为 null） */
  getImGroup(sessionId: string): Observable<ImGroupInfo> {
    return this.http.get(`${this.base}/${sessionId}/im-group`) as Observable<ImGroupInfo>;
  }

  /** 创建 Im 讨论群，仅传 emails */
  createImGroup(sessionId: string, emails: string[]): Observable<CreateImGroupResponse> {
    return this.http.post(`${this.base}/${sessionId}/create-im-group`, { emails }) as Observable<
      CreateImGroupResponse
    >;
  }

  /** 从 HTTP/普通错误中提取可读文案，供调用方 message 提示 */
  static extractErrorMessage(err: unknown): string {
    if (err instanceof HttpErrorResponse) {
      if (err.error) {
        if (typeof err.error === 'string') return err.error;
        if (typeof err.error === 'object') {
          const e = err.error as Record<string, unknown>;
          if (typeof e['message'] === 'string') return e['message'];
          if (typeof e['error'] === 'string') return e['error'];
          if (typeof e['detail'] === 'string') return e['detail'];
        }
      }
      return err.message || `请求失败（${err.status}）`;
    }
    if (err instanceof Error) return err.message;
    return '请求失败，请稍后重试';
  }
}
