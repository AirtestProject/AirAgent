import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

/** 单条审核记录（对应后端 entries[] 的一项，已驼峰化） */
export interface KbReviewEntry {
  id: number;
  s3Path: string;
  etag: string;
  reviewStatus: 'pending' | 'approved' | 'rejected';
  reviewStatusDisplay: string;
  preReviewStatus: string;
  llmHint: string;
  collectedAt: string;
  updatedAt: string;
}

/** 按提交人分组的审核条目 */
export interface KbReviewSubmitter {
  username: string;
  userDisplay: string;
  entries: KbReviewEntry[];
}

/** /knowledge/personal-kb/preview 响应 */
export interface KbReviewPreviewResponse {
  s3Path: string;
  fullKey: string;
  content: string;
}

/** /knowledge/personal-kb/reviews 响应 */
export interface KbReviewListResponse {
  results: KbReviewSubmitter[];
  count: number;
}

/** 审核卡四格统计 */
export interface KbReviewCardStats {
  added: number;
  modified: number;
  deleted: number;
  approved: number;
  rejected: number;
  pending: number;
  total: number;
}

/** 审核卡 lastActivity（仅审核卡用，区别于普通 TaskSession.lastActivity） */
export interface KbReviewCardActivity {
  stats?: KbReviewCardStats;
  directoryPath?: string;
  kbSessionId?: string;
  kbTriggerBy?: string;
  kbTrigger?: string;
  reviews?: unknown[];
}

/** /knowledge/dashboard-cards 响应中的单张卡片（对齐 TaskSession 结构） */
export interface KbDashboardCard {
  id: number | null;
  userDisplayName: string;
  isPinned: boolean;
  isEditable: boolean;
  imGroup: { imGroupId: string; groupName: string; status: string } | null;
  sessionId: string;
  runId: string | null;
  agnoUserId: string | null;
  firstMessage: string;
  title: string;
  agent: string | null;
  createdAt: string;
  updatedAt: string;
  deleted: boolean;
  taskType: string | null;
  sessionType: string;
  trigger: string;
  model: string | null;
  scope: string;
  sharedUsernames: string[];
  /** 'REVIEW' | 'completed'（后端大写 REVIEW，前端 status 映射时统一小写） */
  status: string;
  lastActivity?: KbReviewCardActivity | null;
  agentNames?: string[];
  statusTs?: string | null;
  triggerSource?: string;
  relatedPerson?: string[];
  notifier?: string[];
  endAt?: string | null;
  lastNotifiedReviewTs?: string | null;
  redmineIssueId?: number | null;
  user?: number;
  group?: number;
}

/** /knowledge/dashboard-cards 响应 */
export interface KbDashboardCardsResponse {
  cards: KbDashboardCard[];
  count: number;
}

/**
 * 知识库入库审核相关接口。
 *
 * - `getReviews(groupName, status?)`：拉取待审条目列表（按提交人分组），供 kb-review-detail 左侧树渲染。
 * - `submitReviews(groupName, ids, action, rejectReason?)`：批量审核通过/拒绝（POST /knowledge/personal-kb/reviews）。
 *
 * HttpClientService 会自动把 camelCase 参数名 / body key 转为 snake_case
 * （groupName → group_name、rejectReason → reject_reason）。
 */
@Injectable({ providedIn: 'root' })
export class KbReviewService {
  private base = (environment.serverHost ?? '').replace(/\/$/, '');

  constructor(private http: HttpClientService) {}

  /**
   * 拉取审核列表（GET /knowledge/personal-kb/reviews）。
   *
   * @param groupName 项目组名称（必填，对应 query 参数 group_name）
   * @param status 筛选 review_status 值（默认后端取 pending）
   */
  getReviews(groupName: string, status?: 'pending' | 'approved' | 'rejected'): Observable<KbReviewListResponse> {
    const params: Record<string, string> = { groupName };
    if (status) params['status'] = status;
    return this.http.get(`${this.base}/knowledge/personal-kb/reviews`, params) as Observable<KbReviewListResponse>;
  }

  /**
   * 批量审核决策（POST /knowledge/personal-kb/reviews）。
   *
   * 通过/拒绝一批 PersonalKBEntry。HttpClientService 会自动把 camelCase body key
   * 转为 snake_case（groupName → group_name、rejectReason → reject_reason）。
   *
   * @param groupName 项目组名称（必填）
   * @param ids PersonalKBEntry ID 列表（必填）
   * @param action `'approved'` 或 `'rejected'`
   * @param rejectReason 拒绝理由（仅 rejected 时有意义）
   * @returns `{ updatedCount: number }`（后端 updated_count，已驼峰化）
   */
  submitReviews(
    groupName: string,
    ids: number[],
    action: 'approved' | 'rejected',
    rejectReason?: string,
  ): Observable<{ updatedCount: number }> {
    const body: Record<string, unknown> = { groupName, ids, action };
    if (action === 'rejected' && rejectReason) body['rejectReason'] = rejectReason;
    return this.http.post(`${this.base}/knowledge/personal-kb/reviews`, body) as Observable<{ updatedCount: number }>;
  }

  /**
   * 预览个人知识库文件内容（GET /knowledge/personal-kb/preview）。
   *
   * @param groupName 项目组名称（必填，对应 query 参数 group_name）
   * @param s3Path PersonalKBEntry 的 s3_path（如 `mygroup/docs/design.md`）
   */
  previewFile(groupName: string, s3Path: string): Observable<KbReviewPreviewResponse> {
    const params: Record<string, string> = { groupName, s3Path };
    return this.http.get(`${this.base}/knowledge/personal-kb/preview`, params) as Observable<KbReviewPreviewResponse>;
  }

  /**
   * 拉取任务大盘审核卡片（GET /knowledge/dashboard-cards）。
   *
   * 返回两种卡片：个人收录审核 + 管线编译审核，格式对齐 TaskSession。
   *
   * @param groupName 项目组名称（必填，对应 query 参数 group_name）
   * @param relatedMe true 时只返回当前用户有权限审核的卡片（默认 false）
   */
  getDashboardCards(groupName: string, relatedMe = false): Observable<KbDashboardCardsResponse> {
    const params: Record<string, string> = { groupName, relatedMe: String(relatedMe) };
    return this.http.get(`${this.base}/knowledge/dashboard-cards`, params) as Observable<KbDashboardCardsResponse>;
  }
}
