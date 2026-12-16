import { Injectable } from '@angular/core';
import { Observable, Subject } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

export interface KnowledgeReviewItem {
  id: number;
  path: string;
  mode: 'added' | 'modified' | 'deleted';
  diff: string;
  status: 'approved' | 'rejected' | 'pending';
  decidedReason: string;
  submitted: boolean;
  reviewSessionId: string;
  adminsSnapshot: Array<{ email?: string; username?: string; lastName?: string }>;
  createAt: string;
  updateAt: string;
  group: number;
  updateBy: number;
  updateByUsername?: string;
  directory: number;
}

export interface KnowledgeReviewPanelData {
  title: string;
  sessionId: string;
  reviews: KnowledgeReviewItem[];
  /** 审核是否有效（false 表示已过期） */
  active?: boolean;
}

export interface ReviewDecisionPayload {
  status: 'approved' | 'rejected';
  decided_reason?: string;
  group_name?: string;
}

/** WS 推送的审核状态更新事件 */
export interface ReviewStatusUpdatedEvent {
  sessionId: string;
  updatedCount: number;
  reviews: Array<{
    id: number;
    group: number;
    path: string;
    mode: string;
    diff: string;
    status: 'approved' | 'rejected' | 'pending';
    decidedReason: string;
    updateBy: number;
    updateByUsername: string;
    createAt: string;
    updateAt: string;
  }>;
}

/** WS 推送的审核 session 过期事件 */
export interface ReviewSessionSupersededEvent {
  sessionId: string;
  active: boolean;
}

const reviewBaseUrl = `${environment.serverHost}/knowledge/reviews`;

@Injectable({
  providedIn: 'root',
})
export class KnowledgeReviewService {
  /** WS 推送的审核状态实时更新流 */
  private _reviewStatusUpdated$ = new Subject<ReviewStatusUpdatedEvent>();
  readonly reviewStatusUpdated$ = this._reviewStatusUpdated$.asObservable();

  /** WS 推送的审核 session 过期事件 */
  private _reviewSessionSuperseded$ = new Subject<ReviewSessionSupersededEvent>();
  readonly reviewSessionSuperseded$ = this._reviewSessionSuperseded$.asObservable();

  constructor(private http: HttpClientService) {}

  /** 由 WS 服务调用，发布审核状态变更事件 */
  emitReviewStatusUpdated(event: ReviewStatusUpdatedEvent): void {
    this._reviewStatusUpdated$.next(event);
  }

  /** 由 WS 服务调用，发布审核 session 过期事件 */
  emitReviewSessionSuperseded(event: ReviewSessionSupersededEvent): void {
    this._reviewSessionSuperseded$.next(event);
  }

  /** 单条审核通过/拒绝 */
  reviewItem(id: number, payload: ReviewDecisionPayload): Observable<any> {
    return this.http.patch(`${reviewBaseUrl}/${id}`, payload);
  }

  /** 批量审核通过 */
  batchApprove(ids: number[], groupName: string, sessionId: string): Observable<any> {
    return this.http.post(`${reviewBaseUrl}/batch_decide`, {
      ids,
      status: 'approved',
      group_name: groupName,
      session_id: sessionId,
    });
  }

  /** 批量审核拒绝 */
  batchReject(ids: number[], groupName: string, sessionId: string, reason?: string): Observable<any> {
    return this.http.post(`${reviewBaseUrl}/batch_decide`, {
      ids,
      status: 'rejected',
      decided_reason: reason || '',
      group_name: groupName,
      session_id: sessionId,
    });
  }
}
