import { Injectable } from '@angular/core';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';
import { WebSocketService } from '../core/web-socket.service';
import { Observable, of } from 'rxjs';
import { catchError, map, switchMap, take, tap } from 'rxjs/operators';
import { SessionAttachmentItem } from '@domain/chat-file';
import { parseSessionMeta, SessionMeta } from '@domain/session-meta/session-meta';
import { resolveFeedbackEnv } from './feedback-snapshot-cache.service';

const sessionListUrl = `${environment.serverHost}/agent/chat-session`;
const sessionDetailUrl = `${environment.serverHost}/agent/chat-session/runs`;
const sessionAttachmentUrl = `${environment.serverHost}/agent/session-attachment`;
const sessionFunctionUrl = `${environment.serverHost}/agent/session-function`;

/** GET /agent/chat-session/runs 失败提示：403 无权限，其余（含 404）保持原文案 */
export function resolveSessionRunsErrorMessage(err: unknown): string {
  const status = (err as { status?: number } | null)?.status;
  if (status === 403) {
    return '无权限访问该session，请通过session分享链接查看';
  }
  return '会话详情加载失败，请稍后重试';
}

@Injectable({
  providedIn: 'root',
})
export class MultiAgentService {
  constructor(
    private http: HttpClientService,
    private webSocketService: WebSocketService,
  ) {}

  getSessionList(params): Observable<any> {
    return this.http.get(sessionListUrl, params);
  }

  /**
   * 会话 rundetail。先 join-session-group，再 GET，
   * 避免会话已完结但异步任务仍在跑时，后续 AsyncJob 推送进不了这个 session。
   */
  getSessionDetail(sessionId: string, groupCode: string): Observable<any> {
    return this.joinSessionGroup(sessionId).pipe(
      switchMap(() => this.http.get(`${sessionDetailUrl}?session_id=${sessionId}&group_name=${groupCode}`)),
    );
  }

  /**
   * 会话维度附件列表（与历史消息 runId 关联，异步加载）
   * GET /agent/session-attachment?session=&group_name=&share_token=
   */
  getSessionAttachments(sessionId: string, groupCode: string, shareToken?: string): Observable<SessionAttachmentItem[]> {
    const params: Record<string, string> = {
      sessionId: sessionId,
      groupName: groupCode,
    };
    if (shareToken) params.shareToken = shareToken;
    return this.http.get(sessionAttachmentUrl, params);
  }

  /**
   * 会话维度、与 workflow run 绑定的 function/skill 列表（异步加载，失败不影响历史首屏）
   * GET /agent/session-function?session_id=&share_token=
   */
  getSessionFunction(sessionId: string, groupCode: string, shareToken?: string): Observable<unknown> {
    const params: Record<string, string> = { session_id: sessionId, group_name: groupCode };
    if (shareToken) params.share_token = shareToken;
    return this.http.get(sessionFunctionUrl, params);
  }

  deleteSession(sessionId: string, groupCode: string): Observable<any> {
    return this.http.post(`${sessionListUrl}/delete`, { session_ids: [sessionId], group_name: groupCode });
  }

  /** 批量删除会话（复用同一接口，传多个 session_ids） */
  batchDeleteSessions(sessionIds: string[], groupCode: string): Observable<any> {
    return this.http.post(`${sessionListUrl}/delete`, { session_ids: sessionIds, group_name: groupCode });
  }

  /**
   * 置顶 / 取消置顶会话
   * POST /agent/chat-session/pin
   */
  pinSession(sessionId: string, groupCode: string, pinned: boolean): Observable<any> {
    return this.http.post(`${sessionListUrl}/pin`, { session_id: sessionId, group_name: groupCode, pinned });
  }

  /**
   * 切换 session 可见范围
   * POST /agent/chat-session/scope
   */
  updateSessionScope(sessionId: string, scope: 'private' | 'project'): Observable<any> {
    return this.http.post(`${sessionListUrl}/scope`, { sessionId, scope });
  }

  /**
   * 更新会话标题
   */
  updateSessionTitle(sessionId: string, title: string): Observable<any> {
    return this.http.post(`${sessionListUrl}/title`, { sessionId, title });
  }

  /**
   * 获取会话分享 token
   * POST /agent/shared-token
   */
  getSharedToken(sessionId: string): Observable<any> {
    return this.http.post(`${environment.serverHost}/agent/shared-toekn`, { session_id: sessionId });
  }

  /**
   * 会话元数据。和 rundetail 一起请求。
   * 普通会话带 group_name；分享会话带 share_token（与 runs 一致，此时不带 group_name）。
   * 失败时返回 null，不挡住详情渲染。
   */
  getSessionMeta(sessionId: string, groupCode: string, shareToken?: string): Observable<SessionMeta | null> {
    const params: Record<string, string> = { session_id: sessionId };
    if (shareToken) {
      params.share_token = shareToken;
    } else if (groupCode) {
      params.group_name = groupCode;
    }
    return this.http.get(`${environment.serverHost}/agent/chat-session/session-meta`, params).pipe(
      map((res) => parseSessionMeta(res)),
      catchError((err) => {
        console.warn('[MultiAgent] session-meta 加载失败', err);
        return of(null);
      }),
    );
  }

  /**
   * 通过分享 token 获取 session 详情（带 share_token 的请求返回 dict，含 title / sessionId / data）
   * GET /agent/chat-session/runs?session_id={sessionId}&share_token={shareToken}
   */
  getSharedSessionDetail(sessionId: string, shareToken: string, groupCode: string): Observable<any> {
    return this.joinSessionGroup(sessionId).pipe(
      switchMap(() =>
        this.http.get(`${sessionDetailUrl}?session_id=${sessionId}&share_token=${shareToken}&group_name=${groupCode}`),
      ),
    );
  }

  /**
   * 进入某个 session 的 WS 组。chat 已连接则立刻发；正在连接则等 onopen 再发；
   * 当前页没有 chat 连接（如未建连的内嵌页）则直接放行，不挡住 rundetail。
   */
  private joinSessionGroup(sessionId: string): Observable<void> {
    const id = (sessionId ?? '').trim();
    if (!id) return of(undefined);

    const send = () => {
      if (!this.webSocketService.isConnected('chat')) return;
      try {
        this.webSocketService.sendMessage(
          'chat',
          JSON.stringify({ action: 'join-session-group', session_id: id }),
        );
      } catch (err) {
        console.warn('[MultiAgent] join-session-group 发送失败', err);
      }
    };

    if (this.webSocketService.isConnected('chat')) {
      send();
      return of(undefined);
    }
    if (this.webSocketService.isChatConnecting()) {
      return this.webSocketService.connected('chat').pipe(
        take(1),
        tap(() => send()),
        map(() => undefined),
      );
    }
    return of(undefined);
  }

  /**
   * 提交一键反馈
   * POST /agent/user-feedback
   */
  submitUserFeedback(
    content: string,
    sessionId?: string,
    groupName?: string,
    snapshotFileName?: string,
    images?: string[],
  ): Observable<any> {
    return this.http.post(`${environment.serverHost}/agent/user-feedback`, {
      content,
      sessionId,
      groupName,
      extraData: {
        filename: snapshotFileName ?? '',
        env: resolveFeedbackEnv(),
        images: images?.length ? images : undefined,
      },
    });
  }

  /**
   * 用户标记触发的 Im 通知
   * POST /agent/user-feedback
   * extra_data 仅传 label（WS payload.label 原样）
   */
  submitUserMarkFeedback(params: {
    content: string;
    label: string;
    sessionId?: string;
    groupName?: string;
  }): Observable<any> {
    return this.http.post(`${environment.serverHost}/agent/user-feedback`, {
      content: params.content,
      sessionId: params.sessionId,
      groupName: params.groupName,
      extraData: {
        label: params.label,
      },
    });
  }

  /**
   * 用户反馈列表（分页）
   * GET /agent/user-feedback?group_name=&limit=&offset=
   */
  getUserFeedbackList(params: { groupName?: string; limit?: number; offset?: number }): Observable<any> {
    return this.http.get(`${environment.serverHost}/agent/user-feedback`, params);
  }
}
