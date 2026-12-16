/**
 * 设备执行计划 / TestAgent 执行记录 - Service
 *
 * 职责：
 * - 通过 WebSocket 发送 `get-test-agent-executions` 订阅 + 拉列表
 * - 通过 HTTP 拉单条详情（含 xmind）
 * - 监听 WS reconnect → 自动重发订阅
 *
 * **不**直接处理 WS 接收事件 —— 入口在 AgentWsStreamService.handleWsMessage 路由到 store。
 */

import { Injectable, inject } from '@angular/core';
import { Observable, Subject, takeUntil } from 'rxjs';
import { catchError, tap } from 'rxjs/operators';
import { environment } from '../../../environments/environment';
import { TestAgentExecutionStore } from '../../agno-agent/store/test-agent-execution.store';
import { RawTestAgentExecution } from '@domain/test-agent';
import { HttpClientService } from '../core/httpClient.service';
import { WebSocketService } from '../core/web-socket.service';

@Injectable({ providedIn: 'root' })
export class TestAgentExecutionService {
  /** 当前订阅的 session_id；为 null 表示未订阅 */
  private currentSessionId: string | null = null;

  /** service 是 root singleton，destroy$ 只在 root injector teardown 时触发（即应用退出） */
  private readonly destroy$ = new Subject<void>();

  /** signalStore 工厂返回的类不能作为构造函数 DI token，使用 inject() */
  private readonly store = inject(TestAgentExecutionStore);

  constructor(
    private webSocketService: WebSocketService,
    private httpClient: HttpClientService
  ) {
    // 重连后自动重发订阅
    this.webSocketService.connected('chat').pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.sendListRequestIfReady();
    });
  }

  // ---------------------------------------------------------------------------
  // 列表 + 订阅
  // ---------------------------------------------------------------------------

  /**
   * 订阅指定 session 的 TestAgent 执行记录推送，并触发列表查询。
   *
   * 调用语义：
   * - 同一 sessionId 多次调用幂等（只更新 store + 重发 action）
   * - 切换到新 sessionId 时重置 store（旧 session 的数据丢弃）
   */
  subscribeSession(sessionId: string): void {
    if (!sessionId) return;
    const switching = this.currentSessionId !== sessionId;
    if (switching) {
      this.store.reset();
      this.currentSessionId = sessionId;
      this.store.setSessionId(sessionId);
    }
    this.store.setLoading(true);
    this.store.setLoadError(null);
    this.sendListRequestIfReady();
  }

  /** 取消订阅（清空 sessionId，但不主动通知后端 — 后端按 session 过期清理） */
  unsubscribe(): void {
    this.currentSessionId = null;
    this.store.reset();
  }

  /** 实际发送 get-test-agent-executions WS 消息（仅在 WS 已连接时） */
  private sendListRequestIfReady(): void {
    if (!this.currentSessionId) return;
    if (!this.webSocketService.isConnected('chat')) {
      // 等 connected('chat') 回调；此时 store.loading 已为 true
      return;
    }
    try {
      this.webSocketService.sendMessage(
        'chat',
        JSON.stringify({
          action: 'get-test-agent-executions',
          session_id: this.currentSessionId,
        })
      );
    } catch (err) {
      console.warn('[TestAgentExecutionService] sendMessage 失败', err);
      this.store.setLoading(false);
      this.store.setLoadError('实时连接异常，请稍后重试');
    }
  }

  // ---------------------------------------------------------------------------
  // 详情
  // ---------------------------------------------------------------------------

  /**
   * 拉取单条 execution 详情（含 xmind）
   *
   * @param testagentSessionId  前端 case id（用于回写 store）
   * @param dbId                数据库主键 id（HTTP path 参数）
   *
   * 注：使用 getRaw 保留 snake_case 原值，避免 _.camelCase 把 xmind 嵌套 key 转换破坏 mapper。
   */
  loadDetail(testagentSessionId: string, dbId: number): Observable<RawTestAgentExecution> {
    this.store.setDetailLoading(testagentSessionId, true);
    this.store.setDetailError(testagentSessionId, null);

    const url = `${environment.serverHost}/agent/test-agent-execution/${dbId}`;
    return this.httpClient.getRaw(url).pipe(
      tap((raw: RawTestAgentExecution) => {
        this.store.setDetail(testagentSessionId, raw ?? ({} as RawTestAgentExecution));
      }),
      catchError((err) => {
        const msg = err?.error?.message || err?.message || err?.statusText || '加载详情失败';
        this.store.setDetailLoading(testagentSessionId, false);
        this.store.setDetailError(testagentSessionId, msg);
        throw err;
      })
    );
  }
}
