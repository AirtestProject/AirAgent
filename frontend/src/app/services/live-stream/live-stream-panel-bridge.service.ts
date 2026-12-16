import { Injectable, OnDestroy, inject } from '@angular/core';
import { Subscription } from 'rxjs';
import { distinctUntilChanged, map } from 'rxjs/operators';
import { TaskInfoStreamService } from './task-info-stream.service';
import { AgentChatStateService } from '../chat/agent-chat-state.service';
import { LiveStreamPanelStore } from './live-stream-panel.store';

/**
 * 将 TaskInfoStreamService 和 AgentChatStateService 的状态变化同步到 LiveStreamPanelStore。
 * 由 AppComponent 构造函数注入以激活单例。
 */
@Injectable({ providedIn: 'root' })
export class LiveStreamPanelBridgeService implements OnDestroy {
  private taskInfoStream = inject(TaskInfoStreamService);
  private chatState = inject(AgentChatStateService);
  private store = inject(LiveStreamPanelStore);
  private subs: Subscription[] = [];

  constructor() {
    // 同步推流状态（只处理当前 session 的消息，其他 session 忽略）
    this.subs.push(
      this.taskInfoStream.changed$.subscribe((stream) => {
        const data = this.taskInfoStream.getState(stream);
        if (!data) return;
        // 忽略非当前 session 的推流消息
        if (data.sessionId !== this.store.activeSessionId()) return;

        if (data.liveStreamUrl) {
          this.store.setLive(stream, data.sessionId, data.runId, data.label);
        } else if (data.videoUrl) {
          this.store.setVideo(stream, data.sessionId, data.runId, data.videoUrl, data.label);
        } else if (data.error) {
          this.store.setError(stream, data.sessionId, data.runId, data.label);
        }
      })
    );

    // 同步当前活跃 session（session 切换时同步 activeSessionId）
    // 同时扫描 TaskInfoStreamService 里已存在的该 session 流，
    // 补处理在 activeSessionId 更新前就到达的 TaskInfo 消息（竞态兜底）
    this.subs.push(
      this.chatState.state$
        .pipe(
          map((s) => s.sessionId),
          distinctUntilChanged()
        )
        .subscribe((sessionId) => {
          this.store.setActiveSessionId(sessionId);

          // 补处理：扫描已知的该 session 推流状态（兜底竞态）
          if (sessionId) {
            const existing = this.taskInfoStream.getStatesBySession(sessionId);
            existing.forEach((data, stream) => {
              if (data.liveStreamUrl) {
                this.store.setLive(stream, data.sessionId, data.runId, data.label);
              } else if (data.videoUrl) {
                this.store.setVideo(stream, data.sessionId, data.runId, data.videoUrl, data.label);
              } else if (data.error) {
                this.store.setError(stream, data.sessionId, data.runId, data.label);
              }
            });
          }
        })
    );
  }

  ngOnDestroy(): void {
    this.subs.forEach((s) => s.unsubscribe());
  }
}
