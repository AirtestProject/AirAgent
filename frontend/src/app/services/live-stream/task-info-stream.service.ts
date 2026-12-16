import { Injectable } from '@angular/core';
import { Subject } from 'rxjs';

export interface TaskInfoStreamData {
  sessionId: string;
  /** 上下文用：所属 workflow run（一个 run 可对应多个 stream） */
  runId?: string;
  /** 可选展示标签（来自 TaskInfo info.label），优先用于 UI tab 标题 */
  label?: string;
  /** 直播中：WHEP 流地址 */
  liveStreamUrl?: string;
  /** 已结束：录像地址 */
  videoUrl?: string;
  /** 流异常中断 / 无录像 */
  error?: boolean;
}

@Injectable({
  providedIn: 'root'
})
export class TaskInfoStreamService {
  /** key = stream，全局唯一身份标识 */
  private readonly stateMap = new Map<string, TaskInfoStreamData>();

  /** 每当某个 stream 的流状态发生变化时，向外 emit 该 stream */
  readonly changed$ = new Subject<string>();

  setLive(stream: string, sessionId: string, runId: string | undefined, liveStreamUrl: string, label?: string): void {
    this.stateMap.set(stream, { sessionId, runId, label: label || undefined, liveStreamUrl, videoUrl: undefined, error: false });
    this.changed$.next(stream);
  }

  setVideo(stream: string, sessionId: string, runId: string | undefined, videoUrl: string, label?: string): void {
    // 保留已有 label（stop 事件可能不带 label，但 start 已存过）
    const existing = this.stateMap.get(stream);
    this.stateMap.set(stream, { sessionId, runId, label: label || existing?.label || undefined, liveStreamUrl: undefined, videoUrl, error: false });
    this.changed$.next(stream);
  }

  setError(stream: string, sessionId: string, runId: string | undefined, label?: string): void {
    const existing = this.stateMap.get(stream);
    this.stateMap.set(stream, { sessionId, runId, label: label || existing?.label || undefined, liveStreamUrl: undefined, videoUrl: undefined, error: true });
    this.changed$.next(stream);
  }

  getState(stream: string): TaskInfoStreamData | undefined {
    return this.stateMap.get(stream);
  }

  /** 返回某 session 下所有 stream 的流状态（用于会话切换后恢复） */
  getStatesBySession(sessionId: string): Map<string, TaskInfoStreamData> {
    const result = new Map<string, TaskInfoStreamData>();
    this.stateMap.forEach((data, stream) => {
      if (data.sessionId === sessionId) {
        result.set(stream, data);
      }
    });
    return result;
  }
}
