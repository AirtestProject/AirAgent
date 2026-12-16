import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';
import { NotifyApiConfig } from '../../agno-agent/settings/task-notify-config/task-notify-config.component';

type NotifyConfigPayload = NotifyApiConfig;

export interface NotifyLogItem {
  id: number;
  executionId: string;
  eventType: string;
  targetType: string;
  target: string;
  configSource: string;
  status: 'success' | 'failed' | string;
  errorMessage?: string;
  sentAt: string;
}

export interface NotifyLogsResponse {
  count: number;
  results: NotifyLogItem[];
}

/**
 * 任务执行通知全局配置。
 * 对应后端：
 *   GET  /agent/notify-config/global
 *   PUT  /agent/notify-config/global
 *   GET  /agent/notify-config/logs?group_name=xxx
 */
@Injectable({ providedIn: 'root' })
export class NotifyConfigService {
  private readonly base = (environment.serverHost ?? '').replace(/\/$/, '');

  constructor(private readonly http: HttpClientService) {}

  /** 获取全局提醒配置 */
  getGlobal(groupName: string): Observable<NotifyApiConfig> {
    return this.http.get(`${this.base}/agent/notify-config/global`, { groupName }) as Observable<NotifyApiConfig>;
  }

  /** 保存全局提醒配置 */
  saveGlobal(groupName: string, payload: NotifyConfigPayload): Observable<void> {
    return this.http.put(`${this.base}/agent/notify-config/global`, payload, { groupName }) as Observable<void>;
  }

  /** 查看发送流水 */
  getLogs(groupName: string): Observable<NotifyLogsResponse> {
    return this.http.get(`${this.base}/agent/notify-config/logs`, { groupName }) as Observable<NotifyLogsResponse>;
  }
}
