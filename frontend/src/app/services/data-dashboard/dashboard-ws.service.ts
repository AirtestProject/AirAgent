/**
 * 监听 stats 通道中数据看板实时更新事件：DashBoradDataUpdate
 * 订阅 WebSocketService 的 stats 通道消息流（ws/agent/{group}/stats/）。
 */
import { Injectable } from '@angular/core';
import { Subject, Subscription } from 'rxjs';
import { WebSocketService } from '../core/web-socket.service';

/** WS 原始消息格式 */
interface DashboardWsRawMessage {
  event: string;
  /** 数据维度，如 "platform" / "department:营销部" / "group:project_alpha" */
  scope?: string;
  /** 展示用标签，如 "platform" / "营销部" / "project_alpha" */
  scope_label?: string;
  overview?: {
    realtime_sessions?: number;
    today_peak_sessions?: number;
  };
  project_usage?: {
    /** key = 部门名, value = 实时活跃 Agent 数 */
    dept_active_agents?: Record<string, number>;
  };
}

/** 数据维度类型：platform=平台总览 / department=二级部门 / group=项目组 */
export type DashboardScopeType = 'platform' | 'department' | 'group';

/** 标准化后的更新事件 */
export interface DashboardUpdateEvent {
  /** 原始 scope 字符串，如 "platform" / "department:营销部" / "group:project_alpha" */
  scope: string;
  /** 维度类型 */
  scopeType: DashboardScopeType;
  /** 维度标识：platform 为空串；department=部门名；group=项目组名 */
  scopeId: string;
  /** 展示用标签，如 "platform" / "营销部" / "project_alpha" */
  scopeLabel: string;
  overview?: {
    realtimeSessions: number;
    todayPeakSessions: number;
  };
  deptActiveAgents?: Record<string, number>;
}

const L3_PIPELINES_SYNC_COMPLETE_EVENT = 'l3_pipelines_sync_complete';

interface L3PipelinesSyncCompleteRawMessage {
  event: string;
  task_id?: string;
  results?: {
    group_name: string;
    period: number | string;
    ok: boolean;
    pipelines?: number;
    detail?: string;
  }[];
}

/** 单个「项目组 + 周期」的同步结果 */
export interface L3PipelinesSyncResult {
  groupName: string;
  period: string;
  ok: boolean;
  /** 成功时同步到的管线数 */
  pipelines?: number;
  /** 失败原因 */
  detail?: string;
}

export interface L3PipelinesSyncCompleteEvent {
  taskId: string;
  results: L3PipelinesSyncResult[];
}

@Injectable({ providedIn: 'root' })
export class DashboardWsService {
  /** 数据看板实时更新事件流 */
  readonly dashboardUpdate$ = new Subject<DashboardUpdateEvent>();
  /** L3 管线异步同步完成事件流（stats 通道 event = l3_pipelines_sync_complete） */
  readonly l3PipelinesSyncComplete$ = new Subject<L3PipelinesSyncCompleteEvent>();

  private subscriptions = new Subscription();
  private isStarted = false;

  constructor(private readonly webSocketService: WebSocketService) {}

  /** 开始监听 WS 消息（幂等，多次调用安全） */
  start(): void {
    if (this.isStarted) return;
    this.isStarted = true;
    this.subscriptions.add(this.webSocketService.messages('stats').subscribe((msg: unknown) => this.handleMessage(msg)));
  }

  /** 停止监听并清理订阅 */
  stop(): void {
    if (!this.isStarted) return;
    this.isStarted = false;
    this.subscriptions.unsubscribe();
    this.subscriptions = new Subscription();
  }

  private handleMessage(message: unknown): void {
    if (!message || typeof message !== 'object') return;
    const raw = message as DashboardWsRawMessage;
    if (raw.event === L3_PIPELINES_SYNC_COMPLETE_EVENT) {
      this.handleL3SyncComplete(message as L3PipelinesSyncCompleteRawMessage);
      return;
    }
    if (raw.event !== 'DashBoradDataUpdate') return;

    const { type, id } = this.parseScope(raw.scope);
    const event: DashboardUpdateEvent = {
      scope: raw.scope ?? 'platform',
      scopeType: type,
      scopeId: id,
      scopeLabel: raw.scope_label ?? '',
    };

    if (raw.overview) {
      const o = raw.overview;
      event.overview = {
        realtimeSessions: o.realtime_sessions ?? 0,
        todayPeakSessions: o.today_peak_sessions ?? 0,
      };
    }

    if (raw.project_usage?.dept_active_agents) {
      event.deptActiveAgents = raw.project_usage.dept_active_agents;
    }

    this.dashboardUpdate$.next(event);
  }

  private handleL3SyncComplete(raw: L3PipelinesSyncCompleteRawMessage): void {
    if (!raw.task_id) return;
    this.l3PipelinesSyncComplete$.next({
      taskId: raw.task_id,
      results: (raw.results ?? []).map(item => ({
        groupName: item.group_name,
        period: String(item.period),
        ok: !!item.ok,
        pipelines: item.pipelines,
        detail: item.detail,
      })),
    });
  }

  /** 解析 scope 字符串为「类型 + 标识」，无法识别时回退到 platform */
  private parseScope(scope: string | undefined): { type: DashboardScopeType; id: string } {
    if (!scope) return { type: 'platform', id: '' };
    const idx = scope.indexOf(':');
    if (idx === -1) return { type: 'platform', id: '' };
    const prefix = scope.slice(0, idx);
    const id = scope.slice(idx + 1);
    if (prefix === 'department') return { type: 'department', id };
    if (prefix === 'group') return { type: 'group', id };
    return { type: 'platform', id: '' };
  }
}
