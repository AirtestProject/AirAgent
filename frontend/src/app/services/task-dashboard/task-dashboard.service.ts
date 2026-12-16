import { Injectable } from '@angular/core';
import { Observable, forkJoin } from 'rxjs';
import { map } from 'rxjs/operators';
import * as _ from 'lodash';
import { HttpClientService } from '../core/httpClient.service';
import { TaskDashboardWsService } from './task-dashboard-ws.service';
import { environment } from '../../../environments/environment';
import {
  TaskSessionListResponse,
  TaskSessionStats,
  TaskDashboardFilters,
  TaskDashboardSnapshot,
} from '@domain/task-dashboard';

/** 团队成员 */
export interface TeamMember {
  username: string;
  displayName: string;
}

/** 执行 Agent 选项（数字员工 name + 展示名），用于「更多筛选」下拉 */
export interface AgentOption {
  name: string;
  displayName: string;
}

@Injectable({ providedIn: 'root' })
export class TaskDashboardService {
  private readonly baseUrl = `${environment.serverHost}/agent/chat-session`;

  /** 大盘页面快照缓存，跨路由保持状态 */
  private _snapshot: TaskDashboardSnapshot | null = null;

  get snapshot(): TaskDashboardSnapshot | null {
    return this._snapshot;
  }

  saveSnapshot(snapshot: TaskDashboardSnapshot): void {
    this._snapshot = snapshot;
  }

  clearSnapshot(): void {
    this._snapshot = null;
  }

  constructor(
    private http: HttpClientService,
    private wsService: TaskDashboardWsService
  ) {}

  /** 构建查询参数 */
  private buildParams(
    groupName: string,
    filters: TaskDashboardFilters,
    limit?: number,
    offset?: number,
    status?: string
  ): Record<string, string> {
    const params: Record<string, string> = {
      groupName: groupName,
    };

    if (filters.updatedAfter) params['updatedAfter'] = filters.updatedAfter;
    if (filters.updatedBefore) params['updatedBefore'] = filters.updatedBefore;
    if (filters.username) params['username'] = filters.username;
    if (filters.triggerSource) params['triggerSource'] = filters.triggerSource;
    if (filters.trigger) params['trigger'] = filters.trigger;
    if (filters.statusIn) params['statusIn'] = filters.statusIn;
    if (filters.relatedPerson) params['relatedPerson'] = filters.relatedPerson;
    if (filters.agent) params['agent'] = filters.agent;
    if (filters.search) params['search'] = filters.search;
    if (filters.relatedMe) params['relatedMe'] = filters.relatedMe;
    if (filters.title) params['title'] = filters.title;
    if (filters.pinFirst) params['pinFirst'] = filters.pinFirst;
    if (filters.scope) params['scope'] = filters.scope;
    if (status) params['status'] = status;
    if (limit !== undefined) params['limit'] = String(limit);
    if (offset !== undefined) params['offset'] = String(offset);

    return params;
  }

  /** 获取任务列表（分页），支持按 status 筛选 */
  getTaskSessions(
    groupName: string,
    filters: TaskDashboardFilters,
    limit = 20,
    offset = 0,
    status?: string
  ): Observable<TaskSessionListResponse> {
    const params = this.buildParams(groupName, filters, limit, offset, status);
    return this.http.get(this.baseUrl, params).pipe(
      map((res: any) => {
        // HttpClientService.get 会把整个 response 深度递归成 camelCase，
        // 导致 lastActivity 子树里后端必须原样回传的 snake 字段（如
        // step_requirements.run_id → stepRequirements.runId）被破坏。
        // 这里对每条 session 的 lastActivity 反向 snake 化后，走与 WS 推送一致的
        // parseLastActivity，保证 review.runId / review.stepRequirements 等字段
        // 能被正确提取，并保留原始 snake_case 结构以便提交 continue-workflow
        // 时原样回传。
        const results = Array.isArray(res?.results) ? res.results : [];
        for (const session of results) {
          session.lastActivity = this.wsService.parseLastActivity(
            this.snakeifyKeysDeep(session.lastActivity) as Record<string, unknown> | undefined
          );
        }
        return res as TaskSessionListResponse;
      })
    );
  }

  /**
   * 把一个已被 camelCase 过的 POJO 深度还原回 snake_case。
   * 仅 key 做 lodash.snakeCase，值保持不变（数组递归、普通对象递归）。
   * 对本身就是 snake_case 的 key 是幂等的（snakeCase('run_id') === 'run_id'）。
   */
  private snakeifyKeysDeep(input: unknown): unknown {
    if (Array.isArray(input)) return input.map((item) => this.snakeifyKeysDeep(item));
    if (input && typeof input === 'object') {
      const result: Record<string, unknown> = {};
      for (const [key, value] of Object.entries(input as Record<string, unknown>)) {
        result[_.snakeCase(key)] = this.snakeifyKeysDeep(value);
      }
      return result;
    }
    return input;
  }

  /** 获取状态统计 */
  getTaskStats(groupName: string, filters: TaskDashboardFilters): Observable<TaskSessionStats> {
    const params = this.buildParams(groupName, filters);
    return this.http.get(`${this.baseUrl}/stats`, params);
  }

  /** 并行获取列表 + 统计 */
  loadDashboardData(
    groupName: string,
    filters: TaskDashboardFilters,
    limit = 20,
    offset = 0
  ): Observable<{ list: TaskSessionListResponse; stats: TaskSessionStats }> {
    return forkJoin({
      list: this.getTaskSessions(groupName, filters, limit, offset),
      stats: this.getTaskStats(groupName, filters),
    });
  }

  /** 按状态分别获取列表（每个状态独立分页） */
  loadGroupSessions(
    groupName: string,
    filters: TaskDashboardFilters,
    status: string,
    limit = 20,
    offset = 0
  ): Observable<TaskSessionListResponse> {
    return this.getTaskSessions(groupName, filters, limit, offset, status);
  }

  /** 获取项目组成员列表 */
  getTeamMembers(groupName: string): Observable<TeamMember[]> {
    return this.http
      .get(`${environment.serverHost}/api/group-user`, {
        groupName,
        exists: 'True',
      })
      .pipe(
        map((res: any[]) =>
          (res || []).map((item) => ({
            username: item.user?.username || item.username || '',
            displayName: [item.user?.lastName, item.user?.firstName].filter(Boolean).join('') || item.user?.username || item.username || '',
          }))
        )
      );
  }

  /** 获取项目组成员 last_name 列表（相关人编辑下拉） */
  getGroupUserLastNameOptions(groupName: string): Observable<string[]> {
    return this.http
      .get(`${environment.serverHost}/api/group-user`, {
        groupName,
        exists: 'True',
      })
      .pipe(
        map((res: any[]) => {
          const names = (res || [])
            .map((item) => String(item.user?.lastName ?? '').trim())
            .filter(Boolean);
          return Array.from(new Set(names));
        })
      );
  }

  /** 更新会话相关人员（保留原始 notifier） */
  updateSessionInfo(
    sessionId: string,
    relatedPerson: string[],
    notifier: string[]
  ): Observable<unknown> {
    return this.http.post(`${this.baseUrl}/info`, {
      sessionId,
      relatedPerson,
      notifier,
    });
  }

  /** 超时关闭会话操作：resume 继续流程 / terminate 终止流程 */
  timeoutAction(sessionId: string, action: 'resume' | 'terminate'): Observable<unknown> {
    return this.http.post(`${this.baseUrl}/timeout-action`, { sessionId, action });
  }

  /** 获取项目组可用执行 Agent（数字员工）列表，common=true 同时返回全局公共 Agent */
  getGroupAgents(groupName: string): Observable<AgentOption[]> {
    return this.http
      .get(`${environment.serverHost}/agent/group/digital-worker`, {
        groupName,
        common: 'true',
      })
      .pipe(
        map((res: any) => {
          const results = Array.isArray(res) ? res : (res?.results ?? []);
          return results.map((w: any) => ({
            name: w.name || '',
            displayName: w.displayName || w.name || '',
          }));
        })
      );
  }
}
