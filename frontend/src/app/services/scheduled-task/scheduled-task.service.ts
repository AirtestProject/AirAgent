import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';
import { NotifyApiConfig } from '../../agno-agent/settings/task-notify-config/task-notify-config.component';

/** 结果推送通知目标（复用 NotifyApiTarget 形态，本期不含 webhook） */
export interface ResultNotifyApiTarget {
  targetType: 'task_creator' | 'im_user' | 'im_group';
  targetId?: string;
  displayName: string;
}

/** 结果推送通知配置（↔ 后端 result_notify_config，独立于超时提醒 notifyConfig） */
export interface ResultNotifyConfig {
  enabled: boolean;
  robot: string;
  targets: ResultNotifyApiTarget[];
  atAll: boolean;
  atUids: string[];
}

export interface AutomatedTask {
  id: number;
  name: string;
  prompt: string;
  model?: string;
  frequencyType: string;
  execTime: string | null;
  intervalValue: number | null;
  intervalUnit: string;
  weekdays: number[];
  startDate: string;
  endDate: string | null;
  skills: string[];
  docsets: { env: string; name: string; docsetId: string; hierarchicalLabels: any[] }[];
  digitalWorkers: { name: string; agentUrl: string; description: string; displayName: string }[];
  /** 已选数字员工组 team_id 列表（写侧） */
  expertTeams?: string[];
  /** 已选数字员工组详情（读侧，后端返回 expert_teams_info） */
  expertTeamsInfo?: { id: number; teamId: string; title: string }[];
  group: number;
  user: number;
  userUsername: string;
  isEnabled: boolean;
  lastRunAt: string | null;
  nextRunAt: string | null;
  frequencyDisplay: string;
  vdConfig?: {
    fieldKey: string;
    triggers: VersionDayTriggerPayload[];
  };
  periodicTask: number;
  scope: 'private' | 'project';
  deleted: boolean;
  createdAt: string;
  updatedAt: string;
  notifyConfig: NotifyApiConfig;
  resultNotifyConfig?: ResultNotifyConfig;
  sourceSessionId?: string;
  /** ↔ 后端 disable_hitl（读侧=生效值：显式优先，NULL 按来源派生） */
  disableHitl?: boolean;

}

export interface AutomatedTaskListResponse {
  count: number;
  results: AutomatedTask[];
}

export interface AutomatedTaskFilters {
  name?: string;
  username?: string;
  frequencyType?: 'daily' | 'interval' | 'once';
  createdAfter?: string;
  createdBefore?: string;
}

export interface VersionDayTriggerPayload {
  offsetDirection: 'before' | 'on' | 'after';
  offsetDays: number;
  runTime: string;
}

export interface TaskFormPayload {
  name: string;
  prompt: string;
  frequencyType: string;
  groupName: string;
  model?: string;
  execTime?: string;
  intervalValue?: number;
  intervalUnit?: string;
  weekdays?: number[];
  startDate?: string;
  endDate?: string;
  skills?: string[];
  docsets?: { env: string; name: string; docsetId: string; hierarchicalLabels: any[] }[];
  digitalWorkers?: { name: string; agentUrl: string; description: string; displayName: string }[];
  /** 已选数字员工组 team_id 列表 */
  expertTeams?: string[];
  scope?: 'private' | 'project';
  notifyConfig?: NotifyApiConfig;
  resultNotifyConfig?: ResultNotifyConfig;
  sourceSessionId?: string;
  /** 保存时随主表单提交（写侧=显式值；缺省不动后端原值） */
  disableHitl?: boolean;
  vdConfig?: {
    fieldKey: string;
    triggers: VersionDayTriggerPayload[];
  };
}

export interface VersionDateField {
  versionId: number;
  versionName: string;
  status: 'week' | 'open' | 'locked' | 'closed';
  finished: boolean;
  fieldKey: string;
  fieldName: string;
  value: string | null;
  hasValue: boolean;
}

export interface VersionDateFieldsResponse {
  sourceStatus: string;
  groups: VersionDateField[];
}

/** 定时任务执行记录（↔ GET /agent/automated-tasks/{id}/logs） */
export interface AutomatedTaskLog {
  id: number;
  taskName: string;
  triggeredAt: string;
  finishedAt: string | null;
  status: string;
  sessionId: string;
  runId: string;
  errorMessage: string;
}

export interface AutomatedTaskLogListResponse {
  count: number;
  results: AutomatedTaskLog[];
}

const BASE_URL = `${environment.serverHost}/agent`;

@Injectable({ providedIn: 'root' })
export class ScheduledTaskService {
  constructor(private http: HttpClientService) {}

  getTasks(
    groupName: string,
    limit = 12,
    offset = 0,
    filters?: AutomatedTaskFilters
  ): Observable<AutomatedTaskListResponse> {
    const params: Record<string, string | number> = { groupName, limit, offset };
    if (filters?.name) params.name = filters.name;
    if (filters?.username) params.username = filters.username;
    if (filters?.frequencyType) params.frequencyType = filters.frequencyType;
    if (filters?.createdAfter) params.createdAfter = filters.createdAfter;
    if (filters?.createdBefore) params.createdBefore = filters.createdBefore;
    return this.http.get(`${BASE_URL}/automated-tasks`, params);
  }

  createTask(payload: TaskFormPayload): Observable<AutomatedTask> {
    return this.http.post(`${BASE_URL}/automated-tasks`, payload);
  }

  updateTask(id: number, payload: TaskFormPayload): Observable<AutomatedTask> {
    return this.http.patch(`${BASE_URL}/automated-tasks/${id}`, payload);
  }

  deleteTask(id: number, groupName: string): Observable<void> {
    return this.http.delete(`${BASE_URL}/automated-tasks/${id}`, { groupName });
  }

  resumeTask(id: number, groupName: string): Observable<AutomatedTask> {
    return this.http.post(`${BASE_URL}/automated-tasks/${id}/resume`, {}, { groupName });
  }

  pauseTask(id: number, groupName: string): Observable<AutomatedTask> {
    return this.http.post(`${BASE_URL}/automated-tasks/${id}/pause`, {}, { groupName });
  }

  getLogs(id: number, groupName: string, limit: number, offset: number): Observable<AutomatedTaskLogListResponse> {
    return this.http.get(`${BASE_URL}/automated-tasks/${id}/logs`, { groupName, limit, offset });
  }

  getVersionDateFields(groupName: string, refresh = false): Observable<VersionDateFieldsResponse> {
    const params: Record<string, string | boolean> = { groupName };
    if (refresh) params.refresh = true;
    return this.http.get(`${BASE_URL}/automated-tasks/version-date-fields`, params);
  }
}
