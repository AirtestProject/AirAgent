import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

/** 连接器作用域：项目组 / 个人 */
export type ConnectorScope = 'project' | 'private';

/**
 * 连接器类别（GET /agent/connector-category 单条结果，已驼峰化）。
 *
 * 一个 category 即一个连接器卡片，附带当前用户/组的启用状态。
 */
export interface ConnectorCategory {
  id: number;
  name: string;
  displayName: string;
  description: string;
  icon: string;
  /** 使用示例（代码内容） */
  example: string;
  sortOrder: number;
  isActive: boolean;
  /** 类别级自定义元数据（如 base_url），仅做只读展示 */
  metadata: Record<string, unknown>;
  createdAt: string;
  /** 个人是否开启 */
  privateEnabled: boolean;
  /** 个人设置的 metadata */
  privateMetadata: Record<string, unknown>;
  /** 项目组是否开启 */
  projectEnabled: boolean;
  /** 项目组设置的 metadata */
  projectMetadata: Record<string, unknown>;
}

/** 分页响应（DRF 风格） */
export interface PaginatedResponse<T> {
  count: number;
  next: string | null;
  previous: string | null;
  results: T[];
}

/** 创建/更新连接器类别请求体（仅系统管理员） */
export interface UpsertConnectorCategoryPayload {
  name?: string;
  displayName?: string;
  description?: string;
  icon?: string;
  /** 使用示例（代码内容） */
  example?: string;
  sortOrder?: number;
  metadata?: Record<string, unknown>;
}

/** 启用/禁用连接器请求体 */
export interface SetConnectorEnabledPayload {
  category: number;
  scope: ConnectorScope;
  groupName: string;
  isActive?: boolean;
  metadata?: Record<string, unknown>;
}

/** 启用/禁用响应（已驼峰化） */
export interface ConnectorEnabledResult {
  id: number;
  category: number;
  categoryName: string;
  scope: ConnectorScope;
  group: number | null;
  user: number | null;
  isActive: boolean;
  metadata: Record<string, unknown>;
  createdAt: string;
  createdBy: number;
}

/**
 * 连接器相关接口。
 * 对应后端：/agent/connector-category、/agent/connector-enabled
 */
@Injectable({ providedIn: 'root' })
export class ConnectorService {
  private readonly base = (environment.serverHost ?? '').replace(/\/$/, '');

  constructor(private http: HttpClientService) {}

  /** 获取连接器类别列表（附带当前组/用户启用状态） */
  getCategories(groupName: string, limit = 200, offset = 0): Observable<PaginatedResponse<ConnectorCategory>> {
    return this.http.get(`${this.base}/agent/connector-category`, {
      groupName,
      limit,
      offset,
    }) as Observable<PaginatedResponse<ConnectorCategory>>;
  }

  /** 创建连接器类别（仅系统管理员） */
  createCategory(payload: UpsertConnectorCategoryPayload): Observable<ConnectorCategory> {
    return this.http.post(`${this.base}/agent/connector-category`, payload) as Observable<ConnectorCategory>;
  }

  /** 更新连接器类别（仅系统管理员） */
  updateCategory(id: number, payload: UpsertConnectorCategoryPayload): Observable<ConnectorCategory> {
    return this.http.patch(`${this.base}/agent/connector-category/${id}`, payload) as Observable<ConnectorCategory>;
  }

  /** 删除连接器类别（仅系统管理员，软删除） */
  deleteCategory(id: number): Observable<void> {
    return this.http.delete(`${this.base}/agent/connector-category/${id}`) as Observable<void>;
  }

  /** 启用/禁用连接器（同一 category + scope 只存一条记录，重复调用更新状态） */
  setEnabled(payload: SetConnectorEnabledPayload): Observable<ConnectorEnabledResult> {
    return this.http.post(`${this.base}/agent/connector-enabled`, payload) as Observable<ConnectorEnabledResult>;
  }
}
