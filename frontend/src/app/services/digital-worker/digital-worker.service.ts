import { Injectable } from '@angular/core';
import { Observable, of } from 'rxjs';
import { catchError, map } from 'rxjs/operators';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';
import {
  DwCategory,
  DwEditableBy,
  DigitalWorker,
  DigitalWorkerListResponse,
  DigitalWorkerListSnapshot,
  ToggleFavoriteResponse,
  SessionDwResponse,
  GroupUser,
  ScopeGroupOption,
  ScopeUserOption,
  DwGenerateDocRequest,
  DwGenerateDocResponse,
} from '@domain/digital-worker';

/** 插件等轻量消费用的数字员工摘要 */
export interface DigitalWorkerPluginOption {
  name: string;
  displayName: string;
  description: string;
}

/** 评测模板评分项 */
export interface EvalTemplateItem {
  name: string;
  weight: number;
  rules: string[];
}

/** 评测模板（对应后端 GET /evaluate/templates） */
export interface EvalTemplate {
  id: number;
  /** platform=通用 / mine=我的 / agent=AI 生成 */
  type: 'platform' | 'mine' | 'agent' | string;
  name: string;
  items: EvalTemplateItem[];
  /** 前端预计算描述文本 */
  desc: string;
  createdBy: number | null;
  sessionId: string;
  digitalWorkerName?: string;
  createdAt: string;
  updatedAt: string;
}

const BASE_URL = `${environment.serverHost}/agent`;

@Injectable({
  providedIn: 'root',
})
export class DigitalWorkerService {
  /** 列表页筛选/分页快照，跨路由保持；切项目组时清空 */
  private _listSnapshot: DigitalWorkerListSnapshot | null = null;

  get listSnapshot(): DigitalWorkerListSnapshot | null {
    return this._listSnapshot;
  }

  saveListSnapshot(snapshot: DigitalWorkerListSnapshot): void {
    this._listSnapshot = snapshot;
  }

  clearListSnapshot(): void {
    this._listSnapshot = null;
  }

  constructor(private http: HttpClientService) {}


  /**
   * 从原始 worker 条目提取 input_schema 深拷贝（须在 transKeys 之前调用）。
   * transKeys 会递归修改原对象，必须深拷贝以免污染 map 中的 schema。
   */
  private extractInputSchemaMap(rawWorkers: any[]): Map<number, unknown> {
    const schemaMap = new Map<number, unknown>();
    rawWorkers.forEach((rw: any) => {
      if (rw?.id && rw.agent_detail?.input_schema) {
        schemaMap.set(rw.id, structuredClone(rw.agent_detail.input_schema));
      }
    });
    return schemaMap;
  }

  /** 列表接口可能是数组，也可能是 { results } / { data } */
  private unwrapWorkerList(rawRes: unknown): any[] {
    if (Array.isArray(rawRes)) return rawRes;
    if (rawRes && typeof rawRes === 'object') {
      const rec = rawRes as Record<string, unknown>;
      if (Array.isArray(rec['results'])) return rec['results'];
      if (Array.isArray(rec['data'])) return rec['data'];
    }
    return [];
  }

  private normalizeWorkerSchemaList(rawRes: unknown): DigitalWorker[] {
    const rawList = this.unwrapWorkerList(rawRes);
    if (!rawList.length) return [];
    const schemaMap = this.extractInputSchemaMap(rawList);
    this.http.transKeys(rawList, 'camelCase');
    this.patchInputSchemas(rawList, schemaMap);
    return rawList;
  }

  /** transKeys 之后，将原始 input_schema 回写到 agentDetail.inputSchema */
  private patchInputSchemas(workers: any[], schemaMap: Map<number, unknown>): void {
    workers.forEach((w: any) => {
      const schema = schemaMap.get(w.id);
      if (schema) {
        if (!w.agentDetail) w.agentDetail = {};
        w.agentDetail.inputSchema = schema;
      }
    });
  }

  private patchSingleWorkerInputSchema(raw: any, schema: unknown | undefined): void {
    if (!schema) return;
    if (!raw.agentDetail) raw.agentDetail = {};
    raw.agentDetail.inputSchema = schema;
  }

  /** 获取分类列表 */
  getCategories(): Observable<DwCategory[]> {
    return this.http.get(`${BASE_URL}/dw-category`);
  }

  /** 创建分类 */
  createCategory(data: { name: string; sortOrder?: number; isActive?: boolean }): Observable<DwCategory> {
    return this.http.post(`${BASE_URL}/dw-category`, data);
  }

  /** 更新分类 */
  updateCategory(id: number, data: { name?: string; sortOrder?: number; isActive?: boolean }): Observable<DwCategory> {
    return this.http.put(`${BASE_URL}/dw-category/${id}`, data);
  }

  /** 删除分类 */
  deleteCategory(id: number): Observable<void> {
    return this.http.delete(`${BASE_URL}/dw-category/${id}`);
  }

  /**
   * 获取数字员工列表（分页 + 过滤 + 搜索）
   * @deprecated 列表含 agentDetail.inputSchema 时请使用 {@link getWorkersWithSchema}
   */
  getWorkers(params?: {
    category?: string;
    categoryId?: number;
    search?: string;
    limit?: number;
    offset?: number;
    groupName?: string;
  }): Observable<DigitalWorkerListResponse> {
    return this.http.get(`${BASE_URL}/digital-worker`, params);
  }

  /** 获取数字员工详情 */
  /** @deprecated 详情含 agentDetail.inputSchema 时请使用 {@link getWorkerDetailWithSchema} */
  getWorkerDetail(id: number, params?: { groupName?: string }): Observable<DigitalWorker> {
    return this.http.get(`${BASE_URL}/digital-worker/${id}`, params);
  }

  /**
   * 获取数字员工详情（保留 input_schema 的 snake_case 属性名）
   */
  getWorkerDetailWithSchema(id: number, params?: { groupName?: string }): Observable<DigitalWorker> {
    return this.http.getRaw(`${BASE_URL}/digital-worker/${id}`, params).pipe(
      map((raw: any) => {
        const schema =
          raw?.id && raw?.agent_detail?.input_schema
            ? structuredClone(raw.agent_detail.input_schema)
            : undefined;
        this.http.transKeys(raw, 'camelCase');
        this.patchSingleWorkerInputSchema(raw, schema);
        return raw as DigitalWorker;
      })
    );
  }

  /**
   * 刷新数字员工 Agent 详情
   * GET /agent/digital-worker/{id}/agent_detail?group_name=
   */
  getAgentDetail(
    id: number,
    groupName: string
  ): Observable<NonNullable<DigitalWorker['agentDetail']>> {
    return this.http.getRaw(`${BASE_URL}/digital-worker/${id}/agent_detail`, { groupName }).pipe(
      map((raw: any) => {
        if (!raw || typeof raw !== 'object') return {};
        const nested = raw.agent_detail && typeof raw.agent_detail === 'object' ? raw.agent_detail : null;
        const schemaSource = nested ?? raw;
        const schema = schemaSource.input_schema ? structuredClone(schemaSource.input_schema) : undefined;
        this.http.transKeys(raw, 'camelCase');
        const detail = (
          raw.agentDetail && typeof raw.agentDetail === 'object' ? raw.agentDetail : raw
        ) as Record<string, unknown>;
        if (schema) {
          detail.inputSchema = schema;
        }
        return detail;
      })
    );
  }

  /** 创建数字员工 */
  createWorker(data: {
    name: string;
    displayName: string;
    description?: string;
    avatar?: string;
    category?: number;
    agentUrl?: string;
    samplePrompt?: string;
    /** 使用说明书 */
    manual?: string;
    sortOrder?: number;
    isActive?: boolean;
    visibility?: string;
    groupName?: string;
    /** 系统管理员或当前组项目管理员可指定创建者（user.id） */
    createdBy?: number;
    /** 指定可见项目组名 */
    scopeGroupNames?: string[];
    /** 指定可见用户名 */
    scopeUsernames?: string[];
    /** 是否开启接口鉴权（JWT），开启时后端会惰性生成/读取该组密钥对 */
    authEnabled?: boolean;
    /** 编辑权限：specified=仅指定人员可编辑；project=项目组全员可编辑 */
    editableBy?: DwEditableBy;
    /** 编辑权限：指定可编辑用户名列表 */
    editableUsernames?: string[];
  }): Observable<DigitalWorker> {
    return this.http.post(`${BASE_URL}/digital-worker`, data);
  }

  /** 更新数字员工 */
  updateWorker(
    id: number,
    data: {
      name?: string;
      displayName?: string;
      description?: string;
      avatar?: string;
      category?: number | null;
      agentUrl?: string;
      samplePrompt?: string;
      /** 使用说明书 */
      manual?: string;
      sortOrder?: number;
      isActive?: boolean;
      visibility?: string;
      groupName?: string;
      /** 系统管理员或当前组项目管理员可指定创建者（user.id） */
      createdBy?: number;
      /** 指定可见项目组名 */
      scopeGroupNames?: string[];
      /** 指定可见用户名 */
      scopeUsernames?: string[];
      /** 是否开启接口鉴权（JWT），开启时后端会惰性生成/读取该组密钥对 */
      authEnabled?: boolean;
      /** 绑定的 JWT 密钥 id（/agent/jwt/keys），null = 解绑 */
      signingKey?: number | null;
      /** 编辑权限：specified=仅指定人员可编辑；project=项目组全员可编辑 */
      editableBy?: DwEditableBy;
      /** 编辑权限：指定可编辑用户名列表 */
      editableUsernames?: string[];
    }): Observable<DigitalWorker> {
    return this.http.put(`${BASE_URL}/digital-worker/${id}`, data);
  }

  /** 删除数字员工 */
  deleteWorker(id: number, groupName?: string): Observable<void> {
    const params = groupName ? { groupName } : {};
    return this.http.delete(`${BASE_URL}/digital-worker/${id}`, params);
  }

  /** 收藏/取消收藏 */
  toggleFavorite(id: number): Observable<ToggleFavoriteResponse> {
    return this.http.post(`${BASE_URL}/digital-worker/${id}/toggle-favorite`, {});
  }

  /** 搜索项目组（用于可见范围「指定项目」） */
  searchGroups(search: string): Observable<ScopeGroupOption[]> {
    return this.http.get(`${environment.serverHost}/api/group/all`, { search });
  }

  /** 搜索用户（用于可见范围「指定人员」） */
  searchUsers(search: string): Observable<ScopeUserOption[]> {
    return this.http.get(`${environment.serverHost}/api/user/all`, { search });
  }

  /** 获取@建议列表，可按 group_name 过滤 */
  /** @deprecated 含 input_schema 时请使用 {@link getSuggestWorkersWithSchema} */
  getSuggestWorkers(group_name?: string): Observable<DigitalWorker[]> {
    const params = group_name ? { group_name } : undefined;
    return this.http.get(`${BASE_URL}/digital-worker/suggest`, params);
  }

  /** 获取@建议列表（原始格式，不转驼峰，用于提取 input_schema） */
  getSuggestWorkersRaw(group_name?: string): Observable<any[]> {
    const params = group_name ? { group_name } : undefined;
    return this.http.getRaw(`${BASE_URL}/digital-worker/suggest`, params);
  }

  /**
   * 获取 @ 建议列表（保留 input_schema 的 snake_case 属性名）
   * 先用 getRaw 拿原始数据，克隆 schema 后再整体转驼峰。
   */
  getSuggestWorkersWithSchema(group_name?: string): Observable<DigitalWorker[]> {
    const params = group_name ? { group_name } : undefined;
    return this.http.getRaw(`${BASE_URL}/digital-worker/suggest`, params).pipe(
      map((rawRes: unknown) => this.normalizeWorkerSchemaList(rawRes)),
    );
  }

  /** 获取数字员工列表（原始格式，不转驼峰，用于提取 input_schema） */
  getWorkersRaw(params?: Record<string, any>): Observable<any> {
    return this.http.getRaw(`${BASE_URL}/digital-worker`, params);
  }

  /**
   * 获取数字员工列表（单次请求）
   * 用 getRaw 拿原始数据，先提取各 worker 的 input_schema，
   * 再通过 transKeys 整体转驼峰，合并为最终结果。
   */
  getWorkersWithSchema(params?: Record<string, any>): Observable<{ count: number; results: any[] }> {
    return this.http.getRaw(`${BASE_URL}/digital-worker`, params).pipe(
      map((rawRes: any) => {
        // 兼容分页 { count, results } 和直接数组
        const rawList: any[] = Array.isArray(rawRes) ? rawRes : (rawRes?.results ?? []);
        const total: number = Array.isArray(rawRes) ? rawRes.length : (rawRes?.count ?? 0);

        const schemaMap = this.extractInputSchemaMap(rawList);

        // 整体转驼峰（in-place）
        this.http.transKeys(rawRes, 'camelCase');

        // 转换后 id 仍是数字，将 input_schema 回写到 agentDetail 上
        const converted: any[] = Array.isArray(rawRes) ? rawRes : (rawRes?.results ?? []);
        this.patchInputSchemas(converted, schemaMap);

        return { count: total, results: converted };
      })
    );
  }

  /**
   * 获取项目组可见的数字员工全量列表（不分页，返回数组）。
   * GET /agent/group/digital-worker?group_name=xxx
   */
  getGroupWorkerList(groupName: string): Observable<DigitalWorker[]> {
    const gn = (groupName || '').trim();
    if (!gn) {
      return of([]);
    }
    return this.http.get(`${BASE_URL}/group/digital-worker`, { groupName: gn, isAvailable: 'true' }).pipe(
      map((res: any) => (Array.isArray(res) ? res : (res?.results ?? [])) as DigitalWorker[])
    );
  }

  /**
   * 获取当前项目组可用数字员工（含公共、可召唤），精简字段供 Web 插件 host.ready 下发。
   * GET /agent/group/digital-worker?group_name=&common=true&is_callable=true
   */
  getGroupWorkersForPlugin(groupName: string): Observable<DigitalWorkerPluginOption[]> {
    const gn = (groupName || '').trim();
    if (!gn) {
      return of([]);
    }
    return this.http
      .get(`${BASE_URL}/group/digital-worker`, {
        groupName: gn,
        common: 'true',
        isCallable: 'true',
      })
      .pipe(
        map((res: any) => {
          const results = Array.isArray(res) ? res : (res?.results ?? []);
          return results
            .map((w: any) => ({
              name: w.name || '',
              displayName: w.displayName || w.name || '',
              description: w.description || '',
            }))
            .filter((w: DigitalWorkerPluginOption) => !!w.name);
        }),
        catchError(() => of([]))
      );
  }

  /** 获取项目成员列表（供「创建者」字段使用） */
  getGroupUsers(groupName: string, username?: string): Observable<GroupUser[]> {
    const params: Record<string, any> = { group_name: groupName, exists: 'True' };
    if (username?.trim()) {
      params['username'] = username.trim();
    }
    return this.http.get(`${environment.serverHost}/api/group-user`, params);
  }

  /** 记录召唤 */
  summonWorker(digitalWorkerId: number): Observable<SessionDwResponse> {
    return this.http.post(`${BASE_URL}/session-dw`, {
      digitalWorker: digitalWorkerId,
    });
  }

  /** 获取登录用户最近使用的数字员工 */
  /** @deprecated 含 input_schema 时请使用 {@link getRecentWorkersWithSchema} */
  getRecentWorkers(groupName?: string): Observable<DigitalWorker[]> {
    const params = groupName ? { group_name: groupName } : undefined;
    return this.http.get(`${BASE_URL}/digital-worker/recent`, params);
  }

  /**
   * 获取最近使用的数字员工（保留 input_schema 的 snake_case 属性名）
   * 先用 getRaw 拿原始数据，克隆 schema 后再整体转驼峰。
   */
  getRecentWorkersWithSchema(groupName?: string): Observable<DigitalWorker[]> {
    const params = groupName ? { group_name: groupName } : undefined;
    return this.http.getRaw(`${BASE_URL}/digital-worker/recent`, params).pipe(
      map((rawRes: unknown) => this.normalizeWorkerSchemaList(rawRes)),
    );
  }

  /**
   * 同步生成使用说明书（不落库）。
   * 失败时可能仍返回 200 + success=false，或 400/403 HTTP 错误。
   */
  generateWorkerDoc(data: DwGenerateDocRequest): Observable<DwGenerateDocResponse> {
    return this.http.post(`${BASE_URL}/digital-worker/generate-doc`, data);
  }

  /** 获取评测模板列表（platform + mine）；需带 digital_worker_name */
  getEvalTemplates(digitalWorkerName: string): Observable<EvalTemplate[]> {
    return this.http.get(`${environment.serverHost}/evaluate/templates`, {
      digitalWorkerName: (digitalWorkerName || '').trim(),
    });
  }

/** 创建我的评测模板 */
  createEvalTemplate(data: { name: string; items: { name: string; weight: number; rules: string[] }[] }): Observable<EvalTemplate> {
    return this.http.post(`${environment.serverHost}/evaluate/templates`, data);
  }

  /** 更新我的评测模板：PATCH /evaluate/templates/{id} */
  updateEvalTemplate(
    id: number,
    data: { name: string; items: { name: string; weight: number; rules: string[] }[] }
  ): Observable<EvalTemplate> {
    return this.http.put(`${environment.serverHost}/evaluate/templates/${id}`, data);
  }

  /** 删除评测模板：DELETE /evaluate/templates/{id}?digital_worker_name= */
  deleteEvalTemplate(id: number, digitalWorkerName: string): Observable<unknown> {
    return this.http.delete(`${environment.serverHost}/evaluate/templates/${id}`, {
      digitalWorkerName: (digitalWorkerName || '').trim(),
    });
  }


  /** 获取数字员工近26周评测趋势 */
  getWorkerScoreTrend(workerId: number, groupName?: string): Observable<import('../../domain/digital-worker/digital-worker.types').DwScoreTrend> {
    const params = groupName ? { groupName } : {};
    return this.http.get(`${environment.serverHost}/evaluate/weekly-scores/${workerId}/trend`, params);
  }

}
