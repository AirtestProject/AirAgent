import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { map } from 'rxjs/operators';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

type AnyRecord = Record<string, any>;

export interface AiResourceRegressionBugReportCard {
  id: number;
  title: string;
  datasetTypeName: string;
  setType?: number;
  createdAt: string;
  createdUsername: string;
  totalTokens?: number;
  taskCount?: number;
  algoAbnormalCount?: number;
  abnormalYCount?: number;
  labeledTaskCount?: number;
  recall?: number;
  falsePositiveRate?: number;
  accuracy?: number;
}

export interface DatasetTaskPageResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: unknown[];
}

export interface AiDatasetListQueryOptions {
  search?: string;
  createdAfter?: string;
  createdBefore?: string;
  hasBug?: boolean;
  /** 数据来源：formal=正式，debug=调试；不传表示全部 */
  usage?: 'formal' | 'debug';
}

export interface AiResourceRegressionBugReportPageResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: AiResourceRegressionBugReportCard[];
}

export interface DatasetTaskQueryOptions {
  name?: string;
  labelName?: string;
  abnormal?: boolean | null;
  setType?: number;
}

@Injectable({
  providedIn: 'root'
})
export class AiResourceRegressionBugReportService {
  private base = (environment.serverHost ?? '').replace(/\/$/, '');

  constructor(private http: HttpClientService) {}

  /**
   * 数据集任务列表（报告预览页使用）
   *
   * API:
   * GET /api/aidata/dataset/task?group_name=group&dataset_name=xxx&limit=10&offset=0&set_type=3&name=xxx&label_name=xxx&abnormal=xxx
   */
  getDatasetTasks(
    groupName: string,
    datasetName: string,
    limit = 20,
    offset = 0,
    options?: DatasetTaskQueryOptions
  ): Observable<DatasetTaskPageResponse> {
    const url = `${this.base}/api/aidata/dataset/task`;
    const params: AnyRecord = { groupName, datasetName, limit, offset };
    const trimmedName = (options?.name ?? '').trim();
    if (trimmedName) {
      params.name = trimmedName;
    }
    const labelName = (options?.labelName ?? '').trim();
    if (labelName) {
      params.labelName = labelName;
    }
    if (options && 'abnormal' in options) {
      params.abnormal = options.abnormal;
    }
    if (options?.setType != null) {
      params.setType = options.setType;
    }
    return this.http.get(url, params).pipe(
      map((res) => {
        const obj = (res ?? {}) as AnyRecord;
        return {
          count: Number(obj.count ?? 0) || 0,
          next: this.readNullableString(obj.next),
          previous: this.readNullableString(obj.previous),
          results: this.extractResultList(res)
        };
      })
    );
  }

  /**
   * 单条任务详情（报告预览页查看详情使用）
   *
   * API:
   * GET /api/aidata/dataset/task/{taskId}?group_name=xxx
   */
  getDatasetTaskDetail(taskId: string | number, groupName: string): Observable<unknown> {
    const id = encodeURIComponent(String(taskId));
    const url = `${this.base}/api/aidata/dataset/task/${id}`;
    return this.http.get(url, { groupName });
  }

  /**
   * 按数据集名与任务名精确匹配任务（用于拉标准库视频/图片）
   *
   * API:
   * GET /api/aidata/dataset/task?group_name=xxx&dataset_name=xx标准库&name_exact=xxx&set_type=5
   */
  getDatasetTaskByExactName(
    groupName: string,
    datasetName: string,
    nameExact: string,
    setType?: number
  ): Observable<unknown[]> {
    // 必须手动编码，确保 name_exact 中 '+' 被编码为 '%2B'
    let url = `${this.base}/api/aidata/dataset/task?group_name=${encodeURIComponent(groupName)}&dataset_name=${encodeURIComponent(datasetName)}&name_exact=${encodeURIComponent(nameExact)}`;
    if (setType != null) {
      url += `&set_type=${encodeURIComponent(String(setType))}`;
    }

    return this.http.get(url).pipe(
      map((res) => this.extractResultList(res))
    );
  }

  /**
   * 提交人工标注
   *
   * API:
   * POST /api/annotate
   */
  submitTaskAnnotation(payload: {
    groupName: string;
    datasetName: string;
    taskName: string;
    taskId: string | number;
    abnormal: boolean;
    note: string;
  }): Observable<unknown> {
    const url = `${this.base}/api/annotate`;
    return this.http.post(url, payload);
  }

  /**
   * 修改任务人工标注与备注
   *
   * API:
   * PATCH /api/aidata/dataset/task/{task_id}?group_name=xxx
   */
  updateDatasetTaskAnnotation(
    taskId: string | number,
    groupName: string,
    payload: {
      abnormal: boolean;
      note: string;
    }
  ): Observable<unknown> {
    const id = encodeURIComponent(String(taskId));
    const url = `${this.base}/api/aidata/dataset/task/${id}`;
    return this.http.patch(url, payload, { groupName });
  }

  /**
   * 资源回归用例提单到需求管理系统
   *
   * API:
   * POST /api/aidata/dataset/task/redmine_issue
   * body: { group_name, tasks, extras }
   */
  submitDatasetTaskRedmineIssue(payload: {
    groupName: string;
    tasks: Array<string | number>;
    extras: Record<string, unknown>;
  }): Observable<unknown> {
    const url = `${this.base}/api/aidata/dataset/task/redmine_issue`;
    return this.http.post(url, payload);
  }

  /**
   * AI资源回归BUG检测报告列表（只拉列表，不拉详情）
   *
   * API:
   * GET /api/aidata/dataset/dataset?group_name=group&limit=10&offset=0&source=AI资源回归BUG检测
   */
  getAiResourceRegressionBugReports(
    groupName: string,
    limit = 10,
    offset = 0
  ): Observable<AiResourceRegressionBugReportCard[]> {
    const source = 'AI资源回归BUG检测';
    const url = `${this.base}/api/aidata/dataset/dataset`;

    return this.http.get(url, { groupName, limit, offset, source }).pipe(
      map((res) => {
        const list = this.extractResultList(res);
        return list.map((raw) => this.normalizeCard(raw));
      })
    );
  }

  getAiResourceRegressionBugReportsPaged(
    groupName: string,
    limit = 10,
    offset = 0,
    options?: AiDatasetListQueryOptions
  ): Observable<AiResourceRegressionBugReportPageResponse> {
    const source = 'AI资源回归BUG检测';
    const url = `${this.base}/api/aidata/dataset/dataset`;
    const params: AnyRecord = { groupName, limit, offset, source };
    const search = (options?.search ?? '').trim();
    if (search) {
      params.search = search;
    }
    if (options?.createdAfter) {
      params.createdAfter = options.createdAfter;
    }
    if (options?.createdBefore) {
      params.createdBefore = options.createdBefore;
    }
    if (options && 'hasBug' in options) {
      params.hasBug = options.hasBug;
    }
    if (options?.usage) {
      params.usage = options.usage;
    }

    return this.http.get(url, params).pipe(
      map((res) => {
        const obj = (res ?? {}) as AnyRecord;
        const list = this.extractResultList(res).map((raw) => this.normalizeCard(raw));
        return {
          count: Number(obj.count ?? list.length) || 0,
          next: this.readNullableString(obj.next),
          previous: this.readNullableString(obj.previous),
          results: list
        };
      })
    );
  }

  private extractResultList(res: unknown): unknown[] {
    if (Array.isArray(res)) return res;
    const obj = res as AnyRecord | null | undefined;
    if (!obj || typeof obj !== 'object') return [];

    // 兼容不同后端返回：{ result: [...] } / { results: [...] } / { data: [...] } ...
    const candidates: unknown[] = [
      obj.result,
      obj.results,
      obj.data,
      obj.items,
      obj.list,
      obj.records
    ];

    const found = candidates.find((c) => Array.isArray(c));
    return (found ?? []) as unknown[];
  }

  private normalizeCard(raw: unknown): AiResourceRegressionBugReportCard {
    const obj = (raw ?? {}) as AnyRecord;

    return {
      id: Number(obj.id ?? 0) || 0,
      title: String(obj.title ?? obj.name ?? '未命名报告'),
      datasetTypeName: String(obj.datasetTypeName ?? obj.dataset_type_name ?? ''),
      setType: this.readOptionalNumber(obj.setType ?? obj.set_type),
      createdAt: this.readString(obj.createdAt ?? obj.created_at ?? ''),
      createdUsername: this.readString(obj.createdUsername ?? obj.created_username ?? ''),
      totalTokens: this.readOptionalNumber(obj.totalTokens ?? obj.total_tokens),
      taskCount: this.readOptionalNumber(obj.taskCount ?? obj.task_count),
      algoAbnormalCount: this.readOptionalNumber(obj.algoAbnormalCount ?? obj.algo_abnormal_count),
      abnormalYCount: this.readOptionalNumber(obj.abnormalYCount ?? obj.abnormal_y_count),
      labeledTaskCount: this.readOptionalNumber(obj.labeledTaskCount ?? obj.labeled_task_count),
      recall: this.readOptionalNumber(obj.recall),
      falsePositiveRate: this.readOptionalNumber(obj.false_positive_rate ?? obj.falsePositiveRate),
      accuracy: this.readOptionalNumber(obj.accuracy),
    };
  }

  private readOptionalNumber(v: unknown): number | undefined {
    if (v == null || v === '') {
      return undefined;
    }
    const num = Number(v);
    return Number.isFinite(num) ? num : undefined;
  }

  private readString(v: unknown): string {
    if (v == null) return '';
    return typeof v === 'string' ? v : String(v);
  }

  private readNullableString(v: unknown): string | null {
    if (v == null) return null;
    return typeof v === 'string' ? v : String(v);
  }
}
