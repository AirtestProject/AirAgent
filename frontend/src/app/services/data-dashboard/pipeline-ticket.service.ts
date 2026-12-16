import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { map } from 'rxjs/operators';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

/** 单号清单口径：all=管线总单（分母）/ participated=Agent 参与（分子）/ l3=L3 需求单 / diff=缺失单（missing）/ extra=溢出单（extra） */
export type PipelineTicketScope = 'all' | 'participated' | 'l3' | 'diff' | 'extra';

/** 单号条目：单号 / 标题 / 链接 */
export interface PipelineTicketItem {
  redmineId: string;
  title: string;
  url: string;
}

/** 弹窗列表行：单号条目 + 状态（按口径区分：on=参与 off=未参与 warn=缺失 info=溢出） */
export interface PipelineTicketRow extends PipelineTicketItem {
  statusLabel: string;
  statusTone: 'on' | 'off' | 'warn' | 'info';
}

/** pipeline-diff 请求参数 */
export interface PipelineDiffQuery {
  /** 统计周期（同看板 period 参数，如 '202610,202609,202608'） */
  period: string;
  groupName: string;
  pipelineName: string;
}

/** 弹窗列表视图参数（前端过滤 + 分页） */
export interface PipelineTicketViewQuery {
  scope: PipelineTicketScope;
  keyword: string;
  pageIndex: number;
  pageSize: number;
}

export interface PipelineTicketPage {
  count: number;
  results: PipelineTicketRow[];
  /** 各口径全量单号数（Tab 计数，与列表长度同源） */
  counts: Record<PipelineTicketScope, number>;
}

/** 后端单号条目（经 HttpClientService.get 响应转驼峰：redmine_id → redmineId） */
export interface PipelineRedmineRaw {
  redmineId?: number | string;
  title?: string;
  url?: string;
}

/**
 * GET /evaluate/l3/dashboard/pipeline-diff 单条管线记录（经 HttpClientService.get 响应转驼峰）。
 * 口径：分子=已上报且已关闭的单；分母=需求管理系统上配置了该管线的已关闭的单。
 */
export interface PipelineDiffEntry {
  pipelineName: string;
  /** 分母：管线需求单 */
  pipelineRedmines: PipelineRedmineRaw[];
  /** 分子：Agent 参与需求单 */
  judgmentRedmines: PipelineRedmineRaw[];
  /** L3 需求单（拼写沿用后端 judgenment） */
  judgenmentL3Redmines: PipelineRedmineRaw[];
  /** 在分母中但不在分子中 */
  missingRedmine: PipelineRedmineRaw[];
  /** 在分子中但不在分母中 */
  extraRedmine: PipelineRedmineRaw[];
}

export interface PipelineDiffResponse {
  groupName: string;
  pipelineDiff: PipelineDiffEntry[];
}

/** 归一化结果 */
export interface PipelineDiffData {
  /** 分母：管线需求单 */
  pipeline: PipelineTicketItem[];
  /** 分子：Agent 参与需求单 */
  judgment: PipelineTicketItem[];
  /** L3 需求单 */
  judgmentL3: PipelineTicketItem[];
  /** 在分子中但不在分母中 */
  extra: PipelineTicketItem[];
  /** 在分母中但不在分子中 */
  missing: PipelineTicketItem[];
}

const EMPTY_DIFF: PipelineDiffData = { pipeline: [], judgment: [], judgmentL3: [], extra: [], missing: [] };

function toTicketList(list: unknown): PipelineTicketItem[] {
  if (!Array.isArray(list)) return [];
  const items: PipelineTicketItem[] = [];
  for (const raw of list as PipelineRedmineRaw[]) {
    const id = raw?.redmineId;
    if (id === undefined || id === null || id === '') continue;
    items.push({ redmineId: String(id), title: raw.title ?? '', url: raw.url ?? '' });
  }
  return items;
}

function toEntryData(entry: PipelineDiffEntry): PipelineDiffData {
  return {
    pipeline: toTicketList(entry.pipelineRedmines),
    judgment: toTicketList(entry.judgmentRedmines),
    judgmentL3: toTicketList(entry.judgenmentL3Redmines),
    extra: toTicketList(entry.extraRedmine),
    missing: toTicketList(entry.missingRedmine),
  };
}

/**
 * 由 pipeline-diff 数据构建弹窗列表页（关键词过滤 + 分页在前端完成，纯函数）。
 * Tab 口径映射：all ← pipelineRedmines（分母）、participated ← judgmentRedmines（分子）、
 * l3 ← judgenmentL3Redmines、diff ← missingRedmine、extra ← extraRedmine。关键词匹配单号 / 标题。
 */
export function buildPipelineTicketPage(data: PipelineDiffData, view: PipelineTicketViewQuery): PipelineTicketPage {
  const scopeItems =
    view.scope === 'participated'
      ? data.judgment
      : view.scope === 'l3'
        ? data.judgmentL3
        : view.scope === 'diff'
          ? data.missing
          : view.scope === 'extra'
            ? data.extra
            : data.pipeline;
  const keyword = view.keyword.trim().toLowerCase();
  const items = keyword
    ? scopeItems.filter(item => item.redmineId.includes(keyword) || item.title.toLowerCase().includes(keyword))
    : scopeItems;
  // 「管线总单」Tab 内逐单区分是否 Agent 参与；其余 Tab 状态由口径本身决定
  const judgmentIds = view.scope === 'all' ? new Set(data.judgment.map(item => item.redmineId)) : null;
  const statusOf = (item: PipelineTicketItem): Pick<PipelineTicketRow, 'statusLabel' | 'statusTone'> => {
    switch (view.scope) {
      case 'diff':
        return { statusLabel: '管线总单有 · Agent 参与单无', statusTone: 'warn' };
      case 'extra':
        return { statusLabel: 'Agent 参与单有 · 管线总单无', statusTone: 'info' };
      case 'participated':
        return { statusLabel: 'Agent 参与', statusTone: 'on' };
      case 'l3':
        return { statusLabel: 'L3 需求单', statusTone: 'on' };
      default:
        return judgmentIds?.has(item.redmineId)
          ? { statusLabel: 'Agent 参与', statusTone: 'on' }
          : { statusLabel: 'Agent 未参与', statusTone: 'off' };
    }
  };
  const start = (view.pageIndex - 1) * view.pageSize;
  return {
    count: items.length,
    counts: {
      all: data.pipeline.length,
      participated: data.judgment.length,
      l3: data.judgmentL3.length,
      diff: data.missing.length,
      extra: data.extra.length,
    },
    results: items.slice(start, start + view.pageSize).map(item => ({ ...item, ...statusOf(item) })),
  };
}

@Injectable({ providedIn: 'root' })
export class PipelineTicketService {
  constructor(private http: HttpClientService) { }

  /** 单管线差异口径数据（五口径单号清单）；打开弹窗时按需请求，无缓存 */
  getPipelineDiff(query: PipelineDiffQuery): Observable<PipelineDiffData> {
    return this.http
      .get(`${environment.serverHost}/evaluate/l3/dashboard/pipeline-diff`, {
        period: query.period,
        groupName: query.groupName,
        pipelineName: query.pipelineName,
      })
      .pipe(
        map(raw => {
          const entries = ((raw ?? {}) as Partial<PipelineDiffResponse>).pipelineDiff ?? [];
          const entry = entries.find(item => item.pipelineName === query.pipelineName);
          return entry ? toEntryData(entry) : EMPTY_DIFF;
        })
      );
  }
}
