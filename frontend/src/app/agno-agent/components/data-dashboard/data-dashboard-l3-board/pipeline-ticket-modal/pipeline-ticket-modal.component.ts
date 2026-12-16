import { ChangeDetectionStrategy, Component, Inject, OnDestroy, OnInit, Optional, signal } from '@angular/core';
import { NZ_MODAL_DATA, NzModalRef } from 'ng-zorro-antd/modal';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import {
  PipelineDiffData,
  PipelineTicketRow,
  PipelineTicketScope,
  PipelineTicketService,
  buildPipelineTicketPage,
} from '../../../../../services/data-dashboard/pipeline-ticket.service';

export interface PipelineTicketModalData {
  /** 统计周期（同看板 period 参数，如 '202610,202609,202608'） */
  period: string;
  groupName: string;
  pipelineName: string;
  /** 管线总需求单数 */
  pipelineTotal: number;
  /** Agent 参与需求单数 */
  agentTotal: number;
  /** L3 需求单数 */
  l3Total: number;
  /** 缺失单数估算（= 管线总单 − 参与单，≤0 记 0；接口返回后以列表为准） */
  diffTotal: number;
  /** 溢出单数估算（= 参与单 − 管线总单，≤0 记 0；接口返回后以列表为准） */
  extraTotal: number;
  initialScope: PipelineTicketScope;
}

interface PipelineTicketTab {
  scope: PipelineTicketScope;
  label: string;
  /** 口径说明（title 提示） */
  desc: string;
}

/**
 * 管线需求单单号明细弹窗：五个口径 Tab（管线总单 / Agent 参与 / L3 需求单 / 缺失单 missing / 溢出单 extra），
 * 展示每个数字背后的具体单号清单。数据源 GET /evaluate/l3/dashboard/pipeline-diff。
 */
@Component({
  selector: 'app-pipeline-ticket-modal',
  templateUrl: './pipeline-ticket-modal.component.html',
  styleUrls: ['./pipeline-ticket-modal.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class PipelineTicketModalComponent implements OnInit, OnDestroy {
  readonly period: string;
  readonly groupName: string;
  readonly pipelineName: string;
  readonly tabs: PipelineTicketTab[];
  /** 四口径计数：加载前先显示表格行数字，接口返回后切换为列表同源长度 */
  readonly tabCounts = signal<Record<PipelineTicketScope, number>>({
    all: 0,
    participated: 0,
    l3: 0,
    diff: 0,
    extra: 0,
  });

  readonly activeScope = signal<PipelineTicketScope>('all');
  readonly keyword = signal('');
  readonly pageIndex = signal(1);
  readonly pageSize = 10;
  readonly rows = signal<PipelineTicketRow[]>([]);
  readonly total = signal(0);
  readonly loading = signal(false);
  readonly error = signal(false);

  private destroy$ = new Subject<void>();
  /** 本次打开弹窗拉取的 pipeline-diff 数据（仅组件生命周期内持有，Tab / 搜索 / 翻页本地计算，不重复请求） */
  private diffData: PipelineDiffData | null = null;

  constructor(
    private modalRef: NzModalRef,
    private ticketService: PipelineTicketService,
    @Optional() @Inject(NZ_MODAL_DATA) data?: PipelineTicketModalData
  ) {
    this.period = data?.period ?? '';
    this.groupName = data?.groupName ?? '';
    this.pipelineName = data?.pipelineName ?? '';
    this.tabs = [
      { scope: 'l3', label: 'AI标杆管线需求单', desc: 'Redmine单中符合AI标杆管线判断标准的单' },
      { scope: 'all', label: '管线总单', desc: 'Redmine上配置了该管线的已关闭单' },
      { scope: 'participated', label: 'Agent 参与', desc: '已上报且已关闭的单' },
      { scope: 'diff', label: '缺失单', desc: '在管线总单中但不在 Agent 参与单中' },
      { scope: 'extra', label: '溢出单', desc: '在 Agent 参与单中但不在管线总单中' },
    ];
    this.tabCounts.set({
      all: data?.pipelineTotal ?? 0,
      participated: data?.agentTotal ?? 0,
      l3: data?.l3Total ?? 0,
      diff: data?.diffTotal ?? 0,
      extra: data?.extraTotal ?? 0,
    });
    this.activeScope.set(data?.initialScope ?? 'all');
  }

  ngOnInit(): void {
    this.fetch();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  onScopeChange(scope: PipelineTicketScope): void {
    if (this.activeScope() === scope) return;
    this.activeScope.set(scope);
    this.pageIndex.set(1);
    this.render();
  }

  onKeywordChange(keyword: string): void {
    this.keyword.set(keyword);
    this.pageIndex.set(1);
    this.render();
  }

  onPageIndexChange(page: number): void {
    this.pageIndex.set(page);
    this.render();
  }

  close(): void {
    this.modalRef.close();
  }

  trackByScope(_index: number, tab: PipelineTicketTab): PipelineTicketScope {
    return tab.scope;
  }

  trackByRedmineId(_index: number, item: PipelineTicketRow): string {
    return item.redmineId;
  }

  /** 请求 pipeline-diff（打开弹窗 / 点「重试」时触发） */
  fetch(): void {
    this.loading.set(true);
    this.error.set(false);
    this.ticketService
      .getPipelineDiff({ period: this.period, groupName: this.groupName, pipelineName: this.pipelineName })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: data => {
          this.diffData = data;
          this.loading.set(false);
          this.render();
        },
        error: () => {
          this.diffData = null;
          this.rows.set([]);
          this.total.set(0);
          this.loading.set(false);
          this.error.set(true);
        },
      });
  }

  /** 基于已拉取数据计算当前 Tab / 关键词 / 页码对应的列表 */
  private render(): void {
    if (!this.diffData) return;
    const page = buildPipelineTicketPage(this.diffData, {
      scope: this.activeScope(),
      keyword: this.keyword(),
      pageIndex: this.pageIndex(),
      pageSize: this.pageSize,
    });
    this.rows.set(page.results);
    this.total.set(page.count);
    this.tabCounts.set(page.counts);
  }
}
