import { Component, ChangeDetectorRef, OnDestroy, OnInit, HostListener } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { firstValueFrom, Subject } from 'rxjs';
import { debounceTime, distinctUntilChanged, finalize, take, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { SessionReportBugResult, SessionReportCard, SessionReportItem, SessionReportOverview, BugResultItem } from '../../../../services/preview/session-report.service';
import { ResourcePreviewService } from '../../../../services/preview/resource-preview.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { SessionReportIssueFieldGroup, SessionReportQueryOptions, SessionReportService } from '../../../../services/preview/session-report.service';
import { UserService } from '../../../../services/core/user.service';
import {
  RedmineDataField,
  RedmineFieldComponent,
} from '../../../settings/redmine-field/redmine-field.component';
import {
  AiDatasetListQueryOptions,
  AiResourceRegressionBugReportCard,
  AiResourceRegressionBugReportService,
} from '../../../../services/preview/ai-resource-regression-bug-report.service';
import { isAiTestReportEnabled } from '@config/app.config.helpers';

interface ReportCardStat {
  label: string;
  value: string | number;
  tone?: 'success' | 'danger';
}

interface ReportCardTag {
  label: string;
}

interface ReportCardVm {
  title: string;
  displayId: string;
  fullId: string;
  metaTime: string;
  durationText: string;
  stats: ReportCardStat[];
  tokensText: string;
  tags: ReportCardTag[];
  cardKind: 'log' | 'ai';
}

type LogReportCardVm = {
  item: SessionReportCard;
  card: ReportCardVm;
};

type AiReportCardVm = {
  item: AiResourceRegressionBugReportCard;
  card: ReportCardVm;
};

/** 测试报告列表页 */
@Component({
  selector: 'app-agno-agent-test-task-list-page',
  templateUrl: './agno-agent-test-task-list-page.component.html',
  styleUrls: ['./agno-agent-test-task-list-page.component.less'],
})
export class AgnoAgentTestTaskListPageComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();
  private readonly logFilterTitle$ = new Subject<string>();
  private readonly aiFilterTitle$ = new Subject<string>();
  activeTab: 'log' | 'ai' = 'log';
  /** 资源回归BUG检测报告 Tab 是否展示（随 testReport.aiTestReport） */
  readonly aiTestReportEnabled = isAiTestReportEnabled();
  logViewMode: 'report' | 'bug' = 'report';

  // Bug 列表
  bugResultRows: BugResultItem[] = [];
  bugResultTotal = 0;
  bugResultPage = 1;
  readonly bugResultPageSize = 20;
  bugResultLoading = false;
  bugResultSelectedIds = new Set<number>();
  bugResultExpandedIds = new Set<number>();

  toggleBugResultExpand(id: number): void {
    if (this.bugResultExpandedIds.has(id)) {
      this.bugResultExpandedIds.delete(id);
    } else {
      this.bugResultExpandedIds.add(id);
    }
    this.bugResultExpandedIds = new Set(this.bugResultExpandedIds);
    this.cdr.markForCheck();
  }

  isBugResultExpanded(id: number): boolean {
    return this.bugResultExpandedIds.has(id);
  }

  batchMarkBugResult(isBug: boolean): void {
    if (this.bugResultSelectedIds.size === 0) return;
    const ids = Array.from(this.bugResultSelectedIds);
    const groupName = this.groupName;
    if (!groupName) { this.message.error('缺少参数，无法批量标记'); return; }
    const affected = this.bugResultRows.filter((r) => ids.includes(r.id));
    const prev = affected.map((r) => r.isBug);
    affected.forEach((r) => { r.isBug = isBug; });
    this.cdr.markForCheck();
    this.sessionReportService.markBugResults({ groupName, ids, isBug })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.bugResultSelectedIds = new Set();
          this.cdr.markForCheck();
        },
        error: () => {
          affected.forEach((r, i) => { r.isBug = prev[i]; });
          this.message.error('批量标记失败，请稍后重试');
          this.cdr.markForCheck();
        },
      });
  }

  bugResultFilingLoading = false;
  bugResultExportLoading = false;
  lightboxUrl: string | null = null;

  /** 单行提单：把该行 id 临时加入选中，复用批量逻辑 */
  fileSingleBugResult(row: BugResultItem): void {
    const prev = new Set(this.bugResultSelectedIds);
    this.bugResultSelectedIds = new Set([row.id]);
    this.onMergeBugResultFileIssue();
    // 提单弹窗关闭后恢复原选中（成功时内部已清空，失败时恢复到原状）
    this.bugResultSelectedIds = prev;
  }

  /** 单行标记：乐观更新 + 接口落库 */
  toggleSingleBugResult(row: BugResultItem): void {
    const groupName = this.groupName;
    if (!row.id || !groupName) { this.message.error('缺少参数，无法标记'); return; }
    const newVal = !row.isBug;
    row.isBug = newVal;
    this.cdr.markForCheck();
    this.sessionReportService.markBugResults({ groupName, ids: [row.id], isBug: newVal })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        error: () => {
          row.isBug = !newVal;
          this.message.error('标记失败，请稍后重试');
          this.cdr.markForCheck();
        },
      });
  }

  onMergeBugResultFileIssue(): void {
    if (this.bugResultSelectedIds.size === 0) {
      this.message.warning('请先勾选要提单的 bug');
      return;
    }
    const bugIds = Array.from(this.bugResultSelectedIds);
    const idSet = new Set(bugIds);
    const filed = this.bugResultRows.filter((r) => idSet.has(r.id) && (r.tickets?.length ?? 0) > 0);
    if (filed.length > 0) {
      const names = filed.map((r) => r.bug || `ID:${r.id}`).join('、');
      this.message.warning(`以下 bug 已提单，无法重复提单：${names}`);
      return;
    }
    const groupName = this.groupName;
    if (!groupName) { this.message.error('缺少群组信息，无法提单'); return; }
    if (this.bugResultFilingLoading) return;
    this.bugResultFilingLoading = true;
    this.cdr.markForCheck();
    this.sessionReportService.getSessionReportIssueFields({ groupName, bugIds }).pipe(
      takeUntil(this.destroy$),
      finalize(() => { this.bugResultFilingLoading = false; this.cdr.markForCheck(); }),
    ).subscribe({
      next: (groups) => this.openBugResultIssueModal(groups, 0, groupName),
      error: (err) => this.message.error(err?.error?.msg || '获取提单字段失败'),
    });
  }

  /** 按分组依次弹出提单表单，上一组提交成功后才进入下一组 */
  private openBugResultIssueModal(
    groups: SessionReportIssueFieldGroup[],
    index: number,
    groupName: string,
  ): void {
    const group = groups[index];
    if (!group) return;
    const idSet = new Set(group.bugIds);
    const rows = this.bugResultRows.filter((r) => idSet.has(r.id));
    const count = group.bugIds.length;
    let submitted = false;
    const modalRef = this.modal.create({
      nzTitle: `${count > 1 ? `合并提单（${count} 条）` : '提单'}${groups.length > 1 ? ` · ${group.project}` : ''}`,
      nzContent: RedmineFieldComponent,
      nzData: { dataFields: this.buildBugResultIssueFields(group.fields, rows, groupName), type: 'demo-page', group: groupName },
      nzWidth: 840,
      nzCentered: true,
      nzClassName: 'agno-redmine-fields-modal',
      nzOkText: '提交',
      nzCancelText: '取消',
      nzMaskClosable: false,
      nzOnOk: (instance: RedmineFieldComponent) =>
        this.submitBugResultIssue(group, groupName, rows, instance).then((ok) => {
          submitted = ok;
          return ok;
        }),
    });
    modalRef.afterClose.pipe(take(1), takeUntil(this.destroy$)).subscribe(() => {
      if (submitted) {
        this.openBugResultIssueModal(groups, index + 1, groupName);
      }
    });
  }

  /** 校验表单并提交当前分组；resolve true 表示提交成功，弹窗随之关闭 */
  private submitBugResultIssue(
    group: SessionReportIssueFieldGroup,
    groupName: string,
    rows: BugResultItem[],
    instance: RedmineFieldComponent,
  ): Promise<boolean> {
    const form = instance.redmineFieldsForm;
    Object.values(form.controls).forEach((c) => { c.markAsDirty(); c.updateValueAndValidity(); });
    if (form.invalid) { this.message.error('请填写完整必填字段'); return Promise.resolve(false); }
    return new Promise<boolean>((resolve) => {
      this.sessionReportService.submitSessionReportRedmineIssue({
        groupName,
        bugIds: group.bugIds,
        project: group.project,
        tracker: group.tracker,
        extras: this.normalizeIssueExtras(form.value as Record<string, unknown>),
      })
        .pipe(takeUntil(this.destroy$))
        .subscribe({
          next: (res) => {
            this.message.success('提单成功');
            const ticket = { url: res.url, issueId: String(res.issueId), createdAt: res.createdAt };
            rows.forEach((row) => {
              row.tickets = [...(row.tickets ?? []), ticket];
              row.isBug = true;
            });
            this.bugResultSelectedIds = new Set();
            this.cdr.markForCheck();
            resolve(true);
          },
          error: (err) => {
            this.message.error(err?.error?.msg || '提单失败');
            resolve(false);
          },
        });
    });
  }

  private buildBugResultIssueFields(
    res: unknown,
    rows: BugResultItem[],
    groupName: string,
  ): RedmineDataField[] {
    const list: unknown[] = Array.isArray(res)
      ? res
      : Array.isArray((res as { results?: unknown[] })?.results)
        ? (res as { results: unknown[] }).results
        : [];
    const schema: RedmineDataField[] = list.map((raw) => {
      const item = raw as Record<string, unknown>;
      return {
        id: String(item['id'] ?? ''),
        name: String(item['name'] ?? ''),
        format: String(item['format'] ?? 'text'),
        options: (item['options'] ?? null) as RedmineDataField['options'],
        position: Number(item['position'] ?? 0),
        required: !!item['required'],
        multiple: item['multiple'] as boolean | undefined,
        default: item['default'],
      };
    });
    const subjectExtra = rows[0]?.bug || rows[0]?.reason || '';
    const descriptionExtra = rows.map((r, i) => [
      rows.length > 1 ? `【Bug ${i + 1}】` : '',
      r.bug ? `标题：${r.bug}` : '',
      r.reason ? `描述：${r.reason}` : '',
      r.operationStep ? `复现步骤：${r.operationStep}` : '',
      r.level ? `级别：${r.level}` : '',
    ].filter(Boolean).join('\n')).filter(Boolean).join('\n\n');

    return schema.map((field) => {
      let value = field.default;
      if (field.id === 'subject') {
        const base = value != null && value !== '' ? String(value) : '';
        value = base ? `${base}${subjectExtra}` : subjectExtra;
      } else if (field.id === 'description') {
        const base = value != null && value !== '' ? String(value) : '';
        value = base ? `${base}\n${descriptionExtra}` : descriptionExtra;
      } else if (field.id === 'assigned_to_id') {
        const cached = localStorage.getItem(`${groupName}_assigned_to_id`);
        if (cached) value = Number.parseInt(cached, 10);
      } else if (field.id === 'cf_19') {
        const cached = localStorage.getItem(`${groupName}_cf_19`);
        if (cached) value = Number.parseInt(cached, 10);
      }
      return { ...field, default: value };
    });
  }

  private normalizeIssueExtras(raw: Record<string, unknown>): Record<string, unknown> {
    return Object.fromEntries(
      Object.entries(raw).map(([k, v]) => [k, v === null || v === undefined ? '' : v])
    );
  }

  logConfidenceThreshold = 0; logConfidenceMode: '>=' | '<=' = '>=';
  confidenceDisplayValue = 0;
  recommendedConfidence: number | null = null;
  /** 滑块上官方推荐标记的 left，如 '45%' */
  recommendedLeftPct = '0%';
  /** 官方推荐对应的百分比展示值（0–100） */
  recommendedDisplayPct = 0;
  /** 预计算：当前阈值是否命中官方推荐值（百分比整数部分相等） */
  isAtRecommendedConfidence = false;
  logLoading = false;
  aiLoading = false;
  detailLoadingSessionId: string | null = null;
  selectedLogSessionId: string | null = null;
  selectedAiId: number | null = null;
  logErrorText = '';
  aiErrorText = '';
  logDetailErrorText = '';

  /** Log 筛选 */
  logFilterTitle = '';
  logSearchValue = '';
  logFilterDateRange: [Date, Date] | null = null;
  relatedMe = false;
  logHasBugFilter: 'all' | 'yes' | 'no' = 'all';
  logRelatedPerson = '';
  logRelatedPersonOptions: string[] = [];

  /** AI 筛选 */
  aiFilterTitle = '';
  aiFilterDateRange: [Date, Date] | null = null;
  aiHasBugFilter: 'all' | 'yes' | 'no' = 'all';
  aiUsageFilter: 'all' | 'formal' | 'debug' = 'all';

  dateRanges: Record<string, [Date, Date]> = {};

  logReports: SessionReportCard[] = [];
  logReportCardVms: LogReportCardVm[] = [];
  aiReportCardVms: AiReportCardVm[] = [];
  aiReports: AiResourceRegressionBugReportCard[] = [];
  readonly pageSize = 20;
  logCurrentPage = 1;
  aiCurrentPage = 1;
  logTotalCount = 0;
  aiTotalCount = 0;
  logTotalPages = 1;
  aiTotalPages = 1;
  logPaginationButtons: Array<number | '...'> = [];
  aiPaginationButtons: Array<number | '...'> = [];

  private logRequestSeq = 0;
  private aiRequestSeq = 0;
  private deepLinkGroupName = '';
  private deepLinkDatasetName = '';
  private deepLinkSessionId = '';
  private deepLinkTaskId = '';
  private deepLinkHandled = false;
  private deepLinkInProgress = false;
  private wasAiReportPreviewOpen = false;
  private wasLogReportPreviewOpen = false;

  constructor(
    private route: ActivatedRoute,
    private router: Router,
    private sessionReportService: SessionReportService,
    private previewService: ResourcePreviewService,
    private userRoleService: UserRoleService,
    private aiResourceRegressionBugReportService: AiResourceRegressionBugReportService,
    private userService: UserService,
    private modal: NzModalService,
    private message: NzMessageService,
    private cdr: ChangeDetectorRef
  ) { }

  ngOnInit(): void {
    this.initDateRanges();
    this.loadLogRelatedPersonOptions();
    this.loadRecommendedConfidence();

    this.sessionReportService.bugMarkChanged$
      .pipe(takeUntil(this.destroy$))
      .subscribe(({ sessionId, delta }) => this.applyLocalBugCountDelta(sessionId, delta));

    this.logFilterTitle$
      .pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe((value) => {
        this.logSearchValue = value;
        this.onLogSearch();
      });

    this.aiFilterTitle$
      .pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe(() => {
        this.aiCurrentPage = 1;
        this.loadAiReports();
      });

    this.route.queryParamMap
      .pipe(takeUntil(this.destroy$))
      .subscribe((params) => {
        this.deepLinkGroupName = (params.get('group_name') || '').trim();
        this.deepLinkDatasetName = (params.get('dataset_name') || '').trim();
        this.deepLinkSessionId = (params.get('session_id') || '').trim();
        this.deepLinkTaskId = (params.get('task_id') || '').trim();

        // 处理 AI 报告预览关闭
        if (!this.deepLinkDatasetName && this.isAiReportPreviewOpen()) {
          this.selectedAiId = null;
          this.previewService.closePreview();
          return;
        }

        // 处理 Log 报告预览关闭
        if (!this.deepLinkSessionId && this.isLogReportPreviewOpen()) {
          this.selectedLogSessionId = null;
          this.previewService.closePreview();
          return;
        }

        const currentGroupName = this.groupName;
        if (this.deepLinkGroupName && this.deepLinkGroupName !== currentGroupName) {
          this.deepLinkHandled = false;
          this.userRoleService.changeSelectTeam(this.deepLinkGroupName);
          return;
        }

        // 预览内切换 task_id 仅同步 URL，不重复触发深链打开
        if (this.deepLinkDatasetName && this.isAiReportPreviewOpenForDataset(this.deepLinkDatasetName)) {
          return;
        }

        // 已由点击打开且预览就是当前 session，跳过深链重开（避免覆盖 initialSeekTimeSec）
        if (this.deepLinkSessionId && this.deepLinkSessionId === this.selectedLogSessionId && this.isLogReportPreviewOpen()) {
          return;
        }

        this.deepLinkHandled = false;
        void this.tryAutoOpenAiReportFromQuery();
        void this.tryAutoOpenLogReportFromQuery();
      });

    this.previewService
      .getPreviewState()
      .pipe(takeUntil(this.destroy$))
      .subscribe((state) => {
        const isAiReportPreviewOpen = state.isOpen && state.previewMode === 'aiReport';
        if (this.wasAiReportPreviewOpen && !isAiReportPreviewOpen) {
          this.selectedAiId = null;
          void this.clearAiReportQueryParams();
        }
        this.wasAiReportPreviewOpen = isAiReportPreviewOpen;

        const isLogReportPreviewOpen = state.isOpen && state.previewMode === 'taskTabs';
        if (this.wasLogReportPreviewOpen && !isLogReportPreviewOpen) {
          this.selectedLogSessionId = null;
          void this.clearLogReportQueryParams();
        }
        this.wasLogReportPreviewOpen = isLogReportPreviewOpen;
      });

    // URL 由本页统一维护；预览子组件不直接操作 Router
    this.previewService
      .watchAiReportTaskIdInUrl()
      .pipe(takeUntil(this.destroy$))
      .subscribe((taskId) => {
        if (!this.isAiReportPreviewOpen()) return;

        const groupName = this.groupName;
        if (!groupName) return;

        const report = this.previewService.peekPreviewState().aiReport;
        if (!report) return;

        const datasetName = String(report.title ?? report.datasetId ?? '').trim();
        if (!datasetName) return;

        void this.syncAiReportQueryParams(groupName, datasetName, taskId || undefined);
      });

    this.userRoleService.selectTeamChange.pipe(takeUntil(this.destroy$)).subscribe((groupName: string | undefined) => {
      if (!groupName) return;
      // 切换组时重置详情加载状态，避免与新列表错位
      this.detailLoadingSessionId = null;
      this.logDetailErrorText = '';
      this.logCurrentPage = 1;
      this.aiCurrentPage = 1;
      this.resetFilters();
      this.loadLogReports();
      this.loadAiReports();
      this.loadLogRelatedPersonOptions();
      this.loadRecommendedConfidence();
      if (this.logViewMode === 'bug') {
        this.bugResultPage = 1;
        this.loadBugResults();
      }
      void this.tryAutoOpenAiReportFromQuery();
      void this.tryAutoOpenLogReportFromQuery();
    });
  }

  openLightbox(url: string): void {
    this.lightboxUrl = url;
    this.cdr.markForCheck();
  }

  closeLightbox(): void {
    this.lightboxUrl = null;
    this.cdr.markForCheck();
  }

  @HostListener('document:keydown.escape')
  onEscKey(): void {
    if (this.lightboxUrl) this.closeLightbox();
  }

  loadRecommendedConfidence(): void {
    if (!this.groupName) return;
    this.sessionReportService.getSessionReportConfig(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          this.recommendedConfidence = res.recommendedConfidence ?? null;
          this.syncRecommendedMarker();
          this.refreshRecommendedConfidenceHit();
          this.cdr.markForCheck();
        },
        error: () => { /* 静默失败，不影响主流程 */ },
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  trackByLogCardVm = (index: number, vm: LogReportCardVm): string => vm.item.sessionId || `no-session-${index}`;

  trackByAiCardVm = (_: number, vm: AiReportCardVm): string =>
    vm.item.id != null ? String(vm.item.id) : 'no-ai-id';

  trackByBugResult = (_: number, row: BugResultItem): number => row.id;

  setActiveTab(tab: 'log' | 'ai'): void {
    this.activeTab = tab;
  }

  setLogViewMode(mode: 'report' | 'bug'): void {
    if (this.logViewMode === mode) return;
    this.logViewMode = mode;
    // 切换视图时清空筛选
    // this.logFilterTitle = '';
    // this.logSearchValue = '';
    this.cdr.markForCheck();
    if (mode === 'bug') {
      this.bugResultPage = 1;
      this.loadBugResults();
    } else {
      this.logCurrentPage = 1;
      this.loadLogReports();
    }
  }

  /** 工具栏标题：读写当前 Tab 对应字段 */
  get toolbarTitle(): string {
    return this.activeTab === 'ai' ? this.aiFilterTitle : this.logFilterTitle;
  }

  set toolbarTitle(value: string) {
    if (this.activeTab === 'ai') {
      this.aiFilterTitle = value;
      this.aiFilterTitle$.next(value);
      return;
    }
    this.logFilterTitle = value;
    this.logFilterTitle$.next(value);
  }

  /** 工具栏日期：读写当前 Tab 对应字段 */
  get toolbarDateRange(): [Date, Date] | null {
    return this.activeTab === 'ai' ? this.aiFilterDateRange : this.logFilterDateRange;
  }

  set toolbarDateRange(range: [Date, Date] | null) {
    if (this.activeTab === 'ai') {
      this.aiFilterDateRange = range;
    } else {
      this.logFilterDateRange = range;
    }
    this.onFilterDateRangeChange(range);
  }

  /** 搜索 Log 检查报告 */
  onLogSearch(): void {
    this.logSearchValue = this.logFilterTitle.trim();
    if (this.logViewMode === 'bug') {
      this.bugResultPage = 1;
      this.loadBugResults();
      return;
    }
    this.logCurrentPage = 1;
    this.loadLogReports();
  }

  onFilterTitleChange(value: string): void {
    if (this.activeTab === 'ai') {
      this.aiFilterTitle = value;
      this.aiFilterTitle$.next(value);
      return;
    }
    this.logFilterTitle = value;
    this.logFilterTitle$.next(value);
  }

  onFilterSearchEnter(): void {
    if (this.activeTab === 'ai') {
      this.aiCurrentPage = 1;
      this.loadAiReports();
      return;
    }
    this.onLogSearch();
  }

  onFilterDateRangeChange(range: [Date, Date] | null): void {
    if (this.activeTab === 'ai') {
      this.aiFilterDateRange = range;
      this.onAiFilterChange();
      return;
    }
    this.logFilterDateRange = range;
    this.onLogFilterChange();
  }

  /** 点击官方推荐标记：滑块 / 数字框跳到推荐置信度并重新筛选 */
  applyRecommendedConfidence(): void {
    if (this.recommendedConfidence == null) return;
    const display = this.recommendedDisplayPct;
    this.logConfidenceThreshold = Math.round(display);
    this.confidenceDisplayValue = display;
    this.refreshRecommendedConfidenceHit();
    this.onLogFilterChange();
  }

  private syncRecommendedMarker(): void {
    if (this.recommendedConfidence == null) {
      this.recommendedLeftPct = '0%';
      this.recommendedDisplayPct = 0;
      return;
    }
    const pct = Math.min(100, Math.max(0, this.recommendedConfidence * 100));
    this.recommendedLeftPct = `${pct}%`;
    this.recommendedDisplayPct = parseFloat(pct.toFixed(2));
  }

  /** 数字输入框 Enter/blur 提交：四舍五入同步到滑块 */
  onConfidenceInputCommit(): void {
    const clamped = Math.min(100, Math.max(0, +this.confidenceDisplayValue || 0));
    this.logConfidenceThreshold = Math.round(clamped);
    this.confidenceDisplayValue = clamped;
    this.refreshRecommendedConfidenceHit();
    this.onLogFilterChange();
  }

  /** slider 拖动：仅刷新「是否命中官方推荐值」，不触发请求 */
  onConfidenceThresholdInput(): void {
    this.confidenceDisplayValue = this.logConfidenceThreshold;
    this.refreshRecommendedConfidenceHit();
  }

  private refreshRecommendedConfidenceHit(): void {
    this.isAtRecommendedConfidence =
      this.recommendedConfidence != null &&
      Math.round(this.recommendedConfidence * 100) === Math.round(this.logConfidenceThreshold);
  }

  /** 当前置信度筛选 → 接口参数（阈值为 0 时不筛选） */
  private buildConfidenceParams(): { confidenceGte?: number; confidenceLte?: number } {
    if (this.confidenceDisplayValue <= 0) return {};
    const value = parseFloat((this.confidenceDisplayValue / 100).toFixed(4));
    return this.logConfidenceMode === '>=' ? { confidenceGte: value } : { confidenceLte: value };
  }

  /** Log 筛选变更 */
  onLogFilterChange(): void {
    if (this.logViewMode === 'bug') {
      this.bugResultPage = 1;
      this.loadBugResults();
      this.refreshOpenReportDetail();
      return;
    }
    this.logCurrentPage = 1;
    this.loadLogReports();
    this.refreshOpenReportDetail();
  }

  /** 置信度等筛选变更后，若报告详情预览已打开，按新条件重新拉取并刷新 */
  private refreshOpenReportDetail(): void {
    const sessionId = this.selectedLogSessionId;
    if (!sessionId) return;
    const state = this.previewService.peekPreviewState();
    if (!state.isOpen || state.previewMode !== 'taskTabs') return;
    this.openReportDetail({ sessionId, title: '', reports: [] }, false);
  }

  onAiFilterChange(): void {
    this.aiCurrentPage = 1;
    this.loadAiReports();
  }

  onAiHasBugFilterChange(value: string): void {
    if (value !== 'all' && value !== 'yes' && value !== 'no') return;
    this.aiHasBugFilter = value;
    this.onAiFilterChange();
  }

  onAiUsageFilterChange(value: string): void {
    if (value !== 'all' && value !== 'formal' && value !== 'debug') return;
    this.aiUsageFilter = value;
    this.onAiFilterChange();
  }

  setRelatedMe(value: boolean): void {
    this.relatedMe = value;
    // “我的报告”与”关联人”筛选互斥，切回”我的报告”时清空关联人
    if (value) {
      this.logRelatedPerson = '';
    }
    this.onLogFilterChange();
  }

  onExportAll(): void {
    if (this.bugResultExportLoading || !this.groupName) return;
    const { groupName, limit: _l, offset: _o, ...filters } = this.buildBugResultFilterParams(0);
    this.bugResultExportLoading = true;
    this.cdr.markForCheck();
    this.sessionReportService.exportSessionReportResultItems({ groupName, selectAll: true, ...filters })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (blob) => {
          const url = URL.createObjectURL(blob);
          const a = document.createElement('a');
          a.href = url;
          a.click();
          URL.revokeObjectURL(url);
          this.bugResultExportLoading = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.message.error('导出失败，请稍后重试');
          this.bugResultExportLoading = false;
          this.cdr.markForCheck();
        },
      });
  }

  loadBugResults(): void {
    if (!this.groupName) return;
    this.bugResultSelectedIds = new Set();
    this.bugResultLoading = true;
    this.cdr.markForCheck();
    const offset = (this.bugResultPage - 1) * this.bugResultPageSize;
    const params = this.buildBugResultFilterParams(offset);
    this.sessionReportService.getSessionReportResults(params).pipe(
      takeUntil(this.destroy$),
      finalize(() => {
        this.bugResultLoading = false;
        this.cdr.markForCheck();
      })
    ).subscribe({
      next: (res) => {
        this.bugResultRows = res.results;
        this.bugResultTotal = res.count;
        this.bugResultExpandedIds = new Set();
      },
      error: () => {
        this.message.error('获取 Bug 列表失败');
      },
    });
  }

  private buildBugResultFilterParams(offset: number): Parameters<SessionReportService['getSessionReportResults']>[0] {
    const params: Parameters<SessionReportService['getSessionReportResults']>[0] = {
      groupName: this.groupName,
      limit: this.bugResultPageSize,
      offset,
    };
    const search = this.logFilterTitle.trim();
    if (search) params.search = search;
    if (this.logHasBugFilter === 'yes') params.isBug = true;
    else if (this.logHasBugFilter === 'no') params.isBug = false;
    Object.assign(params, this.buildConfidenceParams());
    if (this.logFilterDateRange?.[0]) params.createdAfter = this.formatDateStart(this.logFilterDateRange[0]);
    if (this.logFilterDateRange?.[1]) params.createdBefore = this.formatDateEnd(this.logFilterDateRange[1]);
    if (this.relatedMe) params.relatedMe = true;
    const relatedPerson = this.logRelatedPerson.trim();
    if (relatedPerson) params.relatedPerson = relatedPerson;
    return params;
  }

  onBugResultPageChange(): void {
    this.loadBugResults();
  }

  get bugResultPagedRows(): BugResultItem[] {
    return this.bugResultRows;
  }

  toggleBugResultSelection(id: number): void {
    if (this.bugResultSelectedIds.has(id)) this.bugResultSelectedIds.delete(id);
    else this.bugResultSelectedIds.add(id);
    this.bugResultSelectedIds = new Set(this.bugResultSelectedIds);
    this.cdr.markForCheck();
  }

  isBugResultChecked(id: number): boolean {
    return this.bugResultSelectedIds.has(id);
  }

  onSelectAllBugResults(checked: boolean): void {
    if (checked) {
      this.bugResultRows.forEach((r) => this.bugResultSelectedIds.add(r.id));
    } else {
      this.bugResultSelectedIds.clear();
    }
    this.bugResultSelectedIds = new Set(this.bugResultSelectedIds);
    this.cdr.markForCheck();
  }

  onLogHasBugFilterChange(value: string): void {
    if (value !== 'all' && value !== 'yes' && value !== 'no') return;
    this.logHasBugFilter = value;
    this.onLogFilterChange();
  }

  onLogRelatedPersonChange(value: string | null): void {
    const nextPerson = (value ?? '').trim();
    this.logRelatedPerson = nextPerson;
    // 选择具体关联人时，自动切换到“全部报告”
    if (nextPerson) {
      this.relatedMe = false;
    }
    this.onLogFilterChange();
  }

  private resetFilters(): void {
    this.logFilterTitle = '';
    this.logSearchValue = '';
    this.logFilterDateRange = null;
    this.relatedMe = false;
    this.logHasBugFilter = 'all';
    this.logRelatedPerson = '';
    this.logConfidenceThreshold = 0;
    this.confidenceDisplayValue = 0;
    this.logConfidenceMode = '>=';
    this.aiFilterTitle = '';
    this.aiFilterDateRange = null;
    this.aiHasBugFilter = 'all';
    this.aiUsageFilter = 'all';
  }

  private initDateRanges(): void {
    const startOfToday = new Date();
    startOfToday.setHours(0, 0, 0, 0);
    const endOfToday = new Date();
    endOfToday.setHours(23, 59, 59, 999);

    const days7Ago = new Date(startOfToday);
    days7Ago.setDate(days7Ago.getDate() - 6);

    const days30Ago = new Date(startOfToday);
    days30Ago.setDate(days30Ago.getDate() - 29);

    this.dateRanges = {
      今天: [startOfToday, endOfToday],
      近7天: [days7Ago, endOfToday],
      近30天: [days30Ago, endOfToday],
    };
  }

  private buildLogFilterParams(): SessionReportQueryOptions {
    const params: SessionReportQueryOptions = {};
    const search = this.logFilterTitle.trim();
    if (search) {
      params.search = search;
    }
    if (this.logFilterDateRange?.[0]) {
      params.createdAfter = this.formatDateStart(this.logFilterDateRange[0]);
    }
    if (this.logFilterDateRange?.[1]) {
      params.createdBefore = this.formatDateEnd(this.logFilterDateRange[1]);
    }
    if (this.relatedMe) {
      params.relatedMe = true;
    }
    if (this.logHasBugFilter === 'yes') {
      params.hasBug = true;
    } else if (this.logHasBugFilter === 'no') {
      params.hasBug = false;
    }
    const relatedPerson = this.logRelatedPerson.trim();
    if (relatedPerson) {
      params.relatedPerson = relatedPerson;
    }
    Object.assign(params, this.buildConfidenceParams());
    return params;
  }

  private buildAiFilterParams(): AiDatasetListQueryOptions {
    const options: AiDatasetListQueryOptions = {};
    const search = this.aiFilterTitle.trim();
    if (search) {
      options.search = search;
    }
    if (this.aiFilterDateRange?.[0]) {
      options.createdAfter = this.formatDateStart(this.aiFilterDateRange[0]);
    }
    if (this.aiFilterDateRange?.[1]) {
      options.createdBefore = this.formatDateEnd(this.aiFilterDateRange[1]);
    }
    if (this.aiHasBugFilter === 'yes') {
      options.hasBug = true;
    } else if (this.aiHasBugFilter === 'no') {
      options.hasBug = false;
    }
    if (this.aiUsageFilter !== 'all') {
      options.usage = this.aiUsageFilter;
    }
    return options;
  }

  private formatDateStart(date: Date): string {
    const d = new Date(date);
    d.setHours(0, 0, 0, 0);
    return d.toISOString();
  }

  private formatDateEnd(date: Date): string {
    const d = new Date(date);
    d.setHours(23, 59, 59, 999);
    return d.toISOString();
  }

  /** 点击 sessionId 标题时，在新标签页打开 dashboardUrl */
  openDashboardUrl(event: MouseEvent, item: SessionReportCard): void {
    event.stopPropagation();
    const url = item.testagentInfo?.dashboardUrl;
    if (url) {
      window.open(url, '_blank', 'noopener,noreferrer');
    }
  }

  copySessionId(event: MouseEvent, sessionId: string): void {
    event.stopPropagation();
    this.copyText(sessionId, '已复制 ID');
  }

  copyCardId(event: MouseEvent, id: string): void {
    event.stopPropagation();
    this.copyText(id, '已复制 ID');
  }

  private copyText(text: string, successMessage: string): void {
    if (!text) return;

    if (navigator.clipboard?.writeText) {
      navigator.clipboard.writeText(text).then(
        () => this.message.success(successMessage),
        () => this.fallbackCopy(text, successMessage)
      );
    } else {
      this.fallbackCopy(text, successMessage);
    }
  }

  private fallbackCopy(text: string, successMessage: string): void {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.style.position = 'fixed';
    textarea.style.opacity = '0';
    document.body.appendChild(textarea);
    textarea.select();
    try {
      document.execCommand('copy');
      this.message.success(successMessage);
    } catch {
      this.message.error('复制失败');
    }
    document.body.removeChild(textarea);
  }

  openReportDetail(item: SessionReportCard, syncUrl: boolean = true, seekTimeSec?: number): void {
    if (!item.sessionId || this.detailLoadingSessionId || !this.groupName) return;

    this.selectedLogSessionId = item.sessionId;
    this.detailLoadingSessionId = item.sessionId;
    this.sessionReportService
      .getSessionReportDetail(this.groupName, item.sessionId, this.buildConfidenceParams())
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.detailLoadingSessionId = null;
        })
      )
      .subscribe({
        next: (detail) => {
          if (!detail) return;
          const reports = (detail.reports ?? []).slice().sort((a, b) => this.toMs(b.createdAt) - this.toMs(a.createdAt));

          const tabs = (reports.length > 0 ? reports : [null]).map((report, index) => {
            const markdown = report ? this.toReportItemMarkdown(report) : '暂无报告内容';
            return {
              id: `${detail.sessionId}-report-${index}`,
              title: report?.title?.trim() || `报告${index + 1}`,
              status: 'completed' as const,
              replySegments: [{ type: 'run_content' as const, text: markdown }],
              runId: detail.sessionId,
              testagentSessionId: detail.testagentSessionId || '',
              testagentVideoUrl: report?.videoUrl || '',
              runType: 'run' as const,
              updatedAt: Date.now(),
              createdAtText: report?.createdAt ? this.formatDateTime(report.createdAt) : '-',
              updatedAtText: report?.updatedAt
                ? this.formatDateTime(report.updatedAt)
                : report?.createdAt
                  ? this.formatDateTime(report.createdAt)
                  : '-',
              bugMark: report
                ? {
                  reportId: report.id,
                  groupName: this.groupName,
                  rows: this.normalizeBugRows(report.results),
                }
                : undefined,
            };
          });
          this.previewService.openTaskTabsPreview({
            title: `${detail.title || '测试报告'} - 报告详情`,
            tabs,
            openKey: Date.now(),
            initialSeekTimeSec: seekTimeSec ?? null,
          });
          if (syncUrl) {
            // 标记已处理，避免 URL 同步回调再次 openReportDetail 覆盖 initialSeekTimeSec
            this.deepLinkHandled = true;
            void this.syncLogReportQueryParams(this.groupName, item.sessionId);
          }
          this.previewService.expandReviewToFractionOfRoot(0.5);
        },
        error: () => {
          this.logDetailErrorText = '报告详情获取失败，请稍后重试。';
        },
      });
  }

  /** BUG 列表点击「所属报告」：复用报告卡片同一入口，并跳转到该 BUG 的开始时间 */
  openBugResultReport(row: BugResultItem): void {
    if (!row?.sessionId) return;
    this.openReportDetail(
      { sessionId: row.sessionId, title: row.sessionTitle || '', reports: [] },
      true,
      this.resolveBugSeekSec(row.duration),
    );
  }

  /** duration.start → 秒；缺失或非法时返回 undefined（打开详情但不跳转） */
  private resolveBugSeekSec(duration: Record<string, unknown> | null | undefined): number | undefined {
    const raw = duration?.['start'];
    if (raw == null || raw === '') return undefined;
    const sec = Number(raw);
    return Number.isFinite(sec) && sec >= 0 ? sec : undefined;
  }

  private loadLogReports(): void {
    if (!this.groupName) return;
    const seq = ++this.logRequestSeq;
    this.logLoading = true;
    this.logErrorText = '';
    this.logDetailErrorText = '';
    const offset = (this.logCurrentPage - 1) * this.pageSize;

    this.sessionReportService
      .getSessionReportsPaged(this.groupName, this.pageSize, offset, this.buildLogFilterParams())
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.logLoading = false;
        })
      )
      .subscribe({
        next: (page) => {
          if (seq !== this.logRequestSeq) return;
          this.logReports = page?.results ?? [];
          this.logTotalCount = Number(page?.count ?? this.logReports.length) || 0;
          this.refreshLogReportCardVms();
          this.refreshLogPagination();
        },
        error: () => {
          if (seq !== this.logRequestSeq) return;
          this.logReports = [];
          this.logTotalCount = 0;
          this.logErrorText = 'Log检查报告列表获取失败，请稍后重试。';
          this.refreshLogReportCardVms();
          this.refreshLogPagination();
        },
      });
  }

  private loadLogRelatedPersonOptions(): void {
    if (!this.groupName) return;
    this.userService
      .getGroupUsers(this.groupName, 500, 0)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          const names = (res.results ?? [])
            .map((u) => String(u.lastName ?? '').trim())
            .filter(Boolean);
          this.logRelatedPersonOptions = Array.from(new Set(names));
        },
        error: () => {
          this.logRelatedPersonOptions = [];
        },
      });
  }

  private loadAiReports(): void {
    if (!this.groupName) return;
    const seq = ++this.aiRequestSeq;
    this.aiLoading = true;
    this.aiErrorText = '';
    const offset = (this.aiCurrentPage - 1) * this.pageSize;

    this.aiResourceRegressionBugReportService
      .getAiResourceRegressionBugReportsPaged(
        this.groupName,
        this.pageSize,
        offset,
        this.buildAiFilterParams()
      )
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          if (seq === this.aiRequestSeq) {
            this.aiLoading = false;
          }
        })
      )
      .subscribe({
        next: (page) => {
          if (seq !== this.aiRequestSeq) return;
          this.aiReports = page?.results ?? [];
          this.aiTotalCount = Number(page?.count ?? this.aiReports.length) || 0;
          this.refreshAiReportCardVms();
          this.refreshAiPagination();
          void this.tryAutoOpenAiReportFromQuery();
        },
        error: () => {
          if (seq !== this.aiRequestSeq) return;
          this.aiReports = [];
          this.aiTotalCount = 0;
          this.aiReportCardVms = [];
          this.aiErrorText = 'AI资源回归BUG检测报告列表获取失败，请稍后重试。';
          this.refreshAiPagination();
        },
      });
  }

  goToLogPage(page: number): void {
    this.refreshLogPagination();
    if (page < 1 || page > this.logTotalPages || page === this.logCurrentPage) return;
    this.logCurrentPage = page;
    this.refreshLogPagination();
    this.loadLogReports();
  }

  goToAiPage(page: number): void {
    this.refreshAiPagination();
    if (page < 1 || page > this.aiTotalPages || page === this.aiCurrentPage) return;
    this.aiCurrentPage = page;
    this.refreshAiPagination();
    this.loadAiReports();
  }

  private refreshLogPagination(): void {
    this.logTotalPages = Math.max(1, Math.ceil(this.logTotalCount / this.pageSize));
    this.logPaginationButtons = this.buildPaginationButtons(this.logCurrentPage, this.logTotalPages);
  }

  private refreshAiPagination(): void {
    this.aiTotalPages = Math.max(1, Math.ceil(this.aiTotalCount / this.pageSize));
    this.aiPaginationButtons = this.buildPaginationButtons(this.aiCurrentPage, this.aiTotalPages);
  }

  private refreshLogReportCardVms(): void {
    this.logReportCardVms = this.logReports.map((item) => ({
      item,
      card: this.buildLogReportCard(item),
    }));
  }

  /** 侧边栏标记是否为 Bug 成功后：本地加减卡片 resultsIsBugCount，不刷新列表接口 */
  private applyLocalBugCountDelta(sessionId: string, delta: number): void {
    const sid = (sessionId || '').trim();
    if (!sid || !delta) return;
    const item = this.logReports.find((r) => (r.sessionId || '') === sid);
    if (!item) return;
    const current = item.resultsIsBugCount ?? 0;
    item.resultsIsBugCount = Math.max(0, current + delta);
    this.refreshLogReportCardVms();
    this.cdr.markForCheck();
  }

  private refreshAiReportCardVms(): void {
    this.aiReportCardVms = this.aiReports.map((item) => ({
      item,
      card: this.buildAiReportCard(item),
    }));
  }

  private buildLogReportCard(item: SessionReportCard): ReportCardVm {
    const fullId = item.testagentSessionId || item.sessionId || '';
    const latestReport = (item.reports ?? [])
      .slice()
      .sort((a, b) => this.toMs(b.createdAt) - this.toMs(a.createdAt))[0];
    const overview = latestReport?.overview;
    const fallbackTotal = Array.isArray(latestReport?.results) ? latestReport.results.length : undefined;
    const confirmedBugCount = item.resultsIsBugCount;
    const metaSource = latestReport?.createdAt || item.testagentInfo?.startTime || item.testagentInfo?.endTime || '';
    const durationSeconds = item.testagentInfo?.durationSeconds;

    return {
      title: item.testagentInfo?.title || item.title || '未知任务',
      displayId: this.truncateId(fullId),
      fullId,
      metaTime: this.formatCardDateTime(metaSource),
      durationText: durationSeconds != null ? this.formatDuration(durationSeconds) : '—',
      stats: this.buildOverviewStats(overview, fallbackTotal, confirmedBugCount),
      tokensText: this.formatTokenUsageText(overview?.tokenUsage),
      tags: this.buildBugSummaryTags(overview?.bugSummary),
      cardKind: 'log',
    };
  }

  private buildAiReportCard(item: AiResourceRegressionBugReportCard): ReportCardVm {
    const fullId = item.id != null ? String(item.id) : '';
    const datasetTypeName = (item.datasetTypeName || '').trim();
    const taskCount = item.taskCount;
    const failedCount = item.algoAbnormalCount;
    const passedCount = taskCount != null && failedCount != null
      ? Math.max(0, taskCount - failedCount)
      : undefined;

    return {
      title: item.title || '未命名报告',
      displayId: datasetTypeName || '—',
      fullId: fullId || datasetTypeName,
      metaTime: this.formatCardDateTime(item.createdAt),
      durationText: '—',
      stats: [
        { label: '总检查数', value: this.displayOverviewValue(taskCount) },
        { label: '通过', value: this.displayOverviewValue(passedCount), tone: 'success' },
        { label: '不通过', value: this.displayOverviewValue(failedCount), tone: 'danger' },
        { label: '已确认BUG', value: this.displayOverviewValue(item.abnormalYCount), tone: 'danger' },
      ],
      tokensText: this.formatAiTotalTokensText(item.totalTokens),
      tags: [],
      cardKind: 'ai',
    };
  }

  private buildOverviewStats(
    overview?: SessionReportOverview,
    fallbackTotal?: number,
    confirmedBugCount?: number
  ): ReportCardStat[] {
    const testcase = overview?.testcaseSummary;
    const total = testcase?.total ?? fallbackTotal;
    const failed = testcase?.failed ?? fallbackTotal;

    return [
      { label: '总用例', value: this.displayOverviewValue(total) },
      { label: '通过', value: this.displayOverviewValue(testcase?.passed), tone: 'success' },
      { label: '不通过', value: this.displayOverviewValue(failed), tone: 'danger' },
      { label: '已确认BUG', value: this.displayOverviewValue(confirmedBugCount), tone: 'danger' },
    ];
  }

  private displayOverviewValue(value: number | undefined): string | number {
    return value != null ? value : '—';
  }

  private buildBugSummaryTags(summary?: SessionReportOverview['bugSummary']): ReportCardTag[] {
    if (!summary) {
      return [];
    }
    return [
      { label: `P0 x${this.displayOverviewValue(summary.p0)}` },
      { label: `P1 x${this.displayOverviewValue(summary.p1)}` },
      { label: `P2 x${this.displayOverviewValue(summary.p2)}` },
    ];
  }

  private formatTokenUsageText(usage?: SessionReportOverview['tokenUsage']): string {
    if (!usage) {
      return '—';
    }
    const input = this.formatTokenCountOptional(usage.inputTokens);
    const output = this.formatTokenCountOptional(usage.outputTokens);
    const total = this.formatTokenCountOptional(usage.totalTokens);
    return `输入 ${input} · 输出 ${output} · 总计 ${total}`;
  }

  private formatTokenCountOptional(value?: number): string {
    if (value == null) {
      return '—';
    }
    return Number.isFinite(value) ? value.toLocaleString('zh-CN') : '—';
  }

  private formatAiTotalTokensText(totalTokens?: number): string {
    if (totalTokens == null || totalTokens === 0) {
      return '—';
    }
    return this.formatTokenCountOptional(totalTokens);
  }

  private truncateId(id: string, max = 8): string {
    if (!id) return '—';
    if (id.length <= max) return id;
    return `${id.slice(0, max)}...`;
  }

  private formatCardDateTime(input: string): string {
    if (!input) return '—';
    const date = new Date(input);
    if (Number.isNaN(date.getTime())) return input;
    const y = date.getFullYear();
    const m = `${date.getMonth() + 1}`.padStart(2, '0');
    const d = `${date.getDate()}`.padStart(2, '0');
    const h = `${date.getHours()}`.padStart(2, '0');
    const min = `${date.getMinutes()}`.padStart(2, '0');
    return `${y}-${m}-${d} ${h}:${min}`;
  }

  private formatDuration(seconds: number): string {
    const total = Math.max(0, Math.floor(seconds));
    const minutes = Math.floor(total / 60);
    const remain = total % 60;
    if (minutes > 0) {
      return `${minutes}分${remain}秒`;
    }
    return `${remain}秒`;
  }

  onLogPaginationClick(item: number | '...'): void {
    if (item === '...') return;
    this.goToLogPage(item);
  }

  onAiPaginationClick(item: number | '...'): void {
    if (item === '...') return;
    this.goToAiPage(item);
  }

  private buildPaginationButtons(currentPage: number, totalPages: number): Array<number | '...'> {
    if (totalPages <= 1) return [];
    const maxVisible = 5;
    let startPage = Math.max(1, currentPage - Math.floor(maxVisible / 2));
    let endPage = Math.min(totalPages, startPage + maxVisible - 1);

    if (endPage - startPage < maxVisible - 1) {
      startPage = Math.max(1, endPage - maxVisible + 1);
    }

    const buttons: Array<number | '...'> = [];
    if (startPage > 1) {
      buttons.push(1);
      if (startPage > 2) buttons.push('...');
    }

    for (let i = startPage; i <= endPage; i++) {
      buttons.push(i);
    }

    if (endPage < totalPages) {
      if (endPage < totalPages - 1) buttons.push('...');
      buttons.push(totalPages);
    }
    return buttons;
  }

  private get groupName(): string {
    return this.userRoleService.getSelectTeam() || '';
  }

  private toReportItemMarkdown(item: SessionReportItem): string {
    return item.report || '(空)';
  }

  private normalizeBugRows(rows: SessionReportBugResult[] | undefined): SessionReportBugResult[] {
    if (!Array.isArray(rows)) return [];
    return rows.map((row) => ({
      ...(row ?? {}),
      duration: this.normalizeDuration(row?.duration),
      bug: String(row?.bug ?? ''),
      reason: String(row?.reason ?? ''),
      operationStep: String(row?.operationStep ?? ''),
      level: String(row?.level ?? ''),
      source: String(row?.source ?? ''),
      isBug: Boolean(row?.isBug),
      type: String(row?.type ?? ''),
    }));
  }

  private normalizeDuration(input: unknown): { start: number; end: number } | undefined {
    if (!input || typeof input !== 'object') return undefined;
    const obj = input as Record<string, unknown>;
    const rawStart = Number(obj.start);
    const rawEnd = Number(obj.end);
    if (!Number.isFinite(rawStart) || !Number.isFinite(rawEnd)) return undefined;
    const start = Math.max(0, rawStart);
    const end = Math.max(start + 0.1, rawEnd);
    return { start, end };
  }

  formatDateTime(input: string): string {
    if (!input) return '-';
    const date = new Date(input);
    if (Number.isNaN(date.getTime())) return input;
    return date.toLocaleString();
  }

  private toMs(input: string): number {
    const ms = Date.parse(input);
    return Number.isNaN(ms) ? 0 : ms;
  }

  openAiReportPreview(item: AiResourceRegressionBugReportCard, syncUrl: boolean = true, taskId?: string): void {
    const groupName = this.groupName;
    if (!groupName) return;
    this.selectedAiId = item?.id ?? null;
    // 后端接口需要 dataset_id（非数据集展示名）
    const datasetId = item?.id != null ? String(item.id) : '';
    if (!datasetId) return;
    this.previewService.openAiReportPreview({
      title: item?.title,
      groupName,
      datasetId,
      setType: item?.setType,
      taskId: taskId || undefined,
      taskCount: item.taskCount,
      algoAbnormalCount: item.algoAbnormalCount,
      abnormalYCount: item.abnormalYCount,
      labeledTaskCount: item.labeledTaskCount,
      recall: item.recall,
      falsePositiveRate: item.falsePositiveRate,
      accuracy: item.accuracy,
    });
    if (syncUrl) {
      void this.syncAiReportQueryParams(groupName, this.getDatasetQueryValue(item), taskId);
    }
    this.previewService.expandReviewToFractionOfRoot(0.5);
  }

  private async tryAutoOpenAiReportFromQuery(): Promise<void> {
    const datasetName = this.deepLinkDatasetName;
    if (!this.aiTestReportEnabled) return;
    if (!datasetName || this.deepLinkHandled || this.deepLinkInProgress) return;

    const currentGroupName = this.groupName;
    if (!currentGroupName) return;
    if (this.deepLinkGroupName && this.deepLinkGroupName !== currentGroupName) return;

    this.deepLinkInProgress = true;
    this.activeTab = 'ai';
    try {
      const target = await this.findAiReportByDatasetName(currentGroupName, datasetName);
      if (!target) {
        this.aiErrorText = `未找到 dataset_name=${datasetName} 对应的资源检查报告`;
        return;
      }

      this.openAiReportPreview(target, false, this.deepLinkTaskId || undefined);
      this.deepLinkHandled = true;
    } catch {
      this.aiErrorText = '根据 URL 自动打开资源检查报告失败，请稍后重试。';
    } finally {
      this.deepLinkInProgress = false;
    }
  }

  private async findAiReportByDatasetName(groupName: string, datasetName: string): Promise<AiResourceRegressionBugReportCard | null> {
    const target = datasetName.trim().toLowerCase();
    if (!target) return null;

    const inCurrentList = this.aiReports.find((item) => this.matchesDatasetName(item, target));
    if (inCurrentList) return inCurrentList;

    const limit = 100;
    let offset = 0;
    let total = Number.MAX_SAFE_INTEGER;

    while (offset < total) {
      const page = await firstValueFrom(
        this.aiResourceRegressionBugReportService.getAiResourceRegressionBugReportsPaged(groupName, limit, offset)
      );
      const list = page?.results ?? [];
      const found = list.find((item) => this.matchesDatasetName(item, target));
      if (found) return found;

      total = Number(page?.count ?? list.length) || list.length;
      if (list.length === 0 || offset + limit >= total) {
        break;
      }
      offset += limit;
    }

    return null;
  }

  private matchesDatasetName(item: AiResourceRegressionBugReportCard, target: string): boolean {
    const id = String(item?.id ?? '')
      .trim()
      .toLowerCase();
    const title = String(item?.title ?? '')
      .trim()
      .toLowerCase();
    const datasetTypeName = String(item?.datasetTypeName ?? '')
      .trim()
      .toLowerCase();
    return target === id || target === title || target === datasetTypeName;
  }

  private isAiReportPreviewOpen(): boolean {
    const state = this.previewService.peekPreviewState();
    return state.isOpen && state.previewMode === 'aiReport';
  }

  private isAiReportPreviewOpenForDataset(datasetName: string): boolean {
    if (!this.isAiReportPreviewOpen()) return false;
    const state = this.previewService.peekPreviewState();
    const report = state.aiReport;
    if (!report) return false;

    const target = datasetName.trim().toLowerCase();
    if (!target) return false;

    const title = String(report.title ?? '').trim().toLowerCase();
    const datasetId = String(report.datasetId ?? '').trim().toLowerCase();
    return target === title || target === datasetId;
  }

  private getDatasetQueryValue(item: AiResourceRegressionBugReportCard): string {
    return String(item?.title ?? item?.datasetTypeName ?? item?.id ?? '').trim();
  }

  private syncAiReportQueryParams(groupName: string, datasetName: string, taskId?: string): Promise<boolean> {
    return this.router.navigate([], {
      relativeTo: this.route,
      queryParams: {
        group_name: groupName || null,
        dataset_name: datasetName || null,
        session_id: null,
        task_id: taskId || null,
      },
      queryParamsHandling: 'merge',
    });
  }

  private clearAiReportQueryParams(): Promise<boolean> {
    return this.router.navigate([], {
      relativeTo: this.route,
      queryParams: {
        group_name: null,
        dataset_name: null,
        task_id: null,
      },
      queryParamsHandling: 'merge',
      replaceUrl: true,
    });
  }

  private async tryAutoOpenLogReportFromQuery(): Promise<void> {
    const sessionId = this.deepLinkSessionId;
    if (!sessionId || this.deepLinkHandled || this.deepLinkInProgress) return;

    const currentGroupName = this.groupName;
    if (!currentGroupName) return;
    if (this.deepLinkGroupName && this.deepLinkGroupName !== currentGroupName) return;

    this.deepLinkInProgress = true;
    this.activeTab = 'log';
    try {
      const target = await this.findLogReportBySessionId(currentGroupName, sessionId);
      if (!target) {
        this.logErrorText = `未找到 session_id=${sessionId} 对应的 Log 检查报告`;
        return;
      }

      this.openReportDetail(target, false);
      this.deepLinkHandled = true;
    } catch {
      this.logErrorText = '根据 URL 自动打开 Log 检查报告失败，请稍后重试。';
    } finally {
      this.deepLinkInProgress = false;
    }
  }

  private async findLogReportBySessionId(groupName: string, sessionId: string): Promise<SessionReportCard | null> {
    const target = sessionId.trim().toLowerCase();
    if (!target) return null;

    const inCurrentList = this.logReports.find((item) => (item.sessionId || '').toLowerCase() === target);
    if (inCurrentList) return inCurrentList;

    const limit = 100;
    let offset = 0;
    let total = Number.MAX_SAFE_INTEGER;

    while (offset < total) {
      const page = await firstValueFrom(this.sessionReportService.getSessionReportsPaged(groupName, limit, offset));
      const list = page?.results ?? [];
      const found = list.find((item) => (item.sessionId || '').toLowerCase() === target);
      if (found) return found;

      total = Number(page?.count ?? list.length) || list.length;
      if (list.length === 0 || offset + limit >= total) {
        break;
      }
      offset += limit;
    }

    return null;
  }

  private isLogReportPreviewOpen(): boolean {
    const state = this.previewService.peekPreviewState();
    return state.isOpen && state.previewMode === 'taskTabs';
  }

  private syncLogReportQueryParams(groupName: string, sessionId: string): Promise<boolean> {
    return this.router.navigate([], {
      relativeTo: this.route,
      queryParams: {
        group_name: groupName || null,
        dataset_name: null,
        session_id: sessionId || null,
      },
      queryParamsHandling: 'merge',
    });
  }

  private clearLogReportQueryParams(): Promise<boolean> {
    return this.router.navigate([], {
      relativeTo: this.route,
      queryParams: {
        group_name: null,
        session_id: null,
      },
      queryParamsHandling: 'merge',
      replaceUrl: true,
    });
  }
}
