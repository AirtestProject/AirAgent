import { AfterViewInit, ChangeDetectorRef, Component, Input, OnChanges, OnDestroy, OnInit, SimpleChanges, ViewEncapsulation } from '@angular/core';
import { firstValueFrom, Subject } from 'rxjs';import { debounceTime, distinctUntilChanged, finalize, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { RedmineConfigStateService } from '../../../../services/core/redmine-config-state.service';
import { RedmineIssueField, UserService } from '../../../../services/core/user.service';
import { AiResourceRegressionBugReportService, DatasetTaskQueryOptions } from '../../../../services/preview/ai-resource-regression-bug-report.service';
import { ResourcePreviewService } from '../../../../services/preview/resource-preview.service';
import {
  RedmineDataField,
  RedmineFieldComponent,
} from '../../../settings/redmine-field/redmine-field.component';

type DatasetTaskLabel = string;

interface DatasetTaskMeta {
  aiResult?: string;
  [key: string]: any;
}

type AbnormalStatus = true | false | undefined;

interface NormalizedDatasetTask {
  id: string | number;
  name: string;
  fid?: string;
  desc?: string;
  meta: DatasetTaskMeta;
  labels: DatasetTaskLabel[];
  abnormal: AbnormalStatus;
  note?: string;
  standard_video_url?: string;
  inspect_video_url?: string;
}

interface DatasetTaskRowVm {
  task: NormalizedDatasetTask;
  algoAbnormal: boolean;
  aiResultFull: string;
  aiResultShort: string;
  algorithmLabel: string;
  humanLabel: string;
}

interface DatasetTaskDetail {
  id: string | number;
  name: string;
  desc: string;
  aiResult: string;
  abnormal: AbnormalStatus;
  labels: DatasetTaskLabel[];
  updatedAt: string;
  updatedBy: string;
  note: string;
  redmineUrl: string;
  standardLibrary: string;
  standardVideoUrl: string;
  standardVideoCoverUrl: string;
  standardImageUrl: string;
  videoUrl: string;
  videoCoverUrl: string;
  inspectImageUrl: string;
}

/** 提单预填用的用例摘要 */
interface FileIssueTaskSource {
  id: string | number;
  name: string;
  note?: string;
  desc?: string;
  aiResult?: string;
  videoUrl?: string;
  inspectImageUrl?: string;
}

interface AiReportStats {
  total: number | null;
  abnormal: number | null;
  humanAbnormal: number | null;
  humanMarked: number | null;
  metrics: {
    recall: number | null;
    false_positive_rate: number | null;
    accuracy: number | null;
  };
}

@Component({
  selector: 'app-ai-report-preview-page',
  templateUrl: './ai-report-preview-page.component.html',
  styleUrls: ['./ai-report-preview-page.component.less'],
  encapsulation: ViewEncapsulation.None
})
export class AiReportPreviewPageComponent implements OnInit, AfterViewInit, OnChanges, OnDestroy {
  private readonly destroy$ = new Subject<void>();
  private readonly searchQuery$ = new Subject<string>();

  @Input() groupName = '';
  @Input() datasetId = '';
  @Input() setType?: number;
  @Input() title?: string;
  /** 深度链接：加载完任务列表后自动跳转到该 taskId 的详情 */
  @Input() deepLinkTaskId?: string;
  @Input() taskCount?: number;
  @Input() algoAbnormalCount?: number;
  @Input() abnormalYCount?: number;
  @Input() labeledTaskCount?: number;
  @Input() recall?: number;
  @Input() falsePositiveRate?: number;
  @Input() accuracy?: number;

  loading = true;
  tasksLoading = false;
  tasksLoaded = false;
  errorMessage = '';

  groupInputValue = '';
  datasetInputValue = '';

  tasks: NormalizedDatasetTask[] = [];
  viewMode: 'list' | 'detail' = 'list';
  detailLoading = false;
  detailErrorMessage = '';
  selectedTaskDetail: DatasetTaskDetail | null = null;
  annotationAbnormal: boolean | null = null;
  annotationNote = '';
  annotationSubmitting = false;
  annotationMessage = '';
  previewImageSrc: string | null = null;

  searchQuery = '';
  algoFilter: 'all' | 'abnormal' | 'normal' = 'all';
  humanFilter: 'all' | 'bug' | 'notbug' | 'unmarked' = 'all';

  currentPage = 1;
  pageSize = 20;
  totalCount = 0;
  pagedTaskRows: DatasetTaskRowVm[] = [];
  totalPages = 1;
  paginationButtons: Array<number | '...'> = [];
  detailAlgorithmLabel = '';

  /** 列表多选合并提单 */
  taskMultiSelectMode = false;
  private selectedTaskMap = new Map<string, NormalizedDatasetTask>();
  filingIssueLoading = false;

  stats: AiReportStats = {
    total: null,
    abnormal: null,
    humanAbnormal: null,
    humanMarked: null,
    metrics: {
      recall: null,
      false_positive_rate: null,
      accuracy: null
    }
  };

  updateTimeText = '';

  private initialized = false;
  private deepLinkConsumed = false;
  private detailRequestSeq = 0;
  /** 已从详情接口拉取过完整数据的 taskId */
  private fetchedDetailTaskId: string | null = null;

  constructor(
    private aiService: AiResourceRegressionBugReportService,
    private redmineConfigState: RedmineConfigStateService,
    private userService: UserService,
    private modal: NzModalService,
    private message: NzMessageService,
    private previewService: ResourcePreviewService,
    private cdr: ChangeDetectorRef,
  ) {}

  get selectedTaskCount(): number {
    return this.selectedTaskMap.size;
  }

  ngOnInit(): void {
    this.searchQuery$
      .pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe(() => {
        if (!this.initialized) return;
        this.currentPage = 1;
        void this.loadDatasetTasks(1);
      });
  }

  async ngAfterViewInit(): Promise<void> {
    try {
      this.groupInputValue = this.groupName || '';
      this.datasetInputValue = this.datasetId || '';
      this.applySummaryInputs();

      if (this.groupInputValue && this.datasetInputValue) {
        await this.loadDatasetTasks(1);
      }
      this.initialized = true;
    } finally {
      this.loading = false;
      this.cdr.detectChanges();
    }
  }

  async ngOnChanges(changes: SimpleChanges): Promise<void> {
    const groupChanged = 'groupName' in changes;
    const datasetChanged = 'datasetId' in changes;
    const setTypeChanged = 'setType' in changes;
    const titleChanged = 'title' in changes;
    const taskIdChanged = 'deepLinkTaskId' in changes;
    const summaryChanged = 'taskCount' in changes
      || 'algoAbnormalCount' in changes
      || 'abnormalYCount' in changes
      || 'labeledTaskCount' in changes
      || 'recall' in changes
      || 'falsePositiveRate' in changes
      || 'accuracy' in changes;

    if (summaryChanged) {
      this.applySummaryInputs();
    }

    if (taskIdChanged && !groupChanged && !datasetChanged && !titleChanged) {
      if (!this.deepLinkConsumed && this.initialized && this.tasksLoaded && this.deepLinkTaskId) {
        void this.consumeDeepLinkTask(this.deepLinkTaskId);
      }
      return;
    }

    if (!groupChanged && !datasetChanged && !setTypeChanged && !titleChanged) return;

    this.groupInputValue = this.groupName || '';
    this.datasetInputValue = this.datasetId || '';
    this.deepLinkConsumed = false;

    if (!this.initialized) return;

    this.viewMode = 'list';
    this.selectedTaskDetail = null;
    this.fetchedDetailTaskId = null;
    this.detailErrorMessage = '';
    this.annotationMessage = '';
    this.searchQuery = '';
    this.algoFilter = 'all';
    this.humanFilter = 'all';
    this.currentPage = 1;

    if (!this.groupInputValue || !this.datasetInputValue) return;

    await this.loadDatasetTasks(1);
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  async loadDatasetTasks(page = 1, options?: { skipDeepLink?: boolean }): Promise<void> {
    this.tasksLoading = true;
    this.errorMessage = '';
    this.tasksLoaded = false;

    const groupName = (this.groupInputValue || '').trim();
    const datasetId = (this.datasetInputValue || '').trim();
    const datasetName = (this.title || '').trim();
    const safePage = Math.max(1, page);

    if (!groupName || !datasetId) {
      this.errorMessage = '请输入项目组和数据集名称';
      this.tasksLoading = false;
      this.tasksLoaded = true;
      this.tasks = [];
      this.totalCount = 0;
      this.currentPage = 1;
      this.viewMode = 'list';
      this.selectedTaskDetail = null;
      this.fetchedDetailTaskId = null;
      this.rebuildPagedTasks();
      return;
    }

    try {
      const offset = (safePage - 1) * this.pageSize;
      const pageData = await firstValueFrom(
        this.aiService.getDatasetTasks(
          groupName,
          datasetName,
          this.pageSize,
          offset,
          this.buildTaskListQueryOptions()
        )
      );

      const pageItems = pageData.results || [];
      this.tasks = pageItems
        .map((raw) => this.normalizeDatasetTask(raw))
        .filter((t): t is NormalizedDatasetTask => Boolean(t && t.id !== '' && t.id != null));
      this.totalCount = Number(pageData.count ?? this.tasks.length) || 0;
      this.totalPages = Math.max(1, Math.ceil(this.totalCount / this.pageSize));
      this.currentPage = Math.min(safePage, this.totalPages);

      this.updateTimeText = `更新时间: ${new Date().toLocaleString()}`;
      this.tasksLoaded = true;
      this.rebuildPagedTasks();
      this.cdr.markForCheck();

      if (!options?.skipDeepLink && !this.deepLinkConsumed && this.deepLinkTaskId) {
        void this.consumeDeepLinkTask(this.deepLinkTaskId);
      }
    } catch (e: any) {
      console.error('加载任务列表失败:', e);
      this.errorMessage = '加载任务列表失败，请稍后重试。';
      this.tasks = [];
      this.totalCount = 0;
      this.currentPage = 1;
      this.tasksLoaded = true;
      this.viewMode = 'list';
      this.selectedTaskDetail = null;
      this.fetchedDetailTaskId = null;
      this.rebuildPagedTasks();
    } finally {
      this.tasksLoading = false;
      this.cdr.markForCheck();
    }
  }

  private async consumeDeepLinkTask(taskId: string): Promise<void> {
    this.deepLinkConsumed = true;
    this.previewService.clearAiReportDeepLinkTaskId();
    await this.openDeepLinkedTask(taskId);
  }

  private async openDeepLinkedTask(taskId: string): Promise<void> {
    const found = this.tasks.find((t) => String(t.id) === taskId);
    if (found) {
      await this.openTaskDetail(found.id);
      return;
    }
    await this.openTaskDetail(taskId);
  }

  private applySummaryInputs(): void {
    this.stats = {
      total: this.taskCount ?? null,
      abnormal: this.algoAbnormalCount ?? null,
      humanAbnormal: this.abnormalYCount ?? null,
      humanMarked: this.labeledTaskCount ?? null,
      metrics: {
        recall: this.recall ?? null,
        false_positive_rate: this.falsePositiveRate ?? null,
        accuracy: this.accuracy ?? null,
      }
    };
  }

  private normalizeDatasetTask(raw: any): NormalizedDatasetTask | null {
    if (!raw || typeof raw !== 'object') return null;

    const metaRaw = raw.meta && typeof raw.meta === 'object' ? raw.meta : {};
    const labelsRaw = Array.isArray(raw.labels) ? raw.labels : [];
    const aiResultFromRoot = raw.aiResult ?? raw.resultText;
    const meta: DatasetTaskMeta = { ...metaRaw };
    if (aiResultFromRoot != null && meta.aiResult == null) {
      meta.aiResult = String(aiResultFromRoot);
    }

    const labels = labelsRaw.map((item: any) => {
      if (typeof item === 'string') return item;
      if (item && typeof item === 'object') return String(item.name ?? item.label ?? '');
      return '';
    }).filter(Boolean);

    return {
      id: raw.id ?? raw.taskId ?? '',
      name: raw.name ?? raw.taskName ?? raw.title ?? raw.fid ?? '',
      fid: raw.fid ?? raw.fileId ?? undefined,
      desc: raw.desc != null ? String(raw.desc) : '',
      meta,
      labels,
      abnormal: (raw.abnormal !== undefined ? raw.abnormal : raw.humanAbnormal) as AbnormalStatus,
      note: raw.note ?? '',
      standard_video_url: raw.standardVideoUrl ?? undefined,
      inspect_video_url: raw.inspectVideoUrl ?? undefined
    };
  }

  private rebuildPagedTasks(): void {
    this.refreshPaginationState();
    this.pagedTaskRows = this.tasks.map((task) => this.buildTaskRowVm(task));
  }

  private refreshPaginationState(): void {
    this.totalPages = Math.max(1, Math.ceil(this.totalCount / this.pageSize));
    this.paginationButtons = this.buildPaginationButtonList(this.currentPage, this.totalPages);
  }

  private buildTaskRowVm(task: NormalizedDatasetTask): DatasetTaskRowVm {
    const aiResultFull = this.getTaskAiResult(task);
    return {
      task,
      algoAbnormal: this.isAlgoAbnormal(task),
      aiResultFull,
      aiResultShort: this.getAiResultShort(aiResultFull),
      algorithmLabel: this.getAlgorithmLabel(task.labels),
      humanLabel: this.getHumanLabel(task)
    };
  }

  private buildPaginationButtonList(currentPage: number, totalPages: number): Array<number | '...'> {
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

    for (let i = startPage; i <= endPage; i++) buttons.push(i);

    if (endPage < totalPages) {
      if (endPage < totalPages - 1) buttons.push('...');
      buttons.push(totalPages);
    }

    return buttons;
  }

  trackByTaskRowVm = (_: number, row: DatasetTaskRowVm): string => String(row.task.id);
  trackByPaginationItem = (_: number, item: number | '...'): string => String(item);

  goToPage(page: number): void {
    if (page < 1 || page > this.totalPages || page === this.currentPage || this.tasksLoading) return;
    void this.loadDatasetTasks(page, { skipDeepLink: true });
    document.getElementById('tasksSection')?.scrollIntoView({ behavior: 'smooth' });
  }

  onPaginationClick(item: number | '...'): void {
    if (item === '...') return;
    this.goToPage(item);
  }

  onSearchInput(value: string): void {
    this.searchQuery = value;
    this.searchQuery$.next(value);
  }

  onAlgoFilterChange(value: string): void {
    this.algoFilter = value as AiReportPreviewPageComponent['algoFilter'];
    this.currentPage = 1;
    void this.loadDatasetTasks(1);
  }

  onHumanFilterChange(value: string): void {
    this.humanFilter = value as AiReportPreviewPageComponent['humanFilter'];
    this.currentPage = 1;
    void this.loadDatasetTasks(1);
  }

  private buildTaskListQueryOptions(): DatasetTaskQueryOptions {
    const options: DatasetTaskQueryOptions = {};
    const name = this.searchQuery.trim();
    if (name) {
      options.name = name;
    }

    if (this.algoFilter === 'abnormal') {
      options.labelName = '算法判定异常';
    } else if (this.algoFilter === 'normal') {
      options.labelName = '算法判定正常';
    }

    if (this.humanFilter === 'bug') {
      options.abnormal = true;
    } else if (this.humanFilter === 'notbug') {
      options.abnormal = false;
    } else if (this.humanFilter === 'unmarked') {
      options.abnormal = null;
    }

    if (this.setType != null) {
      options.setType = this.setType;
    }

    return options;
  }

  isAlgoAbnormal(task: NormalizedDatasetTask): boolean {
    return (task.labels || []).includes('算法判定异常');
  }

  getAlgorithmLabel(labels: DatasetTaskLabel[]): string {
    if (!labels || !Array.isArray(labels)) return '-';
    if (labels.includes('算法判定异常')) return '算法判定异常';
    if (labels.includes('算法判定正常')) return '算法判定正常';
    return labels.join(', ') || '-';
  }

  getAiResultShort(aiResult?: string): string {
    if (!aiResult) return '-';
    if (String(aiResult).includes('未发现异常')) return '未发现异常';
    const firstLine = String(aiResult).split('\n')[0] ?? '';
    return firstLine.length > 50 ? firstLine.substring(0, 50) + '...' : firstLine;
  }

  getTaskAiResult(task: NormalizedDatasetTask): string {
    return String(task.meta?.aiResult ?? '');
  }

  onVideoPlay(event: Event): void {
    const source = event.target as HTMLVideoElement;
    const grid = source.closest('.task-detail-video-grid');
    if (!grid) return;
    (grid.querySelectorAll('video') as NodeListOf<HTMLVideoElement>).forEach(v => {
      if (v !== source && v.paused) {
        v.play().catch(() => {});
      }
    });
  }

  onVideoPause(event: Event): void {
    const source = event.target as HTMLVideoElement;
    const grid = source.closest('.task-detail-video-grid');
    if (!grid) return;
    (grid.querySelectorAll('video') as NodeListOf<HTMLVideoElement>).forEach(v => {
      if (v !== source && !v.paused) {
        v.pause();
      }
    });
  }

  showTaskDetail(taskId: string | number): void {
    this.exitTaskMultiSelectMode();
    void this.openTaskDetail(taskId);
  }

  get hasPreviousTask(): boolean {
    const index = this.getCurrentTaskIndexInNavigationList();
    if (index > 0) return true;
    return index === 0 && this.currentPage > 1;
  }

  get hasNextTask(): boolean {
    const index = this.getCurrentTaskIndexInNavigationList();
    if (index < 0) return false;
    if (index < this.tasks.length - 1) return true;
    return this.currentPage < this.totalPages;
  }

  get detailHeaderTitle(): string {
    const name = (this.selectedTaskDetail?.name || '').trim();
    return name || '任务详情';
  }

  openPreviousTask(): void {
    void this.goToPreviousTask();
  }

  openNextTask(): void {
    void this.goToNextTask();
  }

  private async goToPreviousTask(): Promise<void> {
    if (this.detailLoading || this.tasksLoading) return;

    const index = this.getCurrentTaskIndexInNavigationList();
    if (index < 0) return;

    if (index > 0) {
      await this.openTaskDetail(this.tasks[index - 1].id);
      return;
    }

    if (this.currentPage <= 1) return;

    const previousPage = this.currentPage - 1;
    await this.loadDatasetTasks(previousPage, { skipDeepLink: true });
    if (!this.tasks.length) return;

    await this.openTaskDetail(this.tasks[this.tasks.length - 1].id);
  }

  private async goToNextTask(): Promise<void> {
    if (this.detailLoading || this.tasksLoading) return;

    const index = this.getCurrentTaskIndexInNavigationList();
    if (index < 0) return;

    if (index < this.tasks.length - 1) {
      await this.openTaskDetail(this.tasks[index + 1].id);
      return;
    }

    if (this.currentPage >= this.totalPages) return;

    const nextPage = this.currentPage + 1;
    await this.loadDatasetTasks(nextPage, { skipDeepLink: true });
    if (!this.tasks.length) return;

    await this.openTaskDetail(this.tasks[0].id);
  }

  private async openTaskDetail(taskId: string | number): Promise<void> {
    const normalizedTaskId = String(taskId);
    if (
      this.fetchedDetailTaskId === normalizedTaskId
      && this.viewMode === 'detail'
      && String(this.selectedTaskDetail?.id ?? '') === normalizedTaskId
      && !this.detailErrorMessage
    ) {
      return;
    }

    const groupName = (this.groupInputValue || this.groupName || '').trim();
    if (!groupName) {
      this.detailErrorMessage = '缺少项目组参数，无法加载详情。';
      return;
    }

    const requestSeq = ++this.detailRequestSeq;
    this.viewMode = 'detail';
    this.detailLoading = true;
    this.detailErrorMessage = '';
    this.selectedTaskDetail = null;
    this.closeImagePreview();
    this.cdr.markForCheck();

    try {
      const raw = await firstValueFrom(this.aiService.getDatasetTaskDetail(taskId, groupName));
      if (requestSeq !== this.detailRequestSeq) {
        return;
      }

      this.selectedTaskDetail = this.normalizeDatasetTaskDetail(raw, taskId);
      this.fetchedDetailTaskId = normalizedTaskId;
      this.detailAlgorithmLabel = this.getAlgorithmLabel(this.selectedTaskDetail.labels);
      this.annotationAbnormal = this.selectedTaskDetail.abnormal === true
        ? true
        : this.selectedTaskDetail.abnormal === false
          ? false
          : null;
      this.annotationNote = this.selectedTaskDetail.note || '';
      this.annotationMessage = '';
      this.previewService.requestAiReportTaskIdInUrl(normalizedTaskId);
      void this.loadStandardLibraryMedia(groupName, this.selectedTaskDetail);
    } catch (error) {
      if (requestSeq !== this.detailRequestSeq) {
        return;
      }
      console.error('加载任务详情失败:', error);
      this.detailErrorMessage = '加载任务详情失败，请稍后重试。';
    } finally {
      if (requestSeq === this.detailRequestSeq) {
        this.detailLoading = false;
        this.cdr.detectChanges();
      }
    }
  }

  private getCurrentTaskIndexInNavigationList(): number {
    const detail = this.selectedTaskDetail;
    if (!detail) return -1;
    const targetId = String(detail.id);
    return this.tasks.findIndex((task) => String(task.id) === targetId);
  }

  backToList(): void {
    this.viewMode = 'list';
    this.detailErrorMessage = '';
    this.annotationMessage = '';
    this.detailRequestSeq += 1;
    this.detailLoading = false;
    this.fetchedDetailTaskId = null;
    this.selectedTaskDetail = null;
    this.closeImagePreview();
    this.previewService.requestAiReportTaskIdInUrl(null);
  }
  private normalizeDatasetTaskDetail(raw: any, fallbackId: string | number): DatasetTaskDetail {
    const obj = (raw && typeof raw === 'object') ? raw : {};
    const meta = (obj.meta && typeof obj.meta === 'object') ? obj.meta : {};
    const labelsRaw = Array.isArray(obj.labels) ? obj.labels : [];
    const labels = labelsRaw.map((item: any) => {
      if (typeof item === 'string') return item;
      if (item && typeof item === 'object') return String(item.name ?? item.label ?? '');
      return '';
    }).filter(Boolean);

    const videoUrl = this.readMediaUrl(obj.videoUrl ?? obj.inspectVideoUrl ?? obj.inspect_video_url);
    const inspectImageUrl = videoUrl ? '' : this.readFileWebpUrl(obj.files);

    return {
      id: obj.id ?? fallbackId,
      name: String(obj.name ?? obj.taskName ?? obj.title ?? '-'),
      desc: String(obj.desc ?? ''),
      aiResult: String(meta.aiResult ?? obj.aiResult ?? ''),
      abnormal: (obj.abnormal !== undefined ? obj.abnormal : obj.humanAbnormal) as AbnormalStatus,
      labels,
      updatedAt: String(obj.updatedAt ?? ''),
      updatedBy: String(obj.updatedBy ?? ''),
      note: String(obj.note ?? ''),
      redmineUrl: String(obj.redmineUrl ?? ''),
      standardLibrary: String(meta.datasetName ?? obj.datasetName ?? ''),
      standardVideoUrl: '',
      standardVideoCoverUrl: '',
      standardImageUrl: '',
      videoUrl,
      videoCoverUrl: String(obj.videoCoverUrl ?? obj.video_cover_url ?? ''),
      inspectImageUrl,
    };
  }

  private async loadStandardLibraryMedia(groupName: string, detail: DatasetTaskDetail): Promise<void> {
    const datasetName = (detail.standardLibrary || '').trim();
    if (!datasetName || !detail.name) return;

    try {
      const rawList = await firstValueFrom(
        this.aiService.getDatasetTaskByExactName(groupName, datasetName, detail.name, 5)
      );
      const first = Array.isArray(rawList) && rawList.length > 0 ? rawList[0] : null;
      const obj = (first && typeof first === 'object') ? first as any : {};
      const standardVideoUrl = this.readMediaUrl(obj.videoUrl ?? obj.video_url);

      if (standardVideoUrl) {
        detail.standardVideoUrl = standardVideoUrl;
        detail.standardVideoCoverUrl = this.readMediaUrl(obj.videoCoverUrl ?? obj.video_cover_url);
        detail.standardImageUrl = '';
      } else {
        detail.standardVideoUrl = '';
        detail.standardVideoCoverUrl = '';
        detail.standardImageUrl = this.readFileWebpUrl(obj.files);
      }

      this.cdr.markForCheck();
    } catch (error) {
      console.warn('标准库资源加载失败:', error);
    }
  }

  private readMediaUrl(value: unknown): string {
    if (value == null) return '';
    return String(value).trim();
  }

  private readFileWebpUrl(files: unknown): string {
    if (!Array.isArray(files) || !files.length) return '';
    const file = files[0];
    if (!file || typeof file !== 'object') return '';
    return this.readMediaUrl((file as any).file_webp_url ?? (file as any).fileWebpUrl);
  }

  hasDetailMedia(detail: DatasetTaskDetail): boolean {
    return Boolean(
      detail.standardVideoUrl
      || detail.standardImageUrl
      || detail.videoUrl
      || detail.inspectImageUrl
    );
  }

  get canSubmitAnnotation(): boolean {
    return this.annotationAbnormal === true || this.annotationAbnormal === false;
  }

  async submitAnnotation(): Promise<void> {
    const detail = this.selectedTaskDetail;
    if (!detail) return;

    if (!this.canSubmitAnnotation) {
      this.annotationMessage = '请先选择"是bug"或"不是bug"再提交。';
      return;
    }

    const groupName = (this.groupInputValue || this.groupName || '').trim();
    if (!groupName) {
      this.annotationMessage = '缺少组信息，无法提交。';
      return;
    }

    this.annotationSubmitting = true;
    this.annotationMessage = '';
    try {
      await firstValueFrom(this.aiService.updateDatasetTaskAnnotation(
        detail.id,
        groupName,
        {
          abnormal: this.annotationAbnormal as boolean,
          note: (this.annotationNote || '').trim()
        }
      ));

      detail.abnormal = this.annotationAbnormal as AbnormalStatus;
      detail.note = (this.annotationNote || '').trim();

      const target = this.tasks.find((t) => String(t.id) === String(detail.id));
      if (target) {
        target.abnormal = this.annotationAbnormal as AbnormalStatus;
        target.note = detail.note;
      }
      this.rebuildPagedTasks();
      this.annotationMessage = '标注提交成功';
    } catch (error) {
      console.error('提交标注失败:', error);
      this.annotationMessage = '标注提交失败，请稍后重试';
    } finally {
      this.annotationSubmitting = false;
    }
  }

  getHumanLabelClass(task: NormalizedDatasetTask): string {
    if (task.abnormal === true) return 'label-abnormal';
    if (task.abnormal === false) return 'label-normal';
    return '';
  }

  getHumanLabel(task: NormalizedDatasetTask): string {
    if (task.abnormal === true) return '是bug';
    if (task.abnormal === false) return '不是bug';
    return '-';
  }

  formatStatValue(value: number | null): string | number {
    return value == null ? '—' : value;
  }

  formatPercentValue(value: number | null | undefined): string {
    if (value == null) return '—';
    const num = Number(value);
    if (!Number.isFinite(num)) return '—';

    const percent = num >= 0 && num <= 1 ? num * 100 : num;
    const rounded = Math.round(percent * 100) / 100;
    return `${rounded}%`;
  }

  openImagePreview(imageUrl: string): void {
    const src = (imageUrl || '').trim();
    if (!src) return;
    this.previewImageSrc = src;
  }

  closeImagePreview(): void {
    this.previewImageSrc = null;
  }

  // ─── 需求管理系统提单 ─────────────────────────────────────────────────

  toggleTaskMultiSelectMode(): void {
    if (this.taskMultiSelectMode) {
      this.exitTaskMultiSelectMode();
      return;
    }
    this.taskMultiSelectMode = true;
    this.selectedTaskMap = new Map();
    this.cdr.markForCheck();
  }

  exitTaskMultiSelectMode(): void {
    if (!this.taskMultiSelectMode && this.selectedTaskMap.size === 0) return;
    this.taskMultiSelectMode = false;
    this.selectedTaskMap = new Map();
    this.cdr.markForCheck();
  }

  isTaskSelected(taskId: string | number): boolean {
    return this.selectedTaskMap.has(String(taskId));
  }

  toggleTaskSelection(task: NormalizedDatasetTask, event?: Event): void {
    event?.stopPropagation();
    const key = String(task.id);
    if (this.selectedTaskMap.has(key)) this.selectedTaskMap.delete(key);
    else this.selectedTaskMap.set(key, task);
    this.selectedTaskMap = new Map(this.selectedTaskMap);
    this.cdr.markForCheck();
  }

  onListFileIssue(task: NormalizedDatasetTask, event?: Event): void {
    event?.stopPropagation();
    this.openFileIssue([this.toFileIssueSourceFromTask(task)]);
  }

  onMergeFileIssue(): void {
    const sources = Array.from(this.selectedTaskMap.values()).map((t) => this.toFileIssueSourceFromTask(t));
    if (!sources.length) {
      this.message.warning('请先勾选要提单的用例');
      return;
    }
    this.openFileIssue(sources);
  }

  onDetailFileIssue(): void {
    const detail = this.selectedTaskDetail;
    if (!detail) return;
    this.openFileIssue([this.toFileIssueSourceFromDetail(detail)]);
  }

  private toFileIssueSourceFromTask(task: NormalizedDatasetTask): FileIssueTaskSource {
    return {
      id: task.id,
      name: task.name || '',
      note: task.note || '',
      desc: task.desc || '',
      aiResult: this.getTaskAiResult(task),
      videoUrl: task.inspect_video_url || '',
    };
  }

  private toFileIssueSourceFromDetail(detail: DatasetTaskDetail): FileIssueTaskSource {
    return {
      id: detail.id,
      name: detail.name || '',
      note: detail.note || '',
      desc: detail.desc || '',
      aiResult: detail.aiResult || '',
      videoUrl: detail.videoUrl || '',
      inspectImageUrl: detail.inspectImageUrl || '',
    };
  }

  private openFileIssue(sources: FileIssueTaskSource[]): void {
    const groupName = (this.groupInputValue || this.groupName || '').trim();
    if (!groupName) {
      this.message.warning('缺少组信息，无法提单');
      return;
    }
    if (!sources.length) {
      this.message.warning('请选择要提单的用例');
      return;
    }

    const config = this.redmineConfigState.snapshot;
    const defaults = this.extractDefaultsFromExtras(config?.extras);
    if (!config?.host || !config?.project || !config?.tracker) {
      this.message.warning('请先在资源中心完成Redmine配置');
      return;
    }
    if (this.filingIssueLoading) return;

    this.filingIssueLoading = true;
    this.cdr.markForCheck();
    this.userService
      .getRedmineIssueFields({
        host: config.host.trim(),
        project: config.project.trim(),
        tracker: String(config.tracker).trim(),
        groupName,
      })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.filingIssueLoading = false;
          this.cdr.markForCheck();
        }),
      )
      .subscribe({
        next: (res) => {
          const fields = this.buildIssueDataFields(res, defaults, sources, groupName);
          if (!fields.length) {
            this.message.error('无字段需要填写');
            return;
          }
          this.openIssueModal(fields, groupName, sources.map((s) => s.id));
        },
        error: (err) => {
          const msg = err?.error?.msg || err?.error?.detail || err?.message || '获取提单字段失败';
          this.message.error(typeof msg === 'string' ? msg : '获取提单字段失败');
        },
      });
  }

  private openIssueModal(
    dataFields: RedmineDataField[],
    groupName: string,
    taskIds: Array<string | number>,
  ): void {
    this.modal.create({
      nzTitle: taskIds.length > 1 ? `合并提单（${taskIds.length} 条）` : '提单',
      nzContent: RedmineFieldComponent,
      nzData: { dataFields, type: 'demo-page', group: groupName },
      nzWidth: 840,
      nzCentered: true,
      nzClassName: 'agno-redmine-fields-modal',
      nzOkText: '提交',
      nzCancelText: '取消',
      nzMaskClosable: false,
      nzOnOk: (instance: RedmineFieldComponent) => {
        const form = instance.redmineFieldsForm;
        if (!form) return false;
        Object.values(form.controls).forEach((c) => {
          c.markAsDirty();
          c.updateValueAndValidity();
        });
        if (form.invalid) {
          this.message.error('请填写完整必填字段');
          return false;
        }
        const extras = this.normalizeIssueExtras(form.value as Record<string, unknown>);
        return new Promise<boolean>((resolve) => {
          this.aiService
            .submitDatasetTaskRedmineIssue({
              groupName,
              tasks: taskIds,
              extras,
            })
            .pipe(takeUntil(this.destroy$))
            .subscribe({
              next: () => {
                this.message.success('提单成功');
                this.exitTaskMultiSelectMode();
                resolve(true);
              },
              error: (err) => {
                const msg = err?.error?.msg || err?.error?.detail || err?.message || '提单失败';
                this.message.error(typeof msg === 'string' ? msg : '提单失败');
                resolve(false);
              },
            });
        });
      },
    });
  }

  private buildIssueDataFields(
    res: unknown,
    defaults: Record<string, unknown>,
    sources: FileIssueTaskSource[],
    groupName: string,
  ): RedmineDataField[] {
    const schema = this.normalizeIssueFields(res);
    const first = sources[0];
    const datasetName = (this.title || '').trim();
    const caseName = (first?.name || '').trim();
    const subjectExtra = datasetName
      ? (caseName ? `【${datasetName}】${caseName}` : `【${datasetName}】`)
      : caseName;
    const descriptionExtra = sources
      .map((src, i) => {
        const parts = [
          sources.length > 1 ? `【用例 ${i + 1}】` : '',
          datasetName ? `datasetName：${datasetName}` : '',
          src.name ? `名称：${src.name}` : '',
          src.note ? `备注：${src.note}` : '',
          src.desc ? `描述：${src.desc}` : '',
          src.aiResult ? `检测结果：${src.aiResult}` : '',
          src.videoUrl ? `视频：${src.videoUrl}` : '',
          src.inspectImageUrl ? `图片：${src.inspectImageUrl}` : '',
          `查看链接：${this.buildTaskViewUrl(src.id)}`,
        ].filter(Boolean);
        return parts.join('\n');
      })
      .filter(Boolean)
      .join('\n\n');

    return schema.map((field) => {
      let value = defaults[field.id] !== undefined ? defaults[field.id] : field.default;
      if (field.id === 'subject') {
        // 主题固定为【datasetName】用例名称；默认字段里的 subject 不追加覆盖
        value = subjectExtra;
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

  /** 生成可直达该用例详情的查看地址（group_name + dataset_name + task_id） */
  private buildTaskViewUrl(taskId: string | number): string {
    const url = new URL(window.location.href);
    const group = (this.groupInputValue || this.groupName || '').trim();
    const datasetName = (this.title || '').trim();
    if (group) url.searchParams.set('group_name', group);
    if (datasetName) url.searchParams.set('dataset_name', datasetName);
    url.searchParams.set('task_id', String(taskId));
    url.searchParams.delete('session_id');
    return url.toString();
  }

  private normalizeIssueFields(res: unknown): RedmineDataField[] {
    const list: unknown[] = Array.isArray(res)
      ? res
      : Array.isArray((res as { results?: unknown[] })?.results)
        ? (res as { results: unknown[] }).results
        : [];

    return list
      .map((raw) => {
        const item = raw as Record<string, unknown>;
        const optionsRaw = (item['options'] ?? null) as RedmineIssueField['options'] | null;
        return {
          id: String(item['id'] ?? ''),
          name: String(item['name'] ?? ''),
          format: String(item['format'] ?? 'text'),
          position: Number(item['position'] ?? 0),
          required: !!(item['required'] ?? false),
          multiple: !!(item['multiple'] ?? false),
          default: item['default'],
          options: Array.isArray(optionsRaw)
            ? optionsRaw.map((op) => ({
                id: (op as { id?: string | number }).id as string | number,
                name: String((op as { name?: string }).name ?? ''),
              }))
            : null,
        } as RedmineDataField;
      })
      .filter((f) => !!f.id)
      .sort((a, b) => a.position - b.position);
  }

  private extractDefaultsFromExtras(extras: unknown): Record<string, unknown> {
    if (!extras) return {};
    if (Array.isArray(extras)) {
      const map: Record<string, unknown> = {};
      for (const item of extras) {
        const row = item as Record<string, unknown>;
        const id = String(row['id'] ?? '');
        if (id) map[id] = row['default'];
      }
      return map;
    }
    if (typeof extras === 'object') {
      const obj = extras as Record<string, unknown>;
      if (JSON.stringify(obj) === '{}') return {};
      return { ...obj };
    }
    return {};
  }

  private normalizeIssueExtras(raw: Record<string, unknown>): Record<string, unknown> {
    const extras: Record<string, unknown> = {};
    Object.keys(raw || {}).forEach((key) => {
      const value = raw[key];
      if (value instanceof Date) {
        const y = value.getFullYear();
        const m = String(value.getMonth() + 1).padStart(2, '0');
        const d = String(value.getDate()).padStart(2, '0');
        extras[key] = `${y}-${m}-${d}`;
      } else {
        extras[key] = value;
      }
    });
    return extras;
  }
}
