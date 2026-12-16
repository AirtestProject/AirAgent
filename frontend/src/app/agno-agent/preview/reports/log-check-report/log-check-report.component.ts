import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  ElementRef,
  HostListener,
  Input,
  NgZone,
  OnChanges,
  OnDestroy,
  SimpleChanges,
  TemplateRef,
  ViewChild,
} from '@angular/core';
import { Subject } from 'rxjs';
import { finalize, take, takeUntil } from 'rxjs/operators';
import { MermaidAPI } from 'ngx-markdown';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { RedmineIssueField } from '../../../../services/core/user.service';
import { FileUploadService } from '../../../../services/chat/file-upload.service';
import { TaskTabsPreviewItem } from '../../../../services/preview/resource-preview.service';
import { SessionReportIssueFieldGroup, SessionReportService } from '../../../../services/preview/session-report.service';
import {
  RedmineDataField,
  RedmineFieldComponent,
} from '../../../settings/redmine-field/redmine-field.component';
import { LogReportTaskBlock } from '../reports.types';
import { EXTERNAL_URLS, isProjectConfigPageEnabled } from '@config/app.config.helpers';

type BugDuration = { start: number; end: number };

/** 视频区高亮动画时长（对齐 less 的 bug-video-highlight .9s，略留余量用于复位 class） */
const VIDEO_HIGHLIGHT_DURATION_MS = 950;

/** row.source 中文映射：video=视频检测 / log=log检测 / manual=人工标记 */
const SOURCE_LABEL_MAP: Record<string, string> = {
  video: '视频检测',
  log: 'log检测',
  manual: '人工标记',
};

type BugTicket = { url: string; issueId: number; createdAt: string };
type BugRow = {
  id?: number;
  bug: string;
  reason: string;
  operationStep?: string;
  level: string;
  source: string;
  isBug: boolean;
  confidence?: number;
  createdAt?: string;
  duration?: BugDuration;
  tickets?: BugTicket[];
  detail?: { case?: string; images?: string[] };
  /** 预计算：时间段展示（mm:ss → mm:ss / 原始秒 / 时长），无 duration 时为 null */
  _durationView?: { range: string; rawRange: string; length: string } | null;
  /** 预计算：是否通过用例（bug 为空 = 通过） */
  _isPassed?: boolean;
};

/**
 * Bug 表格行视图模型：条目多时模板里逐行调用 isBugRowExpanded/getDetailImages/sourceLabel 等方法
 * 会在每次 CD（展开/选中/标记等任意一次交互都会重新检查全表）被重复执行，属于模板热点方法。
 * 这里改为在过滤/展开/选中/标记等状态变化时集中重算一次，模板只读字段。
 */
interface BugRowVm {
  row: BugRow;
  index: number;
  key: string;
  isExpanded: boolean;
  isSelected: boolean;
  isChecked: boolean;
  images: string[];
  imgIndex: number;
  sourceLabelText: string;
}

/**
 * 标记 Bug 弹窗截图项：
 * url 用于页面展示（本地新增为 blob 预览，重开已有行时为后端返回地址）；
 * uploadedUrl 为上传成功后文件存储返回的原始链接，保存时提交后台
 */
type MarkBugFileItem = {
  name: string;
  url?: string;
  uploadedUrl?: string;
  uploading?: boolean;
  percent?: number;
};

@Component({
  selector: 'app-log-check-report',
  templateUrl: './log-check-report.component.html',
  styleUrls: ['./log-check-report.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class LogCheckReportComponent implements OnChanges, OnDestroy {
  private readonly destroy$ = new Subject<void>();
  private readonly bugVideoLocalBaseUrl = EXTERNAL_URLS.bugVideo.localBase;
  private readonly bugVideoFallbackBaseUrl = EXTERNAL_URLS.bugVideo.fallbackBase;
  private bugVideoFallbackAttempted = false;

  @Input() activeTab: TaskTabsPreviewItem | null = null;
  @Input() activeTaskTabId = '';
  @Input() taskTabsOpenKey = 0;
  @Input() activeTaskBlocks: LogReportTaskBlock[] = [];
  @Input() previewMermaidOptions: MermaidAPI.Config = {};
  @Input() thinking: { event: string; content: string } | null = null;
  @Input() hasRunningTabs = false;
  @Input() initialSeekTimeSec: number | null = null;

  @ViewChild('bugVideoWrap') bugVideoWrapRef?: ElementRef<HTMLDivElement>;
  @ViewChild('bugVideo') bugVideoRef?: ElementRef<HTMLVideoElement>;
  @ViewChild('bugProgressTrack') bugProgressTrackRef?: ElementRef<HTMLDivElement>;
  @ViewChild('bugScrollList') bugScrollListRef?: ElementRef<HTMLDivElement>;
  @ViewChild('markBugModalTpl') markBugModalTpl?: TemplateRef<unknown>;

  activePanelTab: 'report' | 'bug' = 'bug';
  showBugTab = false;
  /** 提单相关按钮是否展示（随 projectConfigPages.redmine） */
  readonly canFileIssue = isProjectConfigPageEnabled('redmine');
  bugVideoUrl = '';
  bugSubmitLoadingByTabId: Record<string, boolean> = {};
  /* bugSubmitLoadingActive = false; */
  bugRows: BugRow[] = [];
  /** 预计算：未通过（存在BUG）行数 / 通过行数 */
  bugRowCount = 0;
  passedRowCount = 0;
  /* currentPagedBugRows: BugRow[] = []; */
  /* currentBugTotalPages = 1; */
  bugIsBugFilter: 'all' | 'yes' | 'no' = 'all';
  /** 用例范围筛选：bug = 存在BUG（未通过），passed = 通过用例，all = 全部 */
  bugCaseFilter: 'bug' | 'passed' | 'all' = 'bug';
  /** 前端搜索关键字：匹配 row.bug / row.detail.case，不区分大小写 */
  bugSearchKeyword = '';
  videoDurationSec = 0;
  videoCurrentTimeSec = 0;
  /** 进度条 bug 时段标记：缓存字段，避免 timeupdate CD 时反复 map/分配 */
  allBugDurationMarkers: Array<{ key: string; left: number; width: number }> = [];
  isVideoPlaying = false;
  isVideoCollapsed = true;
  isVideoFullscreen = false;
  selectedBugRange: BugDuration | null = null;
  selectedBugKey = '';
  /* selectedBugRowDetail: BugRow | null = null; */
  expandedBugKeys = new Set<string>();
  /** 展开详情右栏截图当前索引（key = bug 行 key） */
  detailImgIdx: Record<string, number> = {};
  private pendingSeekTimeSec: number | null = null;
  /** 前端分页：筛选命中多少条都一次性拿到本地，只按页切片渲染，DOM/单次状态更新开销跟页大小挂钩，不跟总条数挂钩 */
  readonly bugPageSize = 50;
  bugPageIndex = 1;
  /** 当前筛选命中总数（给 nz-pagination 的 nzTotal 用），只在 rebuildBugRowVms() 里算一次，不在模板里重复跑三趟 filter */
  bugFilteredTotal = 0;

  /** 筐选命中的全部行（未分页）。只在 rebuildBugRowVms() 内部用一次，不要绑到模板里（否则又是热点 getter） */
  private get filteredBugRows(): BugRow[] {
    let rows = this.bugRows;
    if (this.bugCaseFilter === 'bug') rows = rows.filter(r => r._isPassed !== true);
    else if (this.bugCaseFilter === 'passed') rows = rows.filter(r => r._isPassed === true);
    if (this.bugIsBugFilter === 'yes') rows = rows.filter(r => r.isBug);
    else if (this.bugIsBugFilter === 'no') rows = rows.filter(r => !r.isBug);
    const kw = this.bugSearchKeyword.trim().toLowerCase();
    if (kw) {
      rows = rows.filter(r =>
        (r.bug ?? '').toLowerCase().includes(kw) ||
        (r.detail?.case ?? '').toLowerCase().includes(kw)
      );
    }
    return rows;
  }

  /** 表格行视图模型：由 rebuildBugRowVms() 在筛选/搜索等「命中集合会变」的状态变化时整体重算；
   * 展开/选中/切图等「只改一行」的状态变化走 patchBugRowVm()，O(1) 原地替换，不重算整组 */
  bugRowVms: BugRowVm[] = [];
  /** 当前选中行在 bugRowVms 中的下标，selectBugRow 增量更新时用它 O(1) 定位旧选中行，避免按 key 扫全表 */
  private selectedBugVmIndex: number | null = null;

  /** 条目多时避免模板逐行调用 isBugRowExpanded/getDetailImages/sourceLabel 等方法（每次 CD 都会扫全表）；
   * 同时负责分页切片：bugRowVms 只装「当前页」的行，DOM 规模/本方法自身开销都跟 bugPageSize 挂钩，不跟筛选命中总数挂钩 */
  private rebuildBugRowVms(): void {
    const filtered = this.filteredBugRows;
    this.bugFilteredTotal = filtered.length;
    const totalPages = Math.max(1, Math.ceil(filtered.length / this.bugPageSize));
    if (this.bugPageIndex > totalPages) this.bugPageIndex = totalPages;
    const start = (this.bugPageIndex - 1) * this.bugPageSize;
    const pageRows = filtered.slice(start, start + this.bugPageSize);

    let selectedIndex: number | null = null;
    this.bugRowVms = pageRows.map((row, index) => {
      const key = this.makeBugRowKey(row, index);
      const isSelected = this.selectedBugKey !== '' && this.selectedBugKey === key;
      if (isSelected) selectedIndex = index;
      return {
        row,
        index,
        key,
        isExpanded: this.expandedBugKeys.has(key),
        isSelected,
        isChecked: row.id != null && this.selectedBugIds.has(row.id),
        images: this.getDetailImages(row),
        imgIndex: this.detailImgIdx[key] ?? 0,
        sourceLabelText: this.sourceLabel(row.source),
      };
    });
    this.selectedBugVmIndex = selectedIndex;
  }

  /** 单行原地替换：O(1)（只拼一个新对象塞回原下标），不触碰其余行，避免展开/选中/切图这类单行操作还要重算全表 */
  private patchBugRowVm(index: number, patch: Partial<BugRowVm>): void {
    const vm = this.bugRowVms[index];
    if (!vm) return;
    this.bugRowVms[index] = { ...vm, ...patch };
  }

  /** 换页/重置页码后把表格滚动容器滚回顶部：换页意味着行内容整体换掉，不滚回去的话视口停在旧位置，
   * 看到的是新数据却像没反应（内容对不上滚动位置）；smooth 滚动本身也是「数据已刷新」的感知反馈 */
  private scrollBugTableToTop(): void {
    this.bugScrollListRef?.nativeElement?.scrollTo({ top: 0, behavior: 'smooth' });
  }

  /** nz-pagination 翻页：只重算当前页的 bugRowVms，不碰筛选 */
  onBugPageChange(page: number): void {
    this.bugPageIndex = page;
    this.rebuildBugRowVms();
    this.scrollBugTableToTop();
    this.cdr.markForCheck();
  }

  onBugCaseFilterChange(value: 'bug' | 'passed' | 'all'): void {
    this.bugCaseFilter = value;
    this.bugPageIndex = 1;
    this.rebuildBugRowVms();
    this.scrollBugTableToTop();
    this.cdr.markForCheck();
  }

  /** 人工标记筛选（全部/是/否）：原模板直接赋值字段，改走方法以便联动重算行 view-model */
  setBugIsBugFilter(value: 'all' | 'yes' | 'no'): void {
    this.bugIsBugFilter = value;
    this.bugPageIndex = 1;
    this.rebuildBugRowVms();
    this.scrollBugTableToTop();
    this.cdr.markForCheck();
  }

  onBugSearchKeywordChange(value: string): void {
    this.bugSearchKeyword = value;
    this.bugPageIndex = 1;
    this.rebuildBugRowVms();
    this.scrollBugTableToTop();
    this.cdr.markForCheck();
  }

  clearBugSearch(): void {
    this.bugSearchKeyword = '';
    this.bugPageIndex = 1;
    this.rebuildBugRowVms();
    this.scrollBugTableToTop();
    this.cdr.markForCheck();
  }

  /** 视频模式 bug 卡片右键菜单 */
  // bugContextMenuVisible = false;
  // bugContextMenuX = 0;
  // bugContextMenuY = 0;
  // bugContextMenuRow: BugRow | null = null;
  // bugContextMenuIndex = -1;
  // private bugContextMenuCloseListener: (() => void) | null = null;

  /** 多选合并提单 */
  // bugMultiSelectMode = false;
  selectedBugIds = new Set<number>();
  filingIssueLoading = false;
  exportLoading = false;
  lightboxUrl: string | null = null;
  /** lightbox 图集（与打开来源同源，支持上一张/下一张） */
  lightboxList: string[] = [];
  markBugModalRow: BugRow | null = null;
  markBugForm = {
    description: '',
    level: 'P2' as 'P0' | 'P1' | 'P2',
  };
  markBugFileList: MarkBugFileItem[] = [];
  markBugSubmitting = false;
  markBugModalRef?: NzModalRef;
  lightboxIndex = 0;

  openLightbox(url: string, list?: string[]): void {
    this.lightboxUrl = url;
    this.lightboxList = list && list.length > 0 ? list : [url];
    this.lightboxIndex = Math.max(0, this.lightboxList.indexOf(url));
    this.cdr.markForCheck();
  }

  closeLightbox(): void {
    this.lightboxUrl = null;
    this.lightboxList = [];
    this.lightboxIndex = 0;
    this.cdr.markForCheck();
  }

  /** lightbox 内切换图片（不循环）；点击不冒泡到遮罩关闭 */
  stepLightbox(event: MouseEvent, dir: -1 | 1): void {
    event.stopPropagation();
    const next = Math.max(0, Math.min(this.lightboxList.length - 1, this.lightboxIndex + dir));
    if (next === this.lightboxIndex) return;
    this.lightboxIndex = next;
    this.lightboxUrl = this.lightboxList[next];
    this.cdr.markForCheck();
  }

  @HostListener('document:keydown.escape')
  onEscKey(): void {
    if (this.lightboxUrl) this.closeLightbox();
  }

  @HostListener('document:keydown.ArrowLeft')
  onLightboxArrowLeft(): void {
    if (this.lightboxUrl && this.lightboxList.length > 1) this.stepLightboxByKey(-1);
  }

  @HostListener('document:keydown.ArrowRight')
  onLightboxArrowRight(): void {
    if (this.lightboxUrl && this.lightboxList.length > 1) this.stepLightboxByKey(1);
  }

  private stepLightboxByKey(dir: -1 | 1): void {
    const next = Math.max(0, Math.min(this.lightboxList.length - 1, this.lightboxIndex + dir));
    if (next === this.lightboxIndex) return;
    this.lightboxIndex = next;
    this.lightboxUrl = this.lightboxList[next];
    this.cdr.markForCheck();
  }

  private isDraggingScroll = false;
  private dragStartX = 0;
  private dragScrollLeft = 0;
  private dragMoved = false;
  private boundOnDragMove: ((e: MouseEvent) => void) | null = null;
  private boundOnDragEnd: ((e: MouseEvent) => void) | null = null;

  constructor(
    private sessionReportService: SessionReportService,
    private fileUpload: FileUploadService,
    private modal: NzModalService,
    private message: NzMessageService,
    private ngZone: NgZone,
    private cdr: ChangeDetectorRef,
  ) { }

  // get selectedBugCount(): number {
  //   return this.selectedBugIds.size;
  // }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['activeTab'] || changes['activeTaskTabId'] || changes['taskTabsOpenKey']) {
      const taskTabSwitched =
        !!changes['activeTaskTabId'] &&
        changes['activeTaskTabId'].currentValue !== changes['activeTaskTabId'].previousValue;
      const reportReopened =
        !!changes['taskTabsOpenKey'] &&
        changes['taskTabsOpenKey'].currentValue !== changes['taskTabsOpenKey'].previousValue;

      if (taskTabSwitched) {
        this.resetBugVideoState();
        // this.closeBugContextMenu();
        // this.exitBugMultiSelectMode();
      } else if (!this.bugVideoUrl) {
        this.bugVideoUrl = this.resolveBugVideoUrl();
      }

      this.showBugTab = !!(this.activeTab?.bugMark);

      this.bugRows = this.resolveBugRowsFromTab(this.activeTab);
      this.rebuildAllBugDurationMarkers();
      this.bugIsBugFilter = 'all';
      this.bugCaseFilter = 'bug';
      this.bugSearchKeyword = '';
      this.bugPageIndex = 1;
      // 筐选/分页状态先重置完，recomputeBugRowCounts() 内部会用这些「新」状态重算 bugRowVms，
      // 顺序反过来的话 rebuildBugRowVms 会先拿旧 tab 残留的筐选状态跑一遍，白算
      this.recomputeBugRowCounts();

      if (taskTabSwitched || reportReopened) {
        this.activePanelTab = this.showBugTab ? 'bug' : 'report';
        this.cdr.markForCheck();
        if (this.bugRows.length > 0) {
          // 外部指定了跳转时间戳时优先生效，否则沿用「定位到第一条 BUG」
          const externalSeekSec = this.normalizeSeekSec(this.initialSeekTimeSec);
          this.selectBugRow(this.bugRows[0], 0, externalSeekSec != null);
          if (externalSeekSec != null) this.seekToBugStart(externalSeekSec);
        }
      } else if (this.activePanelTab === 'bug' && !this.showBugTab) {
        this.activePanelTab = 'report';
        // this.closeBugContextMenu();
        // this.exitBugMultiSelectMode();
      }
    }

    // 详情已打开、仅 initialSeekTimeSec 变化（同一报告内点击不同 BUG）
    if (changes['initialSeekTimeSec'] && !changes['taskTabsOpenKey']) {
      const sec = this.normalizeSeekSec(this.initialSeekTimeSec);
      if (sec != null) this.seekToBugStart(sec);
    }
  }

  /** 合法的跳转秒数，非法/缺省返回 null（表示不跳转） */
  private normalizeSeekSec(value: number | null): number | null {
    return value != null && Number.isFinite(value) && value >= 0 ? value : null;
  }

  ngOnDestroy(): void {
    this.removeDragListeners();
    // this.closeBugContextMenu();
    if (this.videoHighlightTimer != null) clearTimeout(this.videoHighlightTimer);
    this.destroy$.next();
    this.destroy$.complete();
  }

  selectPanelTab(tab: 'report' | 'bug'): void {
    if (tab === 'bug' && !this.showBugTab) {
      this.activePanelTab = 'report';
      return;
    }
    if (this.activePanelTab === tab) return;
    this.activePanelTab = tab;
    // this.closeBugContextMenu();
    if (tab !== 'bug') {
      // this.exitBugMultiSelectMode();
    }
    this.cdr.markForCheck();
  }

  /** 全选语义：只选「当前页」（分页后标准 nz-table 行为），跨页的勾选用 selectedBugIds 单独保留，批量操作不受影响 */
  onSelectAllBugs(checked: boolean): void {
    if (checked) {
      this.bugRowVms.forEach((vm) => { if (vm.row.id != null) this.selectedBugIds.add(vm.row.id); });
    } else {
      this.bugRowVms.forEach((vm) => { if (vm.row.id != null) this.selectedBugIds.delete(vm.row.id); });
    }
    // 批量勾选本身就要动全表的 isChecked，但其余字段（images/sourceLabelText/key）不用跟着重算
    this.bugRowVms = this.bugRowVms.map(vm => ({ ...vm, isChecked: vm.row.id != null && this.selectedBugIds.has(vm.row.id) }));
    this.cdr.markForCheck();
  }

  // toggleBugMultiSelectMode(): void {
  //   if (!this.showBugTab) return;
  //   if (this.bugMultiSelectMode) {
  //     this.exitBugMultiSelectMode();
  //     return;
  //   }
  //   this.activePanelTab = 'bug';
  //   this.bugMultiSelectMode = true;
  //   this.selectedBugIds = new Set();
  //   // this.closeBugContextMenu();
  //   this.cdr.markForCheck();
  // }

  // exitBugMultiSelectMode(): void {
  //   if (!this.bugMultiSelectMode && this.selectedBugIds.size === 0) return;
  //   this.bugMultiSelectMode = false;
  //   this.selectedBugIds = new Set();
  //   this.cdr.markForCheck();
  // }

  /** row.source → 中文展示，未匹配到映射时原样返回 */
  sourceLabel(source: string | null | undefined): string {
    if (!source) return '—';
    return SOURCE_LABEL_MAP[source] ?? source;
  }

  toggleBugIndexSelection(bugId: number | undefined, index: number): void {
    if (bugId == null) return;
    if (this.selectedBugIds.has(bugId)) this.selectedBugIds.delete(bugId);
    else this.selectedBugIds.add(bugId);
    this.selectedBugIds = new Set(this.selectedBugIds);
    this.patchBugRowVm(index, { isChecked: this.selectedBugIds.has(bugId) });
    this.cdr.markForCheck();
  }

  /*
  submitBugMarks(tab: TaskTabsPreviewItem | null): void {
    if (!tab?.bugMark) return;
    const reportId = tab.bugMark.reportId;
    const groupName = (tab.bugMark.groupName || '').trim();
    if (!reportId || !groupName) {
      this.message.error('缺少提交参数，无法提交。');
      return;
    }
    this.bugSubmitLoadingByTabId[tab.id] = true;
    // this.bugSubmitLoadingActive = true;
    const results = (tab.bugMark.rows ?? []).map((row) => ({ ...row, isBug: !!row.isBug }));
    this.sessionReportService.submitSessionReportBugMarks(reportId, { groupName, results }).subscribe({
      next: () => {
        this.message.success('提交成功');
        this.bugSubmitLoadingByTabId[tab.id] = false;
        // this.bugSubmitLoadingActive = false;
        this.cdr.markForCheck();
      },
      error: () => {
        this.message.error('提交失败，请稍后重试');
        this.bugSubmitLoadingByTabId[tab.id] = false;
        // this.bugSubmitLoadingActive = false;
        this.cdr.markForCheck();
      },
    });
  }
  */

  selectBugRow(row: BugRow, index: number, skipSeek = false): void {
    // this.selectedBugRowDetail = row;
    this.selectedBugKey = this.makeBugRowKey(row, index);
    if (row.duration) {
      this.selectedBugRange = row.duration;
      if (!skipSeek) this.seekToBugStart(row.duration.start);
    }
    const prevIndex = this.selectedBugVmIndex;
    if (prevIndex != null && this.bugRowVms[prevIndex]?.isSelected) {
      this.patchBugRowVm(prevIndex, { isSelected: false });
    }
    // 不信任调用方传入的 index 一定等于该行在 bugRowVms（当前页）里的位置——比如 ngOnChanges 里
    // 「定位到第一条」传的是 bugRows 的原始下标，不是当前页位置；按 key 现查一次，最多扫一页（≤ bugPageSize）
    const vmIndex = this.bugRowVms.findIndex(vm => vm.key === this.selectedBugKey);
    if (vmIndex !== -1) this.patchBugRowVm(vmIndex, { isSelected: true });
    this.selectedBugVmIndex = vmIndex !== -1 ? vmIndex : null;
    this.cdr.markForCheck();
  }

  /** 批量标记为 Bug / 非 Bug */
  batchMarkBug(isBug: boolean): void {
    if (this.selectedBugIds.size === 0) return;
    const affected = this.bugRows.filter((row) => row.id != null && this.selectedBugIds.has(row.id));
    this.markBugRows(affected, isBug, () => {
      this.selectedBugIds = new Set();
      this.bugRowVms = this.bugRowVms.map(vm => ({ ...vm, isChecked: false }));
      this.cdr.markForCheck();
    });
  }

  /** 表格模式：乐观更新 + 立即落库 */
  toggleBugRow(row: BugRow): void {
    this.markBugRows([row], !row.isBug);
  }

  openMarkBugModal(row: BugRow): void {
    this.markBugModalRow = row;
    this.markBugForm = {
      description: row.bug || row.reason || '',
      level: (['P0', 'P1', 'P2'].includes(row.level) ? row.level : 'P2') as 'P0' | 'P1' | 'P2',
    };
    this.markBugFileList = this.getDetailImages(row).map((url, index) => ({ name: `截图 ${index + 1}`, url, uploadedUrl: url }));
    this.markBugModalRef = this.modal.create({
      nzTitle: '标记 Bug',
      nzContent: this.markBugModalTpl,
      nzFooter: null,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 520,
      nzClassName: 'mark-bug-modal',
      nzOnCancel: () => this.closeMarkBugModal(),
    });
    this.cdr.markForCheck();
  }

  closeMarkBugModal(): void {
    this.markBugModalRef?.destroy();
    this.markBugModalRef = undefined;
    this.markBugModalRow = null;
    this.markBugFileList.forEach((item) => this.revokeLocalPreview(item));
    this.markBugFileList = [];
    this.cdr.markForCheck();
  }

  selectMarkBugLevel(level: 'P0' | 'P1' | 'P2'): void {
    this.markBugForm = { ...this.markBugForm, level };
    this.cdr.markForCheck();
  }

  /** 确认标记 */
  confirmMarkBugModal(): void {
    const row = this.markBugModalRow;
    if (!row) return;
    if (!this.markBugForm.description.trim()) {
      this.message.warning('请填写 Bug 描述');
      return;
    }
    if (this.markBugFileList.some((item) => item.uploading)) {
      this.message.warning('截图上传中，请稍候');
      return;
    }


    if (row.id == null) {
      this.message.error('缺少用例结果 ID，无法保存');
      return;
    }
    const groupName = (this.activeTab?.bugMark?.groupName || '').trim();
    if (!groupName) {
      this.message.error('缺少分组信息，无法保存');
      return;
    }
    const images = this.markBugFileList
      .map((item) => item.uploadedUrl)
      .filter((url): url is string => !!url);

    this.markBugSubmitting = true;
    this.cdr.markForCheck();
    this.sessionReportService
      .updateSessionReportResult(row.id, {
        groupName,
        bug: this.markBugForm.description.trim(),
        level: this.markBugForm.level,
        images: images.length ? images : undefined,
      })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.markBugSubmitting = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (res) => {
          const wasBug = row.isBug;
          row.bug = this.markBugForm.description.trim();
          row.level = this.markBugForm.level;
          row._isPassed = false;
          row.isBug = true;
          row.detail = (res as { detail: any }).detail;
          this.recomputeBugRowCounts();
          if (!wasBug) {
            this.sessionReportService.notifyBugMarkChanged((this.activeTab?.runId || '').trim(), 1);
          }
          this.message.success('标记成功');
          this.closeMarkBugModal();
        },
        error: () => {
          this.message.error('保存失败，请重试');
        },
      });
  }

  addMarkBugImages(event: Event): void {
    const input = event.target as HTMLInputElement;
    const files = Array.from(input.files ?? []);
    if (!files.length) return;

    const items: MarkBugFileItem[] = files.map(file => ({
      name: file.name,
      url: URL.createObjectURL(file),
      uploading: true,
      percent: 0,
    }));
    this.markBugFileList = [...this.markBugFileList, ...items];
    input.value = '';
    this.cdr.markForCheck();

    items.forEach((item, index) => this.uploadMarkBugImage(files[index], item));
  }

  /** 上传单张截图到文件存储；页面展示保持本地 blob 预览，原始链接记到 uploadedUrl，保存时提交 */
  private uploadMarkBugImage(file: File, item: MarkBugFileItem): void {
    this.fileUpload
      .uploadFile(file, (percent) => {
        this.ngZone.run(() => {
          item.percent = percent;
          this.cdr.markForCheck();
        });
      })
      .then((result) => {
        this.ngZone.run(() => {
          console.log('[LogCheckReport] uploadMarkBugImage', result);
          const uploadedUrl = result.uploadBody?.url || '';
          if (!uploadedUrl) {
            this.message.error(`「${item.name}」上传成功但未返回文件 URL`);
            this.removeMarkBugImage(this.markBugFileList.indexOf(item));
            return;
          }
          item.uploadedUrl = uploadedUrl;
          item.uploading = false;
          item.percent = 100;
          this.cdr.markForCheck();
        });
      })
      .catch((e: unknown) => {
        this.ngZone.run(() => {
          console.error('[LogCheckReport] uploadMarkBugImage', e);
          this.message.error(`「${item.name}」上传失败，请重试`);
          this.removeMarkBugImage(this.markBugFileList.indexOf(item));
        });
      });
  }

  removeMarkBugImage(index: number): void {
    if (index < 0) return;
    const removed = this.markBugFileList[index];
    this.revokeLocalPreview(removed);
    this.markBugFileList = this.markBugFileList.filter((_, i) => i !== index);
    this.cdr.markForCheck();
  }

  private revokeLocalPreview(item: MarkBugFileItem | undefined): void {
    if (item?.url?.startsWith('blob:')) URL.revokeObjectURL(item.url);
  }

  private markBugRows(rows: BugRow[], isBug: boolean, onSuccess?: () => void): void {
    const groupName = (this.activeTab?.bugMark?.groupName || '').trim();
    const ids = rows.map((r) => r.id).filter((id): id is number => id != null);
    if (!ids.length || !groupName) { this.message.error('缺少参数，无法标记'); return; }
    const prev = rows.map((r) => r.isBug);
    rows.forEach((r) => { r['isBug'] = isBug; });
    // vm.row 和 bugRows 是同一引用，isBug 改了模板读 vm.row.isBug 自动可见；
    // 只有「是否Bug」筐选命中集合会变时才需要整表重算
    if (this.bugIsBugFilter !== 'all') this.rebuildBugRowVms();
    this.cdr.markForCheck();
    this.sessionReportService.markBugResults({ groupName, ids, isBug })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          // 接口成功后：按实际翻转行数通知列表页同步卡片已确认 BUG 数（不刷新接口）
          let delta = 0;
          for (const wasBug of prev) {
            if (wasBug === isBug) continue;
            delta += isBug ? 1 : -1;
          }
          const sessionId = (this.activeTab?.runId || '').trim();
          this.sessionReportService.notifyBugMarkChanged(sessionId, delta);
          onSuccess?.();
        },
        error: () => {
          rows.forEach((r, i) => { r.isBug = prev[i]; });
          this.message.error('标记失败，请稍后重试');
          if (this.bugIsBugFilter !== 'all') this.rebuildBugRowVms();

          this.cdr.markForCheck();
        },
      });
  }

  /** 视频模式右键：切换并立即提交 */
  /*
  toggleAndSubmitBugRow(row: BugRow, event?: MouseEvent): void {
    event?.stopPropagation();
    row.isBug = !row.isBug;
    this.submitBugMarks(this.activeTab);
    this.cdr.markForCheck();
  }
  */

  onBugCardClick(event: MouseEvent, row: BugRow, index: number): void {
    if (this.dragMoved) {
      event.stopPropagation();
      this.dragMoved = false;
      return;
    }
    // this.closeBugContextMenu();
    this.selectBugRow(row, index);
    // if (this.bugMultiSelectMode) {
    //   this.toggleBugIndexSelection(index);
    // }
  }

  toggleBugRowExpand(row: BugRow, index: number): void {
    const key = this.makeBugRowKey(row, index);
    const patch: Partial<BugRowVm> = {};
    let expanded: boolean;
    if (this.expandedBugKeys.has(key)) {
      this.expandedBugKeys.delete(key);
      expanded = false;
    } else {
      this.expandedBugKeys.add(key);
      this.detailImgIdx = { ...this.detailImgIdx, [key]: 0 };
      expanded = true;
      patch.imgIndex = 0;
    }
    this.expandedBugKeys = new Set(this.expandedBugKeys);
    this.patchBugRowVm(index, { ...patch, isExpanded: expanded });
    this.cdr.markForCheck();
  }

  /** 展开详情右栏：该行附图列表 */
  getDetailImages(row: BugRow): string[] {
    return row.detail?.images ?? [];
  }

  /** 展开详情右栏：切换截图（不循环），点击事件不冒泡到行 */
  stepDetailImg(event: MouseEvent, row: BugRow, index: number, dir: -1 | 1): void {
    event.stopPropagation();
    const key = this.makeBugRowKey(row, index);
    const total = this.getDetailImages(row).length;
    const cur = Math.max(0, Math.min(total - 1, (this.detailImgIdx[key] ?? 0) + dir));
    this.detailImgIdx = { ...this.detailImgIdx, [key]: cur };
    this.patchBugRowVm(index, { imgIndex: cur });
    this.cdr.markForCheck();
  }

  /** 左栏末尾「该用例视频位置」入口：展开视频区并定位到用例起始时间 */
  videoHighlight = false;
  private videoHighlightTimer: ReturnType<typeof setTimeout> | null = null;

  locateCaseVideo(event: MouseEvent, row: BugRow): void {
    event.stopPropagation();
    if (!this.bugVideoUrl || row.duration == null) return;
    if (this.isVideoCollapsed) this.isVideoCollapsed = false;
    this.seekToBugStart(row.duration.start);
    this.triggerVideoHighlight();
    this.cdr.markForCheck();
  }

  private triggerVideoHighlight(): void {
    if (this.videoHighlightTimer != null) clearTimeout(this.videoHighlightTimer);
    this.videoHighlight = false;
    // 先同步把 class 落到 DOM，再读 offsetWidth 强制一次 reflow，
    // 让浏览器记录「无动画」的旧样式；否则同一帧内摘了又加，动画不会重启
    this.cdr.detectChanges();
    const el = this.bugVideoWrapRef?.nativeElement;
    if (el) void el.offsetWidth;
    this.videoHighlight = true;
    this.cdr.markForCheck();
    // 动画结束后复位 class，避免常驻导致后续点击无法重播
    this.videoHighlightTimer = setTimeout(() => {
      this.videoHighlightTimer = null;
      this.videoHighlight = false;
      this.cdr.markForCheck();
    }, VIDEO_HIGHLIGHT_DURATION_MS);
  }

  onBugTableRowClick(row: BugRow, pageLocalIndex: number): void {
    if (this.dragMoved) {
      this.dragMoved = false;
      return;
    }
    this.selectBugRow(row, pageLocalIndex);
    this.toggleBugRowExpand(row, pageLocalIndex);
  }

  onTableFileIssue(pageLocalIndex: number): void {
    const row = this.bugRowVms[pageLocalIndex]?.row;
    if (!row?.id) { this.message.warning('该条目暂无 ID，无法提单'); return; }
    this.openFileIssue([row.id]);
  }

  // onBugCardContextMenu(event: MouseEvent, row: BugRow, index: number): void {
  //   this.openBugContextMenu(event, row, index);
  // }

  // private openBugContextMenu(event: MouseEvent, row: BugRow, absoluteIndex: number): void {
  //   event.preventDefault();
  //   event.stopPropagation();
  //   if (this.bugMultiSelectMode || !this.bugVideoUrl) return;
  //   this.selectBugRow(row, absoluteIndex);
  //   this.bugContextMenuRow = row;
  //   this.bugContextMenuIndex = absoluteIndex;
  //   this.bugContextMenuX = event.clientX;
  //   this.bugContextMenuY = event.clientY;
  //   this.bugContextMenuVisible = true;
  //   this.registerBugContextMenuCloseListener();
  //   this.cdr.markForCheck();
  // }

  // onContextMenuFileIssue(): void {
  //   const index = this.bugContextMenuIndex;
  //   const row = this.bugContextMenuRow;
  //   this.closeBugContextMenu();
  //   if (index < 0 || !row?.id) return;
  //   this.openFileIssue([row.id]);
  // }

  // onContextMenuToggleBugMark(): void {
  //   const row = this.bugContextMenuRow;
  //   this.closeBugContextMenu();
  //   if (!row) return;
  //   this.toggleAndSubmitBugRow(row);
  // }

  onExportBugRows(): void {
    if (this.exportLoading) return;
    const tab = this.activeTab;
    const reportId = tab?.bugMark?.reportId;
    const groupName = (tab?.bugMark?.groupName || '').trim();
    if (!reportId || !groupName) { this.message.error('缺少报告参数，无法导出'); return; }

    const payload: {
      groupName: string;
      reportId: number;
      selectAll?: boolean;
      ids?: number[];
      isBug?: boolean;
    } = { groupName, reportId };

    if (this.selectedBugIds.size > 0) {
      payload.ids = Array.from(this.selectedBugIds) as number[];
    } else {
      payload.selectAll = true;
    }
    if (this.bugIsBugFilter === 'yes') payload.isBug = true;
    if (this.bugIsBugFilter === 'no') payload.isBug = false;

    this.exportLoading = true;
    this.cdr.markForCheck();
    this.sessionReportService.exportSessionReportResults(payload)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (blob) => {
          const url = URL.createObjectURL(blob);
          const a = document.createElement('a');
          a.href = url;
          a.click();
          URL.revokeObjectURL(url);
          this.exportLoading = false;
          this.selectedBugIds.clear();
          this.cdr.markForCheck();
        },
        error: () => {
          this.message.error('导出失败，请稍后重试');
          this.exportLoading = false;
          this.cdr.markForCheck();
        },
      });
  }

  onMergeFileIssue(): void {
    if (this.selectedBugIds.size === 0) {
      this.message.warning('请先勾选要提单的 bug');
      return;
    }
    const bugIds = Array.from(this.selectedBugIds);
    const idSet = new Set(bugIds);
    const filed = this.bugRows.filter((r) => !!r.id && idSet.has(r.id) && (r.tickets?.length ?? 0) > 0);
    if (filed.length > 0) {
      const names = filed.map((r) => r.bug || `ID:${r.id}`).join('、');
      this.message.warning(`以下 bug 已提单，无法重复提单：${names}`);
      return;
    }
    this.openFileIssue(bugIds);
  }

  // closeBugContextMenu(): void {
  //   if (!this.bugContextMenuVisible && !this.bugContextMenuCloseListener) return;
  //   this.bugContextMenuVisible = false;
  //   this.bugContextMenuRow = null;
  //   this.bugContextMenuIndex = -1;
  //   this.unregisterBugContextMenuCloseListener();
  //   this.cdr.markForCheck();
  // }

  private openFileIssue(bugIds: number[]): void {
    const tab = this.activeTab;
    if (!tab?.bugMark) {
      this.message.warning('当前报告无可提单数据');
      return;
    }
    const groupName = (tab.bugMark.groupName || '').trim();
    if (!groupName) {
      this.message.error('缺少报告参数，无法提单');
      return;
    }
    if (this.filingIssueLoading) return;

    const idSet = new Set(bugIds);
    const rows = this.bugRows.filter((row): row is BugRow => !!row.id && idSet.has(row.id));

    this.filingIssueLoading = true;
    this.cdr.markForCheck();
    this.sessionReportService
      .getSessionReportIssueFields({ groupName, bugIds })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.filingIssueLoading = false;
          this.cdr.markForCheck();
        }),
      )
      .subscribe({
        next: (groups) => this.openIssueModalForGroup(groups, 0, groupName, rows),
        error: (err) => this.message.error(err?.error?.msg || '获取提单字段失败'),
      });
  }

  /** 按分组依次弹出提单表单，上一组提交成功后才进入下一组 */
  private openIssueModalForGroup(
    groups: SessionReportIssueFieldGroup[],
    index: number,
    groupName: string,
    allRows: BugRow[],
  ): void {
    const group = groups[index];
    if (!group) return;
    const idSet = new Set(group.bugIds);
    const rows = allRows.filter((row) => !!row.id && idSet.has(row.id));
    const count = group.bugIds.length;
    let submitted = false;
    const modalRef = this.modal.create({
      nzTitle: `${count > 1 ? `合并提单（${count} 条）` : '提单'}${groups.length > 1 ? ` · ${group.project}` : ''}`,
      nzContent: RedmineFieldComponent,
      nzData: { dataFields: this.buildIssueDataFields(group.fields, rows, groupName), type: 'demo-page', group: groupName },
      nzWidth: 840,
      nzCentered: true,
      nzClassName: 'agno-redmine-fields-modal',
      nzOkText: '提交',
      nzCancelText: '取消',
      nzMaskClosable: false,
      nzOnOk: (instance: RedmineFieldComponent) =>
        this.submitIssueForGroup(group, groupName, rows, instance).then((ok) => {
          submitted = ok;
          return ok;
        }),
    });
    modalRef.afterClose.pipe(take(1), takeUntil(this.destroy$)).subscribe(() => {
      if (submitted) {
        this.openIssueModalForGroup(groups, index + 1, groupName, allRows);
      }
    });
  }

  /** 校验表单并提交当前分组；resolve true 表示提交成功，弹窗随之关闭 */
  private submitIssueForGroup(
    group: SessionReportIssueFieldGroup,
    groupName: string,
    rows: BugRow[],
    instance: RedmineFieldComponent,
  ): Promise<boolean> {
    const form = instance.redmineFieldsForm;
    Object.values(form.controls).forEach((c) => {
      c.markAsDirty();
      c.updateValueAndValidity();
    });
    if (form.invalid) {
      this.message.error('请填写完整必填字段');
      return Promise.resolve(false);
    }
    return new Promise<boolean>((resolve) => {
      this.sessionReportService
        .submitSessionReportRedmineIssue({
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
            const ticket = { url: res.url, issueId: res.issueId, createdAt: res.createdAt };
            rows.forEach((row) => {
              row.tickets = [...(row.tickets ?? []), ticket];
            });
            const newlyBugCount = rows.filter((row) => !row.isBug).length;
            if (newlyBugCount > 0) {
              rows.forEach((row) => { row.isBug = true; });
              this.recomputeBugRowCounts();
              if (this.bugIsBugFilter !== 'all') this.rebuildBugRowVms();
              this.sessionReportService.notifyBugMarkChanged((this.activeTab?.runId || '').trim(), newlyBugCount);
            }
            this.selectedBugIds = new Set();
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


  private buildIssueDataFields(
    res: unknown,
    rows: BugRow[],
    groupName: string,
  ): RedmineDataField[] {
    const schema = this.normalizeIssueFields(res);
    const subjectExtra = rows[0]?.bug || rows[0]?.reason || '';
    const descriptionExtra = rows
      .map((row, i) => {
        const parts = [
          rows.length > 1 ? `【Bug ${i + 1}】` : '',
          row.bug ? `标题：${row.bug}` : '',
          row.reason ? `描述：${row.reason}` : '',
          row.operationStep ? `复现步骤：${row.operationStep}` : '',
          row.level ? `级别：${row.level}` : '',
          row.duration ? `出现时间段：${this.formatBugStartTime(row.duration.start)}-${this.formatBugStartTime(row.duration.end)}` : '',
        ].filter(Boolean);
        return parts.join('\n');
      })
      .filter(Boolean)
      .join('\n\n');

    return schema.map((field) => {
      let value = field.default;
      if (field.id === 'subject') {
        const base = value != null && value !== '' ? String(value) : '';
        value = base ? `${base}${subjectExtra}` : subjectExtra;
      } else if (field.id === 'description') {
        const base = value != null && value !== '' ? String(value) : '';
        value = base ? `${base}\n${descriptionExtra}` : descriptionExtra;
        if (this.bugVideoUrl) {
          value = `${value}\n视频链接：${this.bugVideoUrl}`;
        }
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

  // private registerBugContextMenuCloseListener(): void {
  //   this.unregisterBugContextMenuCloseListener();
  //   const closeHandler = () => this.ngZone.run(() => this.closeBugContextMenu());
  //   setTimeout(() => {
  //     document.addEventListener('click', closeHandler);
  //     document.addEventListener('contextmenu', closeHandler);
  //     document.addEventListener('scroll', closeHandler, true);
  //     this.bugContextMenuCloseListener = () => {
  //       document.removeEventListener('click', closeHandler);
  //       document.removeEventListener('contextmenu', closeHandler);
  //       document.removeEventListener('scroll', closeHandler, true);
  //     };
  //   }, 0);
  // }

  // private unregisterBugContextMenuCloseListener(): void {
  //   if (this.bugContextMenuCloseListener) {
  //     this.bugContextMenuCloseListener();
  //     this.bugContextMenuCloseListener = null;
  //   }
  // }

  onBugScrollMouseDown(event: MouseEvent): void {
    const container = this.bugScrollListRef?.nativeElement;
    if (!container || event.button !== 0) return;
    const target = event.target as HTMLElement | null;
    if (target?.closest('button, a, input, textarea, select, label, .ant-checkbox, .ant-checkbox-wrapper')) {
      return;
    }
    this.isDraggingScroll = true;
    this.dragMoved = false;
    this.dragStartX = event.clientX;
    this.dragScrollLeft = container.scrollLeft;
    container.classList.add('is-drag-scrolling');
    this.removeDragListeners();
    this.boundOnDragMove = (e: MouseEvent) => this.onDragMove(e);
    this.boundOnDragEnd = (e: MouseEvent) => this.onDragEnd(e);
    this.ngZone.runOutsideAngular(() => {
      document.addEventListener('mousemove', this.boundOnDragMove!);
      document.addEventListener('mouseup', this.boundOnDragEnd!);
    });
  }

  private onDragMove(event: MouseEvent): void {
    if (!this.isDraggingScroll) return;
    const container = this.bugScrollListRef?.nativeElement;
    if (!container) return;
    const dx = event.clientX - this.dragStartX;
    if (Math.abs(dx) > 3) this.dragMoved = true;
    if (this.dragMoved) event.preventDefault();
    container.scrollLeft = this.dragScrollLeft - dx;
  }

  private onDragEnd(_event: MouseEvent): void {
    const container = this.bugScrollListRef?.nativeElement;
    container?.classList.remove('is-drag-scrolling');
    this.isDraggingScroll = false;
    this.removeDragListeners();
    if (this.dragMoved) {
      setTimeout(() => { this.dragMoved = false; });
    }
  }

  private removeDragListeners(): void {
    if (this.boundOnDragMove) {
      document.removeEventListener('mousemove', this.boundOnDragMove);
      this.boundOnDragMove = null;
    }
    if (this.boundOnDragEnd) {
      document.removeEventListener('mouseup', this.boundOnDragEnd);
      this.boundOnDragEnd = null;
    }
  }

  collapseVideo(): void {
    this.isVideoCollapsed = true;
    const video = this.bugVideoRef?.nativeElement;
    if (video && !video.paused) video.pause();
  }

  onBugVideoLoadedMeta(): void {
    const video = this.bugVideoRef?.nativeElement;
    if (!video) return;
    this.videoDurationSec = Number.isFinite(video.duration) ? Math.max(0, video.duration) : 0;
    this.rebuildAllBugDurationMarkers();
    if (this.pendingSeekTimeSec != null) {
      const target = Math.min(this.pendingSeekTimeSec, this.videoDurationSec || this.pendingSeekTimeSec);
      video.currentTime = Math.max(0, target);
      // 只定位不自动播放，播放仅由用户点击 ▶ 触发
      this.pendingSeekTimeSec = null;
    }
  }

  onBugVideoTimeUpdate(): void {
    const video = this.bugVideoRef?.nativeElement;
    if (!video) return;
    this.videoCurrentTimeSec = Number.isFinite(video.currentTime) ? Math.max(0, video.currentTime) : 0;
  }

  onBugVideoSeekInput(value: string): void {
    const video = this.bugVideoRef?.nativeElement;
    if (!video) return;
    const next = Number(value);
    if (!Number.isFinite(next)) return;
    video.currentTime = Math.max(0, Math.min(next, this.videoDurationSec || next));
    this.videoCurrentTimeSec = video.currentTime;
  }

  onBugVideoPlay(): void { this.isVideoPlaying = true; }
  onBugVideoPause(): void { this.isVideoPlaying = false; }

  toggleBugVideoPlay(): void {
    const video = this.bugVideoRef?.nativeElement;
    if (!video) return;
    if (video.paused) void video.play().catch(() => { }); else video.pause();
  }

  onBugProgressTrackClick(event: MouseEvent): void {
    const track = this.bugProgressTrackRef?.nativeElement;
    if (!track || this.videoDurationSec <= 0) return;
    const rect = track.getBoundingClientRect();
    const ratio = rect.width > 0 ? (event.clientX - rect.left) / rect.width : 0;
    this.onBugVideoSeekInput(String(Math.max(0, Math.min(1, ratio)) * this.videoDurationSec));
  }

  async toggleBugVideoFullscreen(): Promise<void> {
    const container = this.bugVideoWrapRef?.nativeElement;
    if (!container) return;
    const doc = document as Document & { webkitFullscreenElement?: Element | null; webkitExitFullscreen?: () => Promise<void> | void };
    const element = container as HTMLDivElement & { webkitRequestFullscreen?: () => Promise<void> | void };
    const fullscreenElement = document.fullscreenElement || doc.webkitFullscreenElement || null;
    try {
      if (fullscreenElement === container) {
        if (document.exitFullscreen) await document.exitFullscreen();
        else if (doc.webkitExitFullscreen) await doc.webkitExitFullscreen();
        return;
      }
      if (element.requestFullscreen) await element.requestFullscreen();
      else if (element.webkitRequestFullscreen) await element.webkitRequestFullscreen();
    } catch { /* ignore */ }
  }

  @HostListener('document:fullscreenchange')
  @HostListener('document:webkitfullscreenchange')
  onFullscreenChange(): void {
    const container = this.bugVideoWrapRef?.nativeElement;
    const doc = document as Document & { webkitFullscreenElement?: Element | null };
    const fullscreenElement = document.fullscreenElement || doc.webkitFullscreenElement || null;
    this.isVideoFullscreen = !!container && fullscreenElement === container;
  }

  onBugVideoError(): void {
    if (this.bugVideoFallbackAttempted) return;
    this.bugVideoFallbackAttempted = true;
    const sessionId = (this.activeTab?.testagentSessionId || '').trim();
    if (!sessionId) return;
    this.bugVideoUrl = `${this.bugVideoFallbackBaseUrl}/${encodeURIComponent(sessionId)}.mp4`;
  }

  get playedPercent(): number {
    return this.videoDurationSec > 0 ? (this.videoCurrentTimeSec / this.videoDurationSec) * 100 : 0;
  }

  get currentTimeText(): string { return this.formatDuration(this.videoCurrentTimeSec); }
  get totalTimeText(): string { return this.formatDuration(this.videoDurationSec); }

  /*
  get highlightedRangeLeftPercent(): number {
    if (!this.selectedBugRange || this.videoDurationSec <= 0) return 0;
    return (Math.max(0, this.selectedBugRange.start) / this.videoDurationSec) * 100;
  }

  get highlightedRangeWidthPercent(): number {
    if (!this.selectedBugRange || this.videoDurationSec <= 0) return 0;
    const start = Math.max(0, this.selectedBugRange.start);
    const end = Math.min(this.videoDurationSec, Math.max(start, this.selectedBugRange.end));
    return ((end - start) / this.videoDurationSec) * 100;
  }
  */

  formatBugStartTime(seconds: number): string {
    const m = Math.floor(seconds / 60);
    const s = Math.floor(seconds % 60);
    return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  }

  trackByBugRowVm = (_index: number, vm: BugRowVm): string => vm.key;

  trackByBugDurationMarker = (_index: number, marker: { key: string }): string => marker.key;

  private resolveBugRowsFromTab(tab: TaskTabsPreviewItem | null): BugRow[] {
    const rows = (tab?.bugMark?.rows ?? []) as BugRow[];
    rows.forEach((row) => {
      row._durationView = this.buildDurationView(row.duration);
      row._isPassed = !(row.bug ?? '').trim();
    });
    return rows;
  }

  /** 依据 bugRows 的 _isPassed 重新计算「未通过/通过」行数 */
  private recomputeBugRowCounts(): void {
    this.bugRowCount = this.bugRows.reduce((n, r) => n + (r._isPassed === true ? 0 : 1), 0);
    this.passedRowCount = this.bugRows.length - this.bugRowCount;
    this.rebuildBugRowVms();
  }

  /** 秒 → mm:ss */
  private toMinSec(sec: number): string {
    const total = Math.max(0, Math.round(sec));
    const m = Math.floor(total / 60);
    const s = total % 60;
    return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  }

  private buildDurationView(duration: BugDuration | undefined): { range: string; rawRange: string; length: string } | null {
    const start = Number(duration?.start);
    const end = Number(duration?.end);
    if (!Number.isFinite(start) || !Number.isFinite(end)) return null;
    return {
      range: `${this.toMinSec(start)} → ${this.toMinSec(end)}`,
      rawRange: `${start.toFixed(2)}s → ${end.toFixed(2)}s`,
      length: this.toMinSec(Math.max(0, end - start)),
    };
  }

  private seekToBugStart(startSec: number): void {
    // 无视频源：正常展示详情，不做跳转
    if (!this.bugVideoUrl) return;
    const video = this.bugVideoRef?.nativeElement;
    if (!video) { this.pendingSeekTimeSec = Math.max(0, startSec); return; }
    if (this.videoDurationSec > 0) {
      video.currentTime = Math.max(0, Math.min(startSec, this.videoDurationSec));
      this.videoCurrentTimeSec = video.currentTime;
      // if (!this.isVideoCollapsed) void video.play().catch(() => { });
      return;
    }
    // 元数据未就绪：暂存，等 loadedmetadata 回调兑现
    this.pendingSeekTimeSec = Math.max(0, startSec);
    // if (!this.isVideoCollapsed) void video.play().catch(() => { });
  }

  /** 行 key：用 row.id（稳定、不随分页/排序/筛选变化）。id 缺失（手动新建未落库）才退回内容拼接，
   * 绝不能再带 index——分页后同一个 index 在不同页指向不同行，带 index 会导致展开/选中/切图状态跨页串位 */
  private makeBugRowKey(row: BugRow, _index: number): string {
    if (row.id != null) return `id:${row.id}`;
    return `tmp:${row.bug ?? ''}|${row.reason ?? ''}|${row.source ?? ''}`;
  }

  private formatDuration(inputSec: number): string {
    const sec = Math.max(0, Math.floor(Number.isFinite(inputSec) ? inputSec : 0));
    return `${Math.floor(sec / 60)}:${String(sec % 60).padStart(2, '0')}`;
  }

  private resolveBugVideoUrl(): string {
    const infoVideoUrl = (this.activeTab?.testagentVideoUrl || '').trim();
    if (infoVideoUrl) return infoVideoUrl;
    const sessionId = (this.activeTab?.testagentSessionId || '').trim();
    if (!sessionId) return '';
    return `${this.bugVideoLocalBaseUrl}/${encodeURIComponent(sessionId)}.mp4`;
  }

  private rebuildAllBugDurationMarkers(): void {
    if (this.videoDurationSec <= 0) {
      this.allBugDurationMarkers = [];
      return;
    }
    const duration = this.videoDurationSec;
    const markers: Array<{ key: string; left: number; width: number }> = [];
    for (let i = 0; i < this.bugRows.length; i++) {
      const row = this.bugRows[i];
      if (!row.duration) continue;
      const start = Math.max(0, row.duration.start);
      const end = Math.min(duration, Math.max(start + 0.01, row.duration.end));
      markers.push({
        key: String(row.id ?? `idx-${i}`),
        left: (start / duration) * 100,
        width: ((end - start) / duration) * 100,
      });
    }
    this.allBugDurationMarkers = markers;
  }

  private resetBugVideoState(): void {
    this.selectedBugRange = null;
    this.selectedBugKey = '';
    this.expandedBugKeys = new Set();
    this.detailImgIdx = {};
    this.videoDurationSec = 0;
    this.videoCurrentTimeSec = 0;
    this.allBugDurationMarkers = [];
    this.isVideoPlaying = false;
    this.pendingSeekTimeSec = null;
    this.isVideoFullscreen = false;
    this.bugVideoFallbackAttempted = false;
    this.bugVideoUrl = this.resolveBugVideoUrl();
    const video = this.bugVideoRef?.nativeElement;
    if (!video) return;
    video.pause();
    video.currentTime = 0;
    video.load();
  }
}
