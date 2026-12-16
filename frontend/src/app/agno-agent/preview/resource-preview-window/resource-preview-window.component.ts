import { Component, OnInit, OnDestroy, HostListener, ElementRef, ViewChild, AfterViewChecked, NgZone, ChangeDetectionStrategy, ChangeDetectorRef } from '@angular/core';
import { trigger, transition, style, animate } from '@angular/animations';
import { Subscription } from 'rxjs';
import { MermaidAPI } from 'ngx-markdown';
import { AiReportPreview, KnowledgeDirectoryPreview, ResourcePreviewService, TaskTabsPreview, TaskTabsPreviewItem } from '../../../services/preview/resource-preview.service';
import { KnowledgeReviewPanelData } from '../../../services/preview/knowledge-review.service';
import { AgentLayoutService } from '../../../services/preview/agent-layout.service';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import { isFileViewerPreviewable } from '@domain/file-viewer';
import { enhanceMarkdownCodeBlocks } from '../../utils/enhance-markdown-code-blocks.util';
import { stabilizeStreamingMarkdown } from '../../utils/streaming-markdown.util';
import { LogReportTaskBlock, WorkspaceFileEntry } from '../reports/reports.types';


@Component({
  selector: 'app-resource-preview-window',
  templateUrl: './resource-preview-window.component.html',
  styleUrls: ['./resource-preview-window.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
  animations: [
    trigger('slideIn', [
      transition(':enter', [
        style({ transform: 'translateX(100%)' }),
        animate('220ms ease-out', style({ transform: 'translateX(0)' }))
      ]),
      transition(':leave', [
        animate('180ms ease-in', style({ transform: 'translateX(100%)' }))
      ])
    ]),
    trigger('fadeMask', [
      transition(':enter', [
        style({ opacity: 0 }),
        animate('180ms ease-out', style({ opacity: 1 }))
      ]),
      transition(':leave', [
        animate('150ms ease-in', style({ opacity: 0 }))
      ])
    ])
  ]
})
export class ResourcePreviewWindowComponent implements OnInit, OnDestroy, AfterViewChecked {
  @ViewChild('resizer', { static: false }) resizerRef!: ElementRef<HTMLDivElement>;
  @ViewChild('tabScrollable', { static: false }) tabScrollableRef?: ElementRef<HTMLDivElement>;
  @ViewChild('tabList', { static: false }) tabListRef?: ElementRef<HTMLDivElement>;
  @ViewChild('subWorkflowFlowRef', { static: false }) subWorkflowFlowRef?: ElementRef<HTMLDivElement>;
  
  isOpen = false;
  previewMode: 'file' | 'taskTabs' | 'aiReport' | 'knowledgeDirectory' | 'knowledgeReview' = 'file';
  file: any = null;
  fileType: 'image' | 'video' | 'document' | 'text' | 'other' | null = null;
  /** 是否可用 File Viewer 预览（PDF / Office / 压缩包等） */
  canPreviewWithFileViewer = false;
  taskTabs: TaskTabsPreview | null = null;
  activeTaskTabId = '';
  aiReport: AiReportPreview | null = null;
  knowledgeDirectory: KnowledgeDirectoryPreview | null = null;
  knowledgeReview: KnowledgeReviewPanelData | null = null;
  activeTaskBlocks: LogReportTaskBlock[] = [];
  readonly previewMermaidOptions: MermaidAPI.Config = {
    theme: MermaidAPI.Theme.Default,
    securityLevel: MermaidAPI.SecurityLevel.Strict,
    flowchart: {
      useMaxWidth: true,
      htmlLabels: true
    },
    sequence: { useMaxWidth: true }
  };
  width = 0;
  isMaximized = false;
  /** 手机端：90% 宽遮罩抽屉 */
  isMobileLayout = false;
  
  private subscriptions: Subscription[] = [];
  private isResizing = false;
  private startX = 0;
  private startWidth = 0;
  private widthBeforeMaximize: number | null = null;
  private sidebarCollapsedBeforeMaximize: boolean | null = null;
  private mobileMediaQuery?: MediaQueryList;
  private mobileMediaListener?: (event: MediaQueryListEvent) => void;

  /** 自动滚动：记录上次活跃 tab 的内容指纹和 tab ID，用于检测新内容追加 */
  private readonly autoScrollThreshold = 80;
  private lastAutoScrollTabId = '';
  private lastAutoScrollFingerprint = 0;
  private userNearBottom = true;
  private pendingAutoScroll = false;
  private pendingScrollToTop = false;

  /** tab 列表拖拽滚动状态 */
  private isDraggingTabList = false;
  private tabDragStartX = 0;
  private tabDragScrollLeft = 0;
  private tabDragMoved = false;
  private boundOnTabDragMove: ((e: MouseEvent) => void) | null = null;
  private boundOnTabDragEnd: ((e: MouseEvent) => void) | null = null;

  get effectiveIsOpen(): boolean {
    return this.isOpen;
  }

  get activeTaskTab(): TaskTabsPreviewItem | null {
    if (!this.taskTabs || this.taskTabs.tabs.length === 0) {
      return null;
    }

    const selected = this.taskTabs.tabs.find((tab) => tab.id === this.activeTaskTabId);
    if (selected) return selected;

    return this.taskTabs.tabs[0] ?? null;
  }

  private buildTaskBlocks(tab: TaskTabsPreviewItem | null): LogReportTaskBlock[] {
    if (!tab?.replySegments?.length) {
      return [];
    }

    const toolById = new Map((tab.toolCalls ?? []).map((item) => [item.toolCallId, item]));
    const blocks: LogReportTaskBlock[] = [];
    const lastSegIndex = tab.replySegments.length - 1;
    const tabRunning = tab.status === 'running';
    tab.replySegments.forEach((segment, index) => {
      if (segment.type === 'run_content' && segment.text.trim() !== '') {
        blocks.push({
          id: `md-seg-${index}`,
          type: 'markdown',
          content: stabilizeStreamingMarkdown(segment.text),
        });
        return;
      }
      if (segment.type === 'reasoning' && segment.text.trim() !== '') {
        blocks.push({
          id: `reasoning-seg-${index}`,
          type: 'reasoning',
          content: stabilizeStreamingMarkdown(segment.text),
          streaming: tabRunning && index === lastSegIndex,
          expanded: false,
        });
        return;
      }
      if (segment.type === 'steer' && segment.steer.messages.length > 0) {
        blocks.push({
          id: `steer-seg-${index}`,
          type: 'steer',
          steer: segment.steer,
        });
        return;
      }
      if (segment.type === 'tool_call') {
        const toolCall = toolById.get(segment.toolCallId);
        if (!toolCall) return;
        const { strippedResult, workspaceFiles } = this.extractWorkspaceFiles(toolCall.result ?? '');
        blocks.push({
          id: `tc-${toolCall.taskRunId}-${toolCall.toolCallId}`,
          type: 'toolCall',
          toolCall,
          toolCallStrippedResult: workspaceFiles.length > 0 ? strippedResult : undefined,
        });
        if (workspaceFiles.length > 0) {
          blocks.push({
            id: `wsf-${toolCall.taskRunId}-${toolCall.toolCallId}`,
            type: 'workspaceFiles',
            workspaceFiles,
          });
        }
      }
    });
    return blocks;
  }

  private taskTabBlocksFingerprint(tab: TaskTabsPreviewItem | null | undefined): number {
    if (!tab) {
      return 0;
    }
    // 含 status：running→completed 时需重建，才能把 reasoning.streaming 置 false 并触发自动收起
    let fingerprint = (tab.toolCalls?.length ?? 0) * 10000 + (tab.status === 'running' ? 1 : 2);
    for (const segment of tab.replySegments ?? []) {
      if (segment.type === 'run_content' || segment.type === 'reasoning') {
        fingerprint += segment.text.length;
      } else if (segment.type === 'steer') {
        fingerprint += segment.steer.messages.reduce((sum, message) => sum + message.length, 0);
      } else {
        fingerprint += 1;
      }
    }
    return fingerprint;
  }

  /** 从文本中提取 workspace-files fence block，返回去除后的文本和解析出的文件列表 */
  private extractWorkspaceFiles(text: string): { strippedResult: string; workspaceFiles: WorkspaceFileEntry[] } {
    const FENCE_RE = /```workspace-files\n([\s\S]*?)\n```/;
    const match = FENCE_RE.exec(text);
    if (!match) return { strippedResult: text, workspaceFiles: [] };

    let files: WorkspaceFileEntry[];
    try {
      files = JSON.parse(match[1]);
      if (!Array.isArray(files)) return { strippedResult: text, workspaceFiles: [] };
    } catch {
      return { strippedResult: text, workspaceFiles: [] };
    }

    const strippedResult = (text.slice(0, match.index) + text.slice(match.index + match[0].length)).trim();
    return { strippedResult, workspaceFiles: files };
  }

  get displayTitle(): string {
    if (this.previewMode === 'taskTabs') return this.taskTabs?.title ?? '任务详情';
    if (this.previewMode === 'aiReport') return this.aiReport?.title ?? 'AI资源回归报告';
    if (this.previewMode === 'knowledgeDirectory') return this.knowledgeDirectory?.title ?? '工作区目录';
    if (this.previewMode === 'knowledgeReview') return (this.knowledgeReview?.title ?? '知识库审核') + ' · 审核明细';
    return this.file?.name ?? '';
  }

  constructor(
    private previewService: ResourcePreviewService,
    private layoutService: AgentLayoutService,
    private ngZone: NgZone,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    this.initMobileLayout();

    this.subscriptions.push(
      this.previewService.getPreviewState().subscribe(state => {
        const wasOpen = this.isOpen;
        this.isOpen = state.isOpen;
        this.previewMode = state.previewMode;
        this.file = state.file;
        this.fileType = state.fileType;
        this.canPreviewWithFileViewer =
          state.previewMode === 'file' &&
          !!state.file?.url &&
          isFileViewerPreviewable(state.file?.name);
        this.taskTabs = state.taskTabs;
        this.aiReport = state.aiReport ?? null;
        this.knowledgeDirectory = state.knowledgeDirectory ?? null;
        this.knowledgeReview = state.knowledgeReview ?? null;

        if (!state.isOpen) {
          this.resetMaximizeState();
        } else if (this.isMobileLayout && !wasOpen) {
          this.previewService.ensureMobileDrawerWidth();
        }

        if (state.previewMode === 'taskTabs') {
          const prevTabId = this.activeTaskTabId;
          this.activeTaskTabId = state.taskTabs?.activeTabId ?? state.taskTabs?.tabs[0]?.id ?? '';
          if (this.activeTaskTabId !== prevTabId) {
            if (this.isReportDetailTaskTabs()) {
              this.pendingScrollToTop = true;
            } else {
              this.userNearBottom = true;
              this.lastAutoScrollTabId = this.activeTaskTabId;
              this.lastAutoScrollFingerprint = 0;
              this.pendingAutoScroll = true;
            }
          }
        }
        this.refreshActiveTaskBlocks();
        this.cdr.markForCheck();
      })
    );

    this.subscriptions.push(
      this.previewService.getWidth().subscribe(width => {
        this.width = width;
        this.cdr.markForCheck();
      })
    );
  }

  ngOnDestroy(): void {
    this.teardownMobileLayout();
    this.subscriptions.forEach(sub => sub.unsubscribe());
    this.removeTabDragListeners();
  }

  ngAfterViewChecked(): void {
    if (this.activeTaskTab?.status !== 'running') {
      this.enhanceCodeBlocks();
    }

    if (this.pendingScrollToTop) {
      this.pendingScrollToTop = false;
      const el = this.tabScrollableRef?.nativeElement;
      if (el) {
        requestAnimationFrame(() => {
          el.scrollTop = 0;
        });
      }
    }

    // 执行待处理的自动滚动
    if (this.pendingAutoScroll) {
      this.pendingAutoScroll = false;
      const el = this.tabScrollableRef?.nativeElement;
      if (el) {
        // 延迟到下一帧确保 DOM 完全渲染后再滚到底部（批量 replay 等场景内容较多）
        requestAnimationFrame(() => {
          el.scrollTop = el.scrollHeight;
        });
      }
    }
    // 注意：不再在此处调用 updateUserNearBottom()
    // 该方法读取 scrollHeight/scrollTop/clientHeight 会强制 reflow，
    // 在高频变更检测下（流式消息）累积造成严重卡顿（939ms forced reflow）。
    // 改由 scroll 事件驱动，见 onTabScrollAreaScroll()。
  }

  /** tab 内容区滚动事件回调，仅在用户实际滚动时更新底部判断 */
  onTabScrollAreaScroll(): void {
    this.updateUserNearBottom();
  }

  // ─── Tab 列表拖拽滚动 ─────────────────────────────────────────────
  /** 鼠标按下开始拖拽 tab 列表 */
  onTabListMouseDown(event: MouseEvent): void {
    const container = this.tabListRef?.nativeElement;
    if (!container) return;
    if (event.button !== 0) return; // 仅左键

    this.isDraggingTabList = true;
    this.tabDragMoved = false;
    this.tabDragStartX = event.clientX;
    this.tabDragScrollLeft = container.scrollLeft;
    container.style.cursor = 'grabbing';

    this.removeTabDragListeners();
    this.boundOnTabDragMove = (e: MouseEvent) => this.onTabDragMove(e);
    this.boundOnTabDragEnd = (e: MouseEvent) => this.onTabDragEnd(e);
    this.ngZone.runOutsideAngular(() => {
      document.addEventListener('mousemove', this.boundOnTabDragMove!);
      document.addEventListener('mouseup', this.boundOnTabDragEnd!);
    });
  }

  private onTabDragMove(event: MouseEvent): void {
    if (!this.isDraggingTabList) return;
    const container = this.tabListRef?.nativeElement;
    if (!container) return;
    const dx = event.clientX - this.tabDragStartX;
    if (Math.abs(dx) > 3) {
      this.tabDragMoved = true;
    }
    container.scrollLeft = this.tabDragScrollLeft - dx;
  }

  private onTabDragEnd(_event: MouseEvent): void {
    const container = this.tabListRef?.nativeElement;
    if (container) {
      container.style.cursor = '';
    }
    this.isDraggingTabList = false;
    this.removeTabDragListeners();
  }

  private removeTabDragListeners(): void {
    if (this.boundOnTabDragMove) {
      document.removeEventListener('mousemove', this.boundOnTabDragMove);
      this.boundOnTabDragMove = null;
    }
    if (this.boundOnTabDragEnd) {
      document.removeEventListener('mouseup', this.boundOnTabDragEnd);
      this.boundOnTabDragEnd = null;
    }
  }

  /** 拖拽过程中阻止 tab 点击选中 */
  onTabClick(tabId: string): void {
    if (this.tabDragMoved) return;
    this.selectTaskTab(tabId);
  }

  // ─── 子 workflow 流程图拖拽滚动 ─────────────────────────────────────
  private isSubWorkflowFlowDragging = false;
  private subFlowDragStartX = 0;
  private subFlowDragScrollLeft = 0;
  private boundSubFlowDragMove: ((e: MouseEvent) => void) | null = null;
  private boundSubFlowDragEnd: ((e: MouseEvent) => void) | null = null;

  onSubWorkflowFlowMouseDown(event: MouseEvent): void {
    const container = this.subWorkflowFlowRef?.nativeElement;
    if (!container || event.button !== 0) return;
    this.isSubWorkflowFlowDragging = true;
    this.subFlowDragStartX = event.clientX;
    this.subFlowDragScrollLeft = container.scrollLeft;
    container.style.cursor = 'grabbing';

    this.boundSubFlowDragMove = (e: MouseEvent) => {
      if (!this.isSubWorkflowFlowDragging) return;
      const dx = e.clientX - this.subFlowDragStartX;
      container.scrollLeft = this.subFlowDragScrollLeft - dx;
    };
    this.boundSubFlowDragEnd = () => {
      container.style.cursor = '';
      this.isSubWorkflowFlowDragging = false;
      if (this.boundSubFlowDragMove) document.removeEventListener('mousemove', this.boundSubFlowDragMove);
      if (this.boundSubFlowDragEnd) document.removeEventListener('mouseup', this.boundSubFlowDragEnd);
      this.boundSubFlowDragMove = null;
      this.boundSubFlowDragEnd = null;
    };
    this.ngZone.runOutsideAngular(() => {
      document.addEventListener('mousemove', this.boundSubFlowDragMove!);
      document.addEventListener('mouseup', this.boundSubFlowDragEnd!);
    });
  }

  @HostListener('document:mousemove', ['$event'])
  onMouseMove(event: MouseEvent): void {
    if (!this.isResizing) return;

    const deltaX = this.startX - event.clientX; // 向右拖拽是减小宽度
    const newWidth = this.startWidth + deltaX;
    this.previewService.setWidth(newWidth);

    if (this.isMaximized) {
      this.isMaximized = false;
      this.widthBeforeMaximize = null;
      this.sidebarCollapsedBeforeMaximize = null;
    }
  }

  @HostListener('document:mouseup')
  onMouseUp(): void {
    this.isResizing = false;
    document.body.style.cursor = '';
    document.body.style.userSelect = '';
  }

  onResizerMouseDown(event: MouseEvent): void {
    if (this.isMaximized) {
      return;
    }

    event.preventDefault();
    this.isResizing = true;
    this.startX = event.clientX;
    this.startWidth = this.width;
    document.body.style.cursor = 'ew-resize';
    document.body.style.userSelect = 'none';
  }

  selectTaskTab(tabId: string): void {
    if (this.activeTaskTabId === tabId) {
      return;
    }
    this.activeTaskTabId = tabId;
    this.previewService.setTaskTabsActiveTab(tabId);
    this.refreshActiveTaskBlocks();
    if (this.isReportDetailTaskTabs()) {
      this.pendingScrollToTop = true;
    } else {
      this.userNearBottom = true;
      this.lastAutoScrollTabId = tabId;
      const tab = this.activeTaskTab;
      this.lastAutoScrollFingerprint = this.taskTabBlocksFingerprint(tab);
    }
    this.cdr.markForCheck();
  }

  hasRunningTaskTabs(): boolean {
    return (this.taskTabs?.tabs ?? []).some((tab) => tab.status === 'running');
  }

  isSubtaskDetailTaskTabs(): boolean {
    const title = (this.taskTabs?.title || '').trim();
    return title.includes('子任务详情');
  }

  isReportDetailTaskTabs(): boolean {
    const title = (this.taskTabs?.title || '').trim();
    return title.includes('报告详情');
  }

  closePreview(): void {
    if (this.isMaximized) {
      this.restorePreviewSize();
    }
    this.previewService.closePreview();
  }

  closePreviewByUser(): void {
    if (this.isMaximized) {
      this.restorePreviewSize();
    }
    this.layoutService.setSidebarCollapsed(false);
    this.previewService.closePreview();
  }

  onMobileMaskClick(): void {
    this.closePreviewByUser();
  }

  private initMobileLayout(): void {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
      return;
    }
    this.mobileMediaQuery = window.matchMedia(MOBILE_MEDIA_QUERY);
    this.applyMobileLayout(this.mobileMediaQuery.matches);
    this.mobileMediaListener = (event: MediaQueryListEvent) => {
      this.applyMobileLayout(event.matches);
      this.cdr.markForCheck();
    };
    if (typeof this.mobileMediaQuery.addEventListener === 'function') {
      this.mobileMediaQuery.addEventListener('change', this.mobileMediaListener);
    } else {
      this.mobileMediaQuery.addListener(this.mobileMediaListener);
    }
  }

  private teardownMobileLayout(): void {
    if (!this.mobileMediaQuery || !this.mobileMediaListener) {
      return;
    }
    if (typeof this.mobileMediaQuery.removeEventListener === 'function') {
      this.mobileMediaQuery.removeEventListener('change', this.mobileMediaListener);
    } else {
      this.mobileMediaQuery.removeListener(this.mobileMediaListener);
    }
    this.mobileMediaQuery = undefined;
    this.mobileMediaListener = undefined;
  }

  private applyMobileLayout(isMobile: boolean): void {
    this.isMobileLayout = isMobile;
    if (isMobile && this.isOpen) {
      this.previewService.ensureMobileDrawerWidth();
    }
  }

  toggleMaximize(): void {
    if (this.isMobileLayout) {
      return;
    }
    if (this.isMaximized) {
      this.restorePreviewSize();
      return;
    }

    this.maximizePreview();
  }

  private maximizePreview(): void {
    this.widthBeforeMaximize = this.width > 0 ? this.width : null;
    this.sidebarCollapsedBeforeMaximize = this.layoutService.peekSidebarCollapsed();
    this.layoutService.setSidebarCollapsed(true);
    this.previewService.setWidth(this.previewService.getMaxWidth());
    this.isMaximized = true;
  }

  private restorePreviewSize(): void {
    const restoreWidth = this.widthBeforeMaximize;
    if (restoreWidth && restoreWidth > 0) {
      this.previewService.setWidth(restoreWidth);
    } else {
      this.previewService.ensureWidthInitialized();
    }

    if (this.sidebarCollapsedBeforeMaximize !== null) {
      this.layoutService.setSidebarCollapsed(this.sidebarCollapsedBeforeMaximize);
    }

    this.resetMaximizeState();
  }

  private resetMaximizeState(): void {
    this.isMaximized = false;
    this.widthBeforeMaximize = null;
    this.sidebarCollapsedBeforeMaximize = null;
  }

  /** 上次 buildTaskBlocks 时的 tab 内容指纹；相同则跳过重建 */
  private lastBlocksTabId = '';
  private lastBlocksFingerprint = -1;

  private refreshActiveTaskBlocks(): void {
    const tab = this.activeTaskTab;
    const tabId = tab?.id ?? '';
    const fingerprint = this.taskTabBlocksFingerprint(tab);

    // 内容指纹未变 → 跳过 buildTaskBlocks，省去 markdown 重解析
    if (tabId !== this.lastBlocksTabId || fingerprint !== this.lastBlocksFingerprint) {
      this.lastBlocksTabId = tabId;
      this.lastBlocksFingerprint = fingerprint;
      this.activeTaskBlocks = this.buildTaskBlocks(tab);
      if (tab?.status === 'running') {
        requestAnimationFrame(() => this.enhanceCodeBlocks());
      }
    }

    // 自动滚动检测：running 状态且有新内容追加时标记
    if (tab) {
      if (tab.status === 'running' && tabId === this.lastAutoScrollTabId && fingerprint > this.lastAutoScrollFingerprint) {
        if (this.userNearBottom) {
          this.pendingAutoScroll = true;
        }
      }
      this.lastAutoScrollTabId = tabId;
      this.lastAutoScrollFingerprint = fingerprint;
    }
  }

  private updateUserNearBottom(): void {
    const el = this.tabScrollableRef?.nativeElement;
    if (!el) return;
    this.userNearBottom = el.scrollHeight - el.scrollTop - el.clientHeight <= this.autoScrollThreshold;
  }

  private enhanceCodeBlocks(): void {
    const host = this.resizerRef?.nativeElement?.closest('.resource-preview-window') as HTMLElement | null;
    const root = host ?? document.querySelector('.resource-preview-window');
    if (!root) return;

    const tabRunning = this.activeTaskTab?.status === 'running';

    enhanceMarkdownCodeBlocks({
      root,
      preSelector: '.resource-preview-window__tab-content pre, .resource-preview-window__thinking-markdown pre',
      isStreamCollapsedScope: () => tabRunning,
    });
  }
}
