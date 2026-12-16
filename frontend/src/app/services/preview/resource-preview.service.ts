import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, Subject } from 'rxjs';
import { ChatMessageFile } from '@domain/chat-file';
import { isFileViewerPreviewable } from '@domain/file-viewer';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import { AgentLayoutService } from './agent-layout.service';
import { SessionReportBugResult } from './session-report.service';
import { SubWorkflowStepNode, WorkflowTaskTabReplySegment } from '@domain/workflow';
import { KnowledgeReviewPanelData } from './knowledge-review.service';

/** 手机端预览抽屉占视口宽度比例 */
const MOBILE_PREVIEW_FRACTION = 0.9;

export interface TaskTabsPreviewItem {
  id: string;
  title: string;
  subtitle?: string;
  status: 'running' | 'completed' | 'error' | 'cancelled';
  /** RunContent / ToolCall / UserSteerMessage 时序片段 */
  replySegments?: WorkflowTaskTabReplySegment[];
  runId: string;
  testagentSessionId?: string;
  /** testagent_info.video_url，优先作为 bug 视频地址 */
  testagentVideoUrl?: string;
  runType: 'run' | 'team' | 'bugMark';
  updatedAt?: number;
  createdAtText?: string;
  updatedAtText?: string;
  /** RunIntermediateContent 累加内容（MD 格式） */
  intermediateContent?: string;
  bugMark?: {
    reportId: number;
    groupName: string;
    rows: Array<SessionReportBugResult>;
  };
  toolCalls?: Array<{
    toolCallId: string;
    taskRunId: string;
    toolName: string;
    toolArgs: string;
    metricsDuration: string;
    result: string;
    status: 'running' | 'completed';
    createdAt: number;
    updatedAt: number;
  }>;
}

export interface TaskTabsPreview {
  title: string;
  tabs: TaskTabsPreviewItem[];
  activeTabId?: string;
  sourceRunId?: string;
  sourceStepId?: string;
  sourcePlanWorkflowId?: string;
  /** plan card 唯一标识，用于精确区分同一 step 下 workflowId 相同但 planId 不同的 card */
  sourcePlanBindingKey?: string;
  thinking?: { event: string; content: string } | null;
  /** 子 workflow 内部 step 执行流程（线性流程图数据） */
  subWorkflowSteps?: SubWorkflowStepNode[];
  /** 报告详情每次打开时递增，用于重置面板 Tab */
  openKey?: number;
  /** 打开后自动跳转到视频时间戳（秒），null 表示不跳转；每次传值确保 Angular 检测变化 */
  initialSeekTimeSec?: number | null;
}

export interface AiReportPreview {
  title?: string;
  groupName: string;
  datasetId: string;
  setType?: number;
  /** 可选：深度链接到具体检测用例的 taskId */
  taskId?: string;
  taskCount?: number;
  algoAbnormalCount?: number;
  abnormalYCount?: number;
  labeledTaskCount?: number;
  recall?: number;
  falsePositiveRate?: number;
  accuracy?: number;
}

export interface KnowledgeDirectoryPreview {
  title?: string;
  groupName: string;
  refreshKey?: number;
  /** 打开后自动定位到指定路径（文件或目录）；缺省时不做定位 */
  initialPath?: string;
  /** 初始显示的根类型：'group' 组目录 / 'personal' 个人目录；缺省 'group' */
  initialRoot?: 'group' | 'personal';
}

export interface PreviewState {
  isOpen: boolean;
  previewMode: 'file' | 'taskTabs' | 'aiReport' | 'knowledgeDirectory' | 'knowledgeReview';
  file: ChatMessageFile | null;
  fileType: 'image' | 'video' | 'document' | 'text' | 'other' | null;
  taskTabs: TaskTabsPreview | null;
  aiReport: AiReportPreview | null;
  knowledgeDirectory: KnowledgeDirectoryPreview | null;
  knowledgeReview: KnowledgeReviewPanelData | null;
}

@Injectable({
  providedIn: 'root'
})
export class ResourcePreviewService {
  private readonly minPreviewWidth = 200;
  private readonly maxPreviewGap = 8;
  private readonly collapsedSidebarWidth = 56;

  private previewState$ = new BehaviorSubject<PreviewState>({
    isOpen: false,
    previewMode: 'file',
    file: null,
    fileType: null,
    taskTabs: null,
    aiReport: null,
    knowledgeDirectory: null,
    knowledgeReview: null,
  });

  private width$ = new BehaviorSubject<number>(0);

  /** 预览内选中任务 ID 变更，由列表页统一写入 URL */
  private readonly aiReportSelectedTaskId$ = new Subject<string | null>();

  /** 用户是否手动 click 了某个子任务 tab；重置时机：打开新的 plan card / 关闭预览 */
  private userManuallySelectedTab = false;
  /** 上一次已知的 tab ID 集合，用于检测新增 tab */
  private knownTabIds = new Set<string>();

  constructor(private layoutService: AgentLayoutService) {
    if (typeof window !== 'undefined') {
      setTimeout(() => this.initDefaultWidth(), 0);
      window.addEventListener('resize', () => this.handleViewportResize());
    }
  }

  private handleViewportResize(): void {
    if (this.isMobileViewport() && this.previewState$.value.isOpen) {
      this.ensureMobileDrawerWidth();
      return;
    }

    if (this.width$.value === 0) {
      this.initDefaultWidth();
      return;
    }

    this.width$.next(this.clampWidth(this.width$.value));
  }

  private isMobileViewport(): boolean {
    return typeof window !== 'undefined'
      && typeof window.matchMedia === 'function'
      && window.matchMedia(MOBILE_MEDIA_QUERY).matches;
  }

  private getAvailablePreviewWidth(): number {
    if (typeof window === 'undefined') {
      return 960;
    }

    // 手机端预览为遮罩抽屉，可用宽度按视口计算（侧栏已隐藏，勿再扣 56）
    if (this.isMobileViewport()) {
      return Math.floor(window.innerWidth);
    }

    const root = document.querySelector('.agno-agent-root') as HTMLElement | null;
    const sidebar = document.querySelector('.agno-sidebar') as HTMLElement | null;

    const rootWidth = root?.clientWidth || window.innerWidth;
    const isSidebarCollapsed = this.layoutService.peekSidebarCollapsed();
    const sidebarWidth = isSidebarCollapsed
      ? this.collapsedSidebarWidth
      : (sidebar?.offsetWidth || 0);
    const available = Math.floor(rootWidth - sidebarWidth - this.maxPreviewGap);

    if (available > 0) {
      return available;
    }

    return Math.floor(window.innerWidth - this.maxPreviewGap);
  }

  private clampWidth(width: number): number {
    const max = this.getMaxWidth();
    return Math.max(this.minPreviewWidth, Math.min(max, Math.round(width)));
  }

  getMaxWidth(): number {
    return Math.max(this.minPreviewWidth, this.getAvailablePreviewWidth());
  }

  private initDefaultWidth(onlyWhenUnset: boolean = true): void {
    if (typeof window === 'undefined') return;

    const targetWidth = Math.max(240, Math.floor(this.getMaxWidth() / 2));

    if (!onlyWhenUnset || this.width$.value === 0) {
      this.width$.next(this.clampWidth(targetWidth));
    }
  }

  getPreviewState(): Observable<PreviewState> {
    return this.previewState$.asObservable();
  }

  peekPreviewState(): PreviewState {
    return this.previewState$.value;
  }

  /** 用户是否手动 click 过子任务 tab */
  isUserManuallySelectedTab(): boolean {
    return this.userManuallySelectedTab;
  }

  /** 标记为手动操作（切换 plan 卡片时调用），阻止自动跳 tab */
  markUserManuallySelected(): void {
    this.userManuallySelectedTab = true;
  }

  getWidth(): Observable<number> {
    return this.width$.asObservable();
  }

  ensureWidthInitialized(): void {
    if (this.width$.value === 0) {
      this.initDefaultWidth();
    }
  }

  private objectUrlToRevoke: string | null = null;

  openPreview(file: ChatMessageFile | File): void {
    let normalized: ChatMessageFile;
    if (file instanceof File) {
      this.revokeObjectUrl();
      const objectUrl = URL.createObjectURL(file);
      this.objectUrlToRevoke = objectUrl;
      normalized = {
        name: file.name,
        size: file.size,
        type: file.type,
        url: objectUrl
      };
    } else {
      normalized = file;
    }
    const fileType = this.detectFileType(normalized);
    this.previewState$.next({
      isOpen: true,
      previewMode: 'file',
      file: normalized,
      fileType,
      taskTabs: null,
      aiReport: null,
      knowledgeDirectory: null,
      knowledgeReview: null
    });

    if (this.width$.value === 0) {
      this.initDefaultWidth();
    }
  }

  closePreview(): void {
    this.revokeObjectUrl();
    this.userManuallySelectedTab = false;
    this.knownTabIds.clear();
    this.previewState$.next({
      isOpen: false,
      previewMode: 'file',
      file: null,
      fileType: null,
      taskTabs: null,
      aiReport: null,
      knowledgeDirectory: null,
      knowledgeReview: null
    });
  }

  openTaskTabsPreview(payload: TaskTabsPreview): void {
    const tabs = payload.tabs ?? [];
    if (tabs.length === 0) return;

    // 打开新的 plan card，重置手动选择标志
    this.userManuallySelectedTab = false;
    this.knownTabIds = new Set(tabs.map((tab) => tab.id));

    const selectedTabId = this.resolveTaskTabsActiveTabId(tabs, payload.activeTabId);

    this.revokeObjectUrl();
    this.previewState$.next({
      isOpen: true,
      previewMode: 'taskTabs',
      file: null,
      fileType: null,
      taskTabs: {
        ...payload,
        activeTabId: selectedTabId
      },
      aiReport: null,
      knowledgeDirectory: null,
      knowledgeReview: null
    });

    if (this.width$.value === 0) {
      this.initDefaultWidth();
    }
  }

  updateTaskTabsPreview(payload: TaskTabsPreview): void {
    const current = this.previewState$.value;
    if (!current.isOpen || current.previewMode !== 'taskTabs') return;

    const tabs = payload.tabs ?? [];
    if (tabs.length === 0) return;

    // 用 planBindingKey 精确校验：不同 plan card 的更新不能覆盖当前预览
    const curBindingKey = current.taskTabs?.sourcePlanBindingKey;
    const newBindingKey = payload.sourcePlanBindingKey;
    if (curBindingKey !== newBindingKey) return;

    let selectedTabId: string;
    if (this.userManuallySelectedTab) {
      // 用户手动选过 tab，保持不动（除非该 tab 已不存在）
      const currentTabId = current.taskTabs?.activeTabId ?? '';
      selectedTabId = tabs.some((tab) => tab.id === currentTabId)
        ? currentTabId
        : this.resolveTaskTabsActiveTabId(tabs);
    } else {
      // 用户没有手动选过，自动切换到最新新增的 tab
      const newTabIds = tabs.map((tab) => tab.id);
      const newlyAddedTab = newTabIds.find((id) => !this.knownTabIds.has(id));
      if (newlyAddedTab) {
        selectedTabId = newlyAddedTab;
      } else {
        // 没有新增 tab，保持当前
        const currentTabId = current.taskTabs?.activeTabId ?? '';
        selectedTabId = tabs.some((tab) => tab.id === currentTabId)
          ? currentTabId
          : this.resolveTaskTabsActiveTabId(tabs);
      }
    }

    // 更新已知 tab 集合
    this.knownTabIds = new Set(tabs.map((tab) => tab.id));

    this.previewState$.next({
      ...current,
      previewMode: 'taskTabs',
      file: null,
      fileType: null,
      taskTabs: {
        ...payload,
        activeTabId: selectedTabId
      },
      aiReport: null,
      knowledgeDirectory: null,
      knowledgeReview: null
    });
  }

  setTaskTabsActiveTab(tabId: string): void {
    if (!tabId) return;
    const current = this.previewState$.value;
    if (!current.isOpen || current.previewMode !== 'taskTabs' || !current.taskTabs) return;
    if (!current.taskTabs.tabs.some((tab) => tab.id === tabId)) return;
    if (current.taskTabs.activeTabId === tabId) return;

    // 用户主动 click 了某个 tab，标记为手动选择
    this.userManuallySelectedTab = true;

    this.previewState$.next({
      ...current,
      taskTabs: {
        ...current.taskTabs,
        activeTabId: tabId
      }
    });
  }

  openAiReportPreview(payload: AiReportPreview): void {
    this.revokeObjectUrl();
    this.previewState$.next({
      isOpen: true,
      previewMode: 'aiReport',
      file: null,
      fileType: null,
      taskTabs: null,
      aiReport: payload,
      knowledgeDirectory: null,
      knowledgeReview: null
    });

    if (this.width$.value === 0) {
      this.initDefaultWidth();
    }
  }

  clearAiReportDeepLinkTaskId(): void {
    const current = this.previewState$.value;
    if (!current.isOpen || current.previewMode !== 'aiReport' || !current.aiReport?.taskId) {
      return;
    }
    this.previewState$.next({
      ...current,
      aiReport: {
        ...current.aiReport,
        taskId: undefined,
      },
    });
  }

  /** 预览面板内切换任务详情时通知路由页同步 task_id */
  requestAiReportTaskIdInUrl(taskId: string | null): void {
    this.aiReportSelectedTaskId$.next(taskId);
  }

  watchAiReportTaskIdInUrl(): Observable<string | null> {
    return this.aiReportSelectedTaskId$.asObservable();
  }

  openKnowledgeDirectoryPreview(payload: KnowledgeDirectoryPreview): void {
    this.revokeObjectUrl();
    this.previewState$.next({
      isOpen: true,
      previewMode: 'knowledgeDirectory',
      file: null,
      fileType: null,
      taskTabs: null,
      aiReport: null,
      knowledgeDirectory: payload,
      knowledgeReview: null
    });

    if (this.width$.value === 0) {
      this.initDefaultWidth();
    }
  }

  openKnowledgeReviewPreview(payload: KnowledgeReviewPanelData): void {
    this.revokeObjectUrl();
    this.previewState$.next({
      isOpen: true,
      previewMode: 'knowledgeReview',
      file: null,
      fileType: null,
      taskTabs: null,
      aiReport: null,
      knowledgeDirectory: null,
      knowledgeReview: payload
    });

    if (this.width$.value === 0) {
      this.initDefaultWidth();
    }

    this.expandReviewToFractionOfRoot(0.6);
  }

  private resolveTaskTabsActiveTabId(tabs: TaskTabsPreviewItem[], preferredTabId?: string): string {
    if (tabs.length === 0) return '';

    // 优先保持指定的 tab
    if (preferredTabId && tabs.some((tab) => tab.id === preferredTabId)) {
      return preferredTabId;
    }

    // 兜底：选最后一个 tab（最新加入的）
    return tabs[tabs.length - 1].id;
  }

  private revokeObjectUrl(): void {
    if (this.objectUrlToRevoke) {
      URL.revokeObjectURL(this.objectUrlToRevoke);
      this.objectUrlToRevoke = null;
    }
  }

  setWidth(width: number): void {
    if (typeof window === 'undefined') {
      this.width$.next(width);
      return;
    }

    this.width$.next(this.clampWidth(width));
  }

  /**
   * 自动展开 Review 时：收起左侧 sidebar，并把预览区宽度设为根容器（.agno-agent-root）宽度的指定比例，
   * 实际像素会经 {@link clampWidth} 限制在可用区域内。
   * 手机端固定为视口 90%（遮罩抽屉）。
   */
  expandReviewToFractionOfRoot(fraction = 0.7): void {
    if (typeof window === 'undefined') {
      return;
    }
    this.layoutService.setSidebarCollapsed(true);

    const apply = (): void => {
      const isMobile = this.isMobileViewport();
      const root = document.querySelector('.agno-agent-root') as HTMLElement | null;
      const rootW = isMobile
        ? window.innerWidth
        : (root?.clientWidth || window.innerWidth);
      const target = Math.floor(rootW * (isMobile ? MOBILE_PREVIEW_FRACTION : fraction));
      this.ensureWidthInitialized();
      this.setWidth(target);
    };

    // 等一轮变更检测 + 布局，再算宽度（侧栏 collapsed 后可用宽度用常量 56，不依赖动画中的 offsetWidth）
    requestAnimationFrame(() => requestAnimationFrame(apply));
  }

  /** 手机端打开预览时统一拉到 90% 抽屉宽度 */
  ensureMobileDrawerWidth(): void {
    if (!this.isMobileViewport()) {
      return;
    }
    this.setWidth(Math.floor(window.innerWidth * MOBILE_PREVIEW_FRACTION));
  }

  private detectFileType(file: ChatMessageFile): 'image' | 'video' | 'document' | 'text' | 'other' {
    const type = (file.type || '').toLowerCase();
    const name = (file.name || '').toLowerCase();

    if (type.startsWith('image/') || /\.(jpg|jpeg|png|gif|webp|svg|bmp|ico)$/i.test(name)) {
      return 'image';
    }

    if (type.startsWith('video/') || /\.(mp4|webm|ogg|mov|avi|wmv|flv)$/i.test(name)) {
      return 'video';
    }

    // csv/tsv 仍走文本预览；其余 Office/PDF/压缩包走 File Viewer
    if (
      (type.startsWith('text/') || /\.(txt|log|md|json|xml|yml|yaml|csv|tsv|ini|cfg|conf)$/i.test(name)) &&
      !/\.(pdf|docx?|xlsx?|pptx?|zip|rar|7z)$/i.test(name)
    ) {
      return 'text';
    }

    if (type.startsWith('application/pdf') || isFileViewerPreviewable(file.name)) {
      return 'document';
    }

    return 'other';
  }
}

