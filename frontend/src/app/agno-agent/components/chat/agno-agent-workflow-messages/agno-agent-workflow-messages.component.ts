import {
  AfterViewChecked,
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  ElementRef,
  EventEmitter,
  HostListener,
  Input,
  OnChanges,
  OnDestroy,
  Output,
  QueryList,
  SimpleChanges,
  TemplateRef,
  ViewChild,
  ViewChildren,
} from '@angular/core';
import { Router } from '@angular/router';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { MultiAgentService } from '../../../../services/chat/multiAgentService';
import { UserRoleService } from '../../../../services/core/userRole.service';
import {
  AgentChatStateService,
  ChatMessage,
  SessionRunSkillRef,
  SessionRunWorkerRef,
} from '../../../../services/chat/agent-chat-state.service';
import type { ChatMessageFile } from '@domain/chat-file';
import {
  ParsedMessagePrefix,
  ParsedSkillPrefix,
  parseMessagePrefix,
  parseSkillPrefix,
  SkillPrefixSkill,
} from '../../../../services/chat/skill-prefix.util';
import { DigitalWorkerStateService } from '../../../../services/digital-worker/digital-worker-state.service';
import { ResourcePreviewService, TaskTabsPreview } from '../../../../services/preview/resource-preview.service';
import { isAppFeatureEnabled } from '@config/app.config.helpers';
import { TaskDashboardService } from '../../../../services/task-dashboard/task-dashboard.service';
import { displayUserInputForMessage } from '../../../utils/feedback-user-input.util';
import {
  PrePlanStepEntry,
  WorkflowDownloadFile,
  WorkflowPlanTaskCard,
  WorkflowRunMetrics,
  WorkflowStepRenderContent,
  WorkflowStepTaskBundle,
  WorkflowTaskTabItem,
  WorkflowStepViewModel,
  WorkflowTimelineMessage,
  WorkflowToolCallItem,
  WorkflowMainAgentReplySegment,
  WorkflowMainAgentSteerBlock,
} from '@domain/workflow';
import { buildFlowchartColumns, FlowchartColumn, FlowchartHitlQuestionView, FlowchartLaneNode } from './flowchart-hitl-layout';
import { enhanceMarkdownCodeBlocks } from '../../../utils/enhance-markdown-code-blocks.util';
import { stabilizeStreamingMarkdown } from '../../../utils/streaming-markdown.util';
import { resolveWorkflowReplyContent, hasDisplayableMainAgentReply } from '../../../utils/workflow-timeline.util';
import { MermaidAPI } from 'ngx-markdown';

type MainAgentReplySegmentViewModel =
  | { type: 'run_content'; text: string; displayText: string }
  | {
      type: 'reasoning';
      text: string;
      displayText: string;
      /** 稳定键：用于手动展开状态 */
      segmentKey: string;
      /** 该 reasoning 窗口仍在流式写入（末段且 timeline running） */
      streaming: boolean;
      /** 是否显示内容窗口（流式强制 true；结束后默认 false，可手动切换） */
      expanded: boolean;
    }
  | { type: 'steer'; steer: WorkflowMainAgentSteerBlock }
  | { type: 'hitl'; hitlId: string }
  | { type: 'checkpoint'; checkpointKey: string };

interface WorkflowMessageViewModel {
  key: string;
  message: ChatMessage;
  files: ChatMessageFile[];
  userSkillPrefix: ParsedSkillPrefix | null;
  userMessagePrefix: ParsedMessagePrefix | null;
  /** 去重后用于渲染的 @worker chip 列表（已排除 content 前缀里同名 worker） */
  visibleRunWorkers: SessionRunWorkerRef[];
  isWorkflowMessage: boolean;
  /** 知识库审核消息 */
  isKnowledgeReview: boolean;
  formattedTimestamp: string;
  formattedTimestampFull: string;
  /** 轮次结束时间：timeline.updatedAt = 该 run 最后一条（含向前追溯）带 created_at 的历史事件 / 直播最新 WS 事件时间 */
  formattedRoundEndTime: string;
  formattedRoundEndTimeFull: string;
  /**
   * 任务理解 step 下方详情是否收起。
   * 当轮 running 时强制展开；结束后默认收起，用户可手动展开。
   */
  orchestrateDetailCollapsed: boolean;
  shouldShowFinalContent: boolean;
  /** main-agent 结果区有序片段（含预计算 markdown） */
  mainAgentReplySegments: MainAgentReplySegmentViewModel[];
  /** 无片段时回退展示的 workflow 正文（预计算 markdown） */
  workflowFinalFlatContent: string;
  shouldShowLoading: boolean;
  shouldShowFallbackLoading: boolean;
  /** 本轮会话是否结束（workflow completed/error，或非 workflow 消息已完成流式） */
  isRoundCompleted: boolean;
  /** Loop 模式：PlanUpdated 前的顶层 step 事件列表（用于任务理解 thinking panel） */
  prePlanSteps: PrePlanStepEntry[];
  /** Loop 模式：是否已收到 PlanUpdated */
  hasPlanUpdated: boolean;
  /** Loop 模式：是否应隐藏任务理解（简单问答，workflow 完成但无 PlanUpdated） */
  hideOrchestrateForSimpleQA: boolean;
  /**
   * 是否隐藏编排 Agent ToolCall。
   * 简单问答也保留 toolcall，恒为 false；字段保留以免模板/view 结构大改。
   */
  hideMainAgentToolCalls: boolean;
  /** 该轮次 workflow run 的 token 消耗统计 */
  runMetrics?: WorkflowRunMetrics;
  /** 平台状态：timeout 表示该 run 超时关闭（显示继续/终止按钮） */
  isTimeoutRun: boolean;
  /** 该轮次 runId */
  runId: string;
  /** intermediate content 折叠状态 */
  intermediateContentCollapsed: boolean;
  /** 该 timeline 是否附带 intermediate content */
  hasIntermediateContent: boolean;
  /** 本轮 hitlItems 按 id 索引（供 segment 流内联渲染 HITL 面板时 O(1) 查找） */
  hitlItemById: Record<string, import('@domain/workflow').WorkflowHitlItem>;
  /** 本轮 checkpointItems 按 checkpointKey 索引（供 segment 流内联渲染 checkpoint 卡片时 O(1) 查找） */
  checkpointItemById: Record<string, import('@domain/workflow').WorkflowCheckpointItem>;
  /** 是否存在正文类 segment（run_content/steer）；用于决定 flat 兜底是否渲染（仅有 hitl 时仍需 flat 显示 WorkflowCompleted 内容） */
  hasReplyTextSegment: boolean;
}

@Component({
  selector: 'app-agno-agent-workflow-messages',
  templateUrl: './agno-agent-workflow-messages.component.html',
  styleUrls: ['./agno-agent-workflow-messages.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush
})
export class AgnoAgentWorkflowMessagesComponent implements OnChanges, AfterViewChecked, OnDestroy {
  @Input() messages: ChatMessage[] = [];
  @Input() isStreaming = false;
  /**
   * 只读快照模式（007-embed-conversation-view）：内嵌页复用时置 true，
   * 向下透传 checkpoint 卡片隐藏续跑入口，杜绝服务端副作用（FR-005 / SC-006）。
   */
  @Input() readonly = false;

  messageViewModels: WorkflowMessageViewModel[] = [];
  sortedPlanTaskCardsByStepId: Record<string, WorkflowPlanTaskCard[]> = {};

  /** plan 卡片索引 key：必须带 runId，避免多轮 workflow 复用相同 stepId 时互相覆盖 */
  private planCardsLookupKey(runId: string | undefined, stepId: string | undefined): string {
    return `${runId ?? ''}::${stepId ?? ''}`;
  }

  /** 模板/逻辑统一取某 run 下某 step 的 plan 卡片 */
  getPlanTaskCards(runId: string | undefined, stepId: string | undefined): WorkflowPlanTaskCard[] {
    return this.sortedPlanTaskCardsByStepId[this.planCardsLookupKey(runId, stepId)] ?? [];
  }
  /** 当前展开运行指标面板的 messageKey */
  expandedMetricsKey: string | null = null;

  /** plan 卡片气泡弹窗当前展示的 toolCalls */
  planCardPopoverCalls: WorkflowToolCallItem[] = [];
  /** ToolCall 详情窗口收起记录：{ [timelineRunId]: true } */
  mainAgentToolCallManuallyCollapsed: Record<string, boolean> = {};

  /** 流式 rAF 节流：存 RAF id 以便销毁时取消 */
  private pendingHeavyUpdateRafId: number | null = null;

  /** 上一次构建的 viewModel 缓存，按 messageKey 索引；用于复用未变化消息的 viewModel，避免 OnPush 下游全量 CD */
  private viewModelCache = new Map<string, WorkflowMessageViewModel>();

  /** plan 自动切换已处理的 tab id 集合，避免每次内容更新都重复切换（只在新 tab 首次出现时切换一次） */
  private autoSwitchedCrossPlanTabIds = new Set<string>();

  readonly agentTitle = 'Multi Agent';
  private readonly timestampFormatter = new Intl.DateTimeFormat('zh-CN', {
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
  });
  private readonly timestampTooltipFormatter = new Intl.DateTimeFormat('zh-CN', {
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  });

  /** 聊天区 Mermaid 主题与布局，与浅色对话背景协调 */
  readonly chatMermaidOptions: MermaidAPI.Config = {
    theme: MermaidAPI.Theme.Default,
    securityLevel: MermaidAPI.SecurityLevel.Strict,
    flowchart: {
      useMaxWidth: true,
      htmlLabels: true,
    },
    sequence: { useMaxWidth: true },
  };
  private readonly hiddenTaskBundleSteps = new Set(['orchestrate']);
  private processedFilesByMessageKey: Record<string, ChatMessageFile[]> = {};

  /** 工作区跨组确认弹窗模板 */
  @ViewChild('switchGroupConfirmTpl') switchGroupConfirmTpl!: TemplateRef<void>;
  private userSkillPrefixByMessageKey: Record<string, ParsedSkillPrefix> = {};
  private userSkillPrefixSourceByMessageKey: Record<string, string> = {};
  private userSkillPrefixSkillsSignature = '';
  private userMessagePrefixByMessageKey: Record<string, ParsedMessagePrefix> = {};
  private userMessagePrefixSourceByMessageKey: Record<string, string> = {};
  private userMessagePrefixWorkersSignature = '';
  /** 任务理解详情手动展开（仅当轮结束后生效；running 时强制展开） */
  private readonly orchestrateDetailExpandedByMessageKey: Record<string, boolean> = {};
  /** reasoning 分段手动展开（流式中不生效；结束后默认收起） */
  private readonly reasoningManualExpandedByKey: Record<string, boolean> = {};
  /** 上一帧是否 running，用于检测「结束」瞬间并强制收起 */
  private readonly orchestrateDetailWasRunningByMessageKey: Record<string, boolean> = {};
  private readonly intermediateContentExpandedByMessageKey: Record<string, boolean> = {};
  private readonly autoOpenedRunningTaskKeys = new Set<string>();
  /** 用户消息展开状态，key 为 message 唯一标识 */
  private readonly userMessageExpandedSet = new Set<string>();
  /** 用户消息是否超出 5 行的缓存，key 为 message 唯一标识 */
  private readonly userMessageOverflowSet = new Set<string>();
  private userMessageOverflowChecked = false;
  /** 任务理解 goal 展开状态，key 为 stepId */
  private readonly goalExpandedSet = new Set<string>();
  /** 任务理解 goal 是否超出 5 行，key 为 stepId */
  private readonly goalOverflowSet = new Set<string>();

  @ViewChildren('reasoningScrollBody')
  private reasoningScrollBodies?: QueryList<ElementRef<HTMLDivElement>>;
  /** reasoning 容器 → MutationObserver：markdown 异步渲染后滚到底 */
  private readonly reasoningScrollObservers = new Map<HTMLElement, MutationObserver>();
  private reasoningScrollRafId: number | null = null;
  @ViewChildren('intermediateContentScrollBody')
  private intermediateContentScrollBodies?: QueryList<ElementRef<HTMLDivElement>>;
  @ViewChildren('userMsgText')
  private userMsgTextRefs?: QueryList<ElementRef<HTMLSpanElement>>;
  @ViewChildren('goalText')
  private goalTextRefs?: QueryList<ElementRef<HTMLDivElement>>;

  /** 用户消息索引列表，供外部 session 导航使用 */
  @Output() userRoundIndicesChange = new EventEmitter<number[]>();

  /** 分享中状态，避免重复点击 */
  private sharingByKey: Record<string, boolean> = {};

  /** 当前会话是否为只读会话（隐藏分享按钮） */
  get isSharedSession(): boolean {
    return this.chatState.isReadonlySession;
  }

  constructor(
    private chatState: AgentChatStateService,
    private dwState: DigitalWorkerStateService,
    private previewService: ResourcePreviewService,
    private router: Router,
    private message: NzMessageService,
    private modal: NzModalService,
    private userRoleService: UserRoleService,
    private hostRef: ElementRef<HTMLElement>,
    private multiAgentService: MultiAgentService,
    private taskDashboardService: TaskDashboardService,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['messages']) {
      // 消息清空意味睢切换了会话，重置跄17 plan 切换状17
      if ((this.messages ?? []).length === 0) {
        this.autoSwitchedCrossPlanTabIds.clear();
        for (const key of Object.keys(this.reasoningManualExpandedByKey)) {
          delete this.reasoningManualExpandedByKey[key];
        }
      }
      this.processMessageFiles();
      this.refreshUserSkillPrefixes();
      this.refreshUserMessagePrefixes();
      this.emitUserRoundIndices();

      if (this.isStreaming) {
        // 流式期间：用 rAF 节流所有重型操作，主线程空出来响应点击事件
        if (this.pendingHeavyUpdateRafId === null) {
          this.pendingHeavyUpdateRafId = requestAnimationFrame(() => {
            this.pendingHeavyUpdateRafId = null;
            this.rebuildTemplateState();
            this.autoOpenRunningTaskTabsPreview();
            this.syncActiveTaskTabsPreview();
            this.cdr.markForCheck();
          });
        }
      } else {
        this.rebuildTemplateState();
        this.autoOpenRunningTaskTabsPreview();
        this.syncActiveTaskTabsPreview();
        this.handleStreamEndAutoCollapseToolCalls();
        this.cdr.markForCheck();
      }
      if (!this.hasRunningWorkflowTimeline()) {
        requestAnimationFrame(() => this.enhanceCodeBlocks());
      }
    }
    if (changes['isStreaming'] && !this.isStreaming) {
      requestAnimationFrame(() => this.enhanceCodeBlocks());
    }
  }

  private hasRunningWorkflowTimeline(): boolean {
    return (this.messages ?? []).some((message) => message.workflowTimeline?.status === 'running');
  }

  ngAfterViewChecked(): void {
    this.syncReasoningScrollObservers();

    // intermediate content 自动滚到底
    const intermediateBodies = this.intermediateContentScrollBodies;
    if (intermediateBodies && intermediateBodies.length > 0) {
      intermediateBodies.forEach((bodyRef) => {
        const el = bodyRef.nativeElement;
        if (el.dataset['autoscroll'] !== '1') return;
        el.scrollTop = el.scrollHeight;
      });
    }

    // 检测用户消息是否超出 5 行（仅在有新消息渲染后执行一次）
    this.checkUserMessageOverflows();
    this.checkGoalOverflows();

    this.ensureEnhanceObserver();
    // 流式期间由 MutationObserver 触发 enhance，避免每轮 CD 扫 DOM 造成代码块高度抖动。
    if (!this.isStreaming) {
      this.enhanceCodeBlocks();
    }
  }

  /** 跟踪 reasoning 容器 DOM 变化（ngx-markdown 异步写 HTML），变化后滚到底 */
  private syncReasoningScrollObservers(): void {
    const live = new Set<HTMLElement>();
    this.reasoningScrollBodies?.forEach((bodyRef) => {
      const el = bodyRef.nativeElement;
      live.add(el);
      if (!this.reasoningScrollObservers.has(el)) {
        const observer = new MutationObserver(() => this.scheduleReasoningScrollToBottom());
        observer.observe(el, { childList: true, subtree: true, characterData: true });
        this.reasoningScrollObservers.set(el, observer);
      }
    });
    for (const [el, observer] of this.reasoningScrollObservers) {
      if (!live.has(el)) {
        observer.disconnect();
        this.reasoningScrollObservers.delete(el);
      }
    }
    this.scrollReasoningBodiesToBottom();
  }

  private scheduleReasoningScrollToBottom(): void {
    if (this.reasoningScrollRafId != null) return;
    this.reasoningScrollRafId = requestAnimationFrame(() => {
      this.reasoningScrollRafId = null;
      this.scrollReasoningBodiesToBottom();
    });
  }

  private scrollReasoningBodiesToBottom(): void {
    this.reasoningScrollBodies?.forEach((bodyRef) => {
      const el = bodyRef.nativeElement;
      if (el.dataset['autoscroll'] !== '1') return;
      el.scrollTop = el.scrollHeight;
    });
  }

  private enhanceObserver?: MutationObserver;
  private enhanceRafId: number | null = null;

  private ensureEnhanceObserver(): void {
    if (this.enhanceObserver) return;
    const root = this.hostRef.nativeElement;

    this.enhanceObserver = new MutationObserver(() => {
      if (this.enhanceRafId != null) return;
      this.enhanceRafId = requestAnimationFrame(() => {
        this.enhanceRafId = null;
        this.enhanceCodeBlocks();
      });
    });

    this.enhanceObserver.observe(root, { childList: true, subtree: true });
  }

  private flowchartHitlTipEl: HTMLDivElement | null = null;
  private flowchartHoverHost: HTMLElement | null = null;
  private flowchartHoverDismiss: ((event: Event) => void) | null = null;

  /** 流程图 HITL 标签悬停：完整题干换行后再显示回答。挂到 body，避免被流程图裁剪。 */
  showFlowchartHitlTip(event: MouseEvent, question: FlowchartHitlQuestionView): void {
    const lines: Array<{ text: string; answer: boolean }> = [{ text: question.label, answer: false }];
    for (const answer of question.answers) lines.push({ text: answer, answer: true });
    this.openFlowchartHoverTip(event, lines);
  }

  /** 子 agent 执行卡片悬停：显示完整名称。 */
  showFlowchartAgentTip(event: MouseEvent, title: string): void {
    const text = title?.trim();
    if (!text) return;
    this.openFlowchartHoverTip(event, [{ text, answer: false }]);
  }

  hideFlowchartHitlTip(): void {
    this.flowchartHoverHost = null;
    if (this.flowchartHitlTipEl) this.flowchartHitlTipEl.style.display = 'none';
  }

  private openFlowchartHoverTip(event: MouseEvent, lines: Array<{ text: string; answer: boolean }>): void {
    const host = event.currentTarget as HTMLElement | null;
    if (!host || lines.length === 0) return;
    this.flowchartHoverHost = host;
    this.bindFlowchartHoverDismiss();
    const tip = this.ensureFlowchartHitlTip();
    tip.replaceChildren();
    for (const line of lines) {
      const row = document.createElement('div');
      row.className = line.answer ? 'workflow-flowchart-hitl-tip__answer' : 'workflow-flowchart-hitl-tip__label';
      row.textContent = line.text;
      tip.appendChild(row);
    }
    tip.style.display = 'block';
    const rect = host.getBoundingClientRect();
    const tipRect = tip.getBoundingClientRect();
    const gap = 8;
    let top = rect.top - tipRect.height - gap;
    if (top < 8) top = rect.bottom + gap;
    let left = rect.left;
    const maxLeft = window.innerWidth - tipRect.width - 8;
    if (left > maxLeft) left = Math.max(8, maxLeft);
    tip.style.top = `${Math.round(top)}px`;
    tip.style.left = `${Math.round(left)}px`;
  }

  private bindFlowchartHoverDismiss(): void {
    if (this.flowchartHoverDismiss) return;
    this.flowchartHoverDismiss = (event: Event) => {
      const host = this.flowchartHoverHost;
      if (!host) return;
      if (event.type === 'scroll') {
        this.hideFlowchartHitlTip();
        return;
      }
      const target = event.target;
      if (!(target instanceof Node) || !host.contains(target)) this.hideFlowchartHitlTip();
    };
    document.addEventListener('mouseover', this.flowchartHoverDismiss, true);
    document.addEventListener('scroll', this.flowchartHoverDismiss, true);
  }

  private ensureFlowchartHitlTip(): HTMLDivElement {
    if (this.flowchartHitlTipEl) return this.flowchartHitlTipEl;
    const tip = document.createElement('div');
    tip.className = 'workflow-flowchart-hitl-tip';
    tip.style.display = 'none';
    document.body.appendChild(tip);
    this.flowchartHitlTipEl = tip;
    return tip;
  }

  ngOnDestroy(): void {
    if (this.flowchartHoverDismiss) {
      document.removeEventListener('mouseover', this.flowchartHoverDismiss, true);
      document.removeEventListener('scroll', this.flowchartHoverDismiss, true);
      this.flowchartHoverDismiss = null;
    }
    this.flowchartHitlTipEl?.remove();
    this.flowchartHitlTipEl = null;
    this.flowchartHoverHost = null;
    if (this.enhanceObserver) {
      this.enhanceObserver.disconnect();
      this.enhanceObserver = undefined;
    }
    if (this.enhanceRafId != null) {
      cancelAnimationFrame(this.enhanceRafId);
      this.enhanceRafId = null;
    }
    for (const observer of this.reasoningScrollObservers.values()) {
      observer.disconnect();
    }
    this.reasoningScrollObservers.clear();
    if (this.reasoningScrollRafId != null) {
      cancelAnimationFrame(this.reasoningScrollRafId);
      this.reasoningScrollRafId = null;
    }
    // 清理全屏状态
    if (this.flowchartFullscreen) {
      this.setFlowchartFullscreenOpen(false);
      this.flowchartFullscreen = null;
    }
    // 取消 pending rAF
    if (this.pendingHeavyUpdateRafId !== null) {
      cancelAnimationFrame(this.pendingHeavyUpdateRafId);
      this.pendingHeavyUpdateRafId = null;
    }
  }

  enhanceCodeBlocks(): void {
    const root = this.hostRef.nativeElement;

    // 优先处理 workspace-files 代码块
    this.enhanceWorkspaceFilesBlocks(root);

    enhanceMarkdownCodeBlocks({
      root,
      preSelector:
        '.workflow-step__markdown pre, .workflow-final-content pre, .workflow-fallback pre, pre.workflow-step__raw',
      codeSelector: '.workflow-step__markdown code, .workflow-final-content code, .workflow-fallback code',
      isStreamCollapsedScope: (el) => this.isMarkdownCodeBlockStreamScope(el),
    });
  }

  /**
   * 流式进行中：不包折叠块（仅 data-enhanced=stream + 灰色 pre 样式）；结束后 enhance 为深色可折叠块。
   */
  private isMarkdownCodeBlockStreamScope(el: HTMLElement): boolean {
    if (el.closest('.workflow-fallback')) {
      return this.isStreaming;
    }
    const agentBlock = el.closest('.workflow-agent-block');
    if (!agentBlock) {
      return false;
    }
    return agentBlock.querySelector('.workflow-status.workflow-status--running') != null;
  }

  /**
   * 检测并增强 workspace-files 代码块：将 JSON 文件列表替换为可点击的文件卡片列表。
   * 流式输出期间，fence 未闭合或 JSON 不完整时跳过，等待下次 MutationObserver 触发重试。
   *
   * ngx-markdown / marked 可能不识别 "workspace-files" 语言标识符，
   * 将其作为文本第一行输出：<pre><code>workspace-files\n[...]\n</code></pre>
   * 同时也兼容标准 class="language-workspace-files" 格式。
   */
  private enhanceWorkspaceFilesBlocks(root: HTMLElement): void {
    const MARKER = 'workspace-files';

    // 兼容两种 DOM 格式
    // 格式1：<pre><code class="language-workspace-files">...</code></pre>
    // 格式2：<pre><code>workspace-files\n[...]\n</code></pre>
    const preNodes = root.querySelectorAll<HTMLElement>(
      '.workflow-step__markdown pre, .workflow-final-content pre, .workflow-fallback pre, pre.workflow-step__raw'
    );

    preNodes.forEach((pre) => {
      if (pre.dataset['workspaceFilesEnhanced'] === '1') return;

      const code = pre.querySelector('code');
      if (!code) return;

      const hasClass = code.classList.contains('language-workspace-files');
      const text = code.textContent ?? '';
      const startsWithMarker = text.trimStart().startsWith(MARKER + '\n') || text.trimStart().startsWith(MARKER + '\r\n');

      if (!hasClass && !startsWithMarker) return;

      // 提取 JSON 部分
      let jsonText = hasClass ? text.trim() : text.trimStart().slice(MARKER.length).trim();

      // JSON 不完整时跳过，等待下次重试
      let files: Array<{ filepath: string; source?: string }>;
      try {
        files = JSON.parse(jsonText);
        if (!Array.isArray(files)) return;
      } catch {
        return;
      }

      // 标记为已增强
      pre.dataset['workspaceFilesEnhanced'] = '1';

      // 构建文件列表 DOM
      const fileList = document.createElement('div');
      fileList.className = 'workspace-files-list';

      files.forEach((file) => {
        const item = this.createWorkspaceFileItem(file);
        fileList.appendChild(item);
      });

      // 替换 pre 元素
      pre.parentNode?.insertBefore(fileList, pre);
      pre.remove();
    });
  }

  /**
   * 创建单个文件卡片 DOM
   */
  private createWorkspaceFileItem(file: { filepath: string; source?: string; type?: string }): HTMLElement {
    const isDir = file.type === 'dir';

    const item = document.createElement('div');
    item.className = 'workspace-file-item';

    // 文件/目录图标（emoji，与工作区目录面板一致）
    const icon = document.createElement('span');
    icon.className = 'workspace-file-icon workspace-file-icon--emoji';
    icon.textContent = isDir ? '📁' : '📄';
    icon.setAttribute('aria-hidden', 'true');
    item.appendChild(icon);

    // 文件路径
    const pathSpan = document.createElement('span');
    pathSpan.className = 'workspace-file-path';
    pathSpan.textContent = file.filepath;
    pathSpan.title = file.filepath;
    item.appendChild(pathSpan);

    // 目录标识徽章
    const badge = document.createElement('span');
    badge.className = 'workspace-file-badge';
    if (file.source === 'workspace_personal') {
      badge.textContent = '个人';
      badge.classList.add('workspace-file-badge--personal');
    } else {
      badge.textContent = '组';
      badge.classList.add('workspace-file-badge--group');
    }
    item.appendChild(badge);

    // 点击事件：定位到工作区目录
    if (isAppFeatureEnabled('knowledgeDirectory')) {
      item.addEventListener('click', () => {
        this.openWorkspaceInDirectory(file);
      });
    } else {
      item.classList.add('workspace-file-item--static');
    }

    return item;
  }

  /**
   * 打开工作区目录窗口并定位到指定路径。
   * 如果 session 所属组与当前组不同，弹窗确认切换。
   */
  private openWorkspaceInDirectory(file: { filepath: string; source?: string; type?: string }): void {
    if (!isAppFeatureEnabled('knowledgeDirectory')) {
      return;
    }
    const sessionGroup = this.chatState.getState().activeSessionGroup;
    if (!sessionGroup) {
      this.message.error('无法获取当前会话所属组信息');
      return;
    }

    const currentGroup = this.userRoleService.getSelectTeam() || '';
    const initialRoot = file.source === 'workspace_personal' ? 'personal' : 'group';

    const doOpen = () => {
      this.previewService.openKnowledgeDirectoryPreview({
        groupName: sessionGroup,
        initialPath: file.filepath,
        initialRoot,
      });
    };

    if (currentGroup === sessionGroup) {
      doOpen();
      return;
    }

    // 跨组：弹窗确认
    this.pendingSwitchGroupName = sessionGroup;
    this.pendingSwitchGroupAction = doOpen;
    const ref: NzModalRef = this.modal.create({
      nzContent: this.switchGroupConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.pendingSwitchModalRef = ref;
  }

  /** 跨组弹窗：待切换的组名 */
  pendingSwitchGroupName = '';
  private pendingSwitchGroupAction: (() => void) | null = null;
  private pendingSwitchModalRef: NzModalRef | null = null;

  confirmSwitchGroup(): void {
    const groupName = this.pendingSwitchGroupName;
    const action = this.pendingSwitchGroupAction;
    this.pendingSwitchModalRef?.close();
    this.pendingSwitchModalRef = null;
    this.pendingSwitchGroupAction = null;
    if (groupName) {
      this.userRoleService.changeSelectTeam(groupName);
    }
    action?.();
  }

  cancelSwitchGroup(): void {
    this.pendingSwitchModalRef?.close();
    this.pendingSwitchModalRef = null;
    this.pendingSwitchGroupAction = null;
  }

  isWorkflowMessage(message: ChatMessage): boolean {
    return message.messageType === 'workflow' && !!message.workflowTimeline;
  }

  /** ATX 标题空格标准化（不补全围栏结束符） */
  mdForStream(text: string | null | undefined): string {
    return stabilizeStreamingMarkdown(typeof text === 'string' ? text : '');
  }

  /** 获取消息中手动调用的 skill 数量（排除默认挂载的） */
  getManualRunSkillsCount(message: ChatMessage): number {
    return (message.runSkills ?? []).filter((s) => !s.defaultMount).length;
  }

  /** 历史 runSkills 气泡文案：优先 skillName，其次与当前可用 skill 匹配，最后 skillId */
  runSkillChipLabel(ref: SessionRunSkillRef): string {
    const name = (ref.skillName ?? '').trim();
    if (name) {
      return name;
    }
    const id = (ref.skillId ?? '').trim();
    const match = (this.chatState.getState().availableSkills ?? []).find((s) => s.skillId === id);
    return (match?.skillName ?? match?.displayName ?? id).trim() || id || 'skill';
  }

  /** 历史 runWorkers 气泡文案：优先 displayName，其次 name */
  runWorkerChipLabel(ref: SessionRunWorkerRef): string {
    return (ref.displayName ?? '').trim() || (ref.name ?? '').trim() || 'worker';
  }

  /**
   * 去重后的 runWorkers —— 排除已在 content 前缀里以 @token 形式高亮渲染的 worker，
   * 避免流式阶段（content 含 @xxx 且 runWorkers 已回填）同一个 worker 渲染两遍。
   */
  getVisibleRunWorkers(message: ChatMessage, parsed: ParsedMessagePrefix | null): SessionRunWorkerRef[] {
    const list = message.runWorkers ?? [];
    if (list.length === 0) return list;
    if (!parsed || parsed.tokens.length === 0) return list;
    const rendered = new Set(parsed.tokens.filter((t) => t.type === 'worker' && t.valid).map((t) => t.name));
    if (rendered.size === 0) return list;
    return list.filter((w) => {
      const label = this.runWorkerChipLabel(w);
      return !rendered.has(label) && !rendered.has(w.name);
    });
  }

  /** 模板调用：O(1) 读取缓存，避免高频解析卡顿 */
  getUserSkillPrefix(message: ChatMessage): ParsedSkillPrefix {
    const key = this.getMessageKey(message);
    const content = displayUserInputForMessage(message);
    const cachedSource = this.userSkillPrefixSourceByMessageKey[key];
    const cached = this.userSkillPrefixByMessageKey[key];
    if (cached && cachedSource === content) {
      return cached;
    }

    const availableSkills: SkillPrefixSkill[] = (this.chatState.getState().availableSkills ?? []).map((s) => ({
      skillId: s.skillId,
      skillName: s.skillName,
    }));
    const parsed = parseSkillPrefix(content, availableSkills);
    this.userSkillPrefixByMessageKey[key] = parsed;
    this.userSkillPrefixSourceByMessageKey[key] = content;
    return parsed;
  }

  private refreshUserSkillPrefixes(): void {
    const availableSkills = this.chatState.getState().availableSkills ?? [];
    const signature = availableSkills.map((s) => `${s.skillId}:${s.skillName}`).join('|');
    if (signature !== this.userSkillPrefixSkillsSignature) {
      this.userSkillPrefixSkillsSignature = signature;
      this.userSkillPrefixByMessageKey = {};
      this.userSkillPrefixSourceByMessageKey = {};
    }

    const nextKeys = new Set<string>();
    for (const message of this.messages ?? []) {
      if (message.role !== 'user') continue;
      if (!message.content && !this.getManualRunSkillsCount(message)) continue;
      const key = this.getMessageKey(message);
      nextKeys.add(key);
      if (message.content) {
        this.getUserSkillPrefix(message);
      }
    }

    // 清理不再存在的消息缓存，避免会话切换/长列表无限增长
    for (const key of Object.keys(this.userSkillPrefixByMessageKey)) {
      if (nextKeys.has(key)) continue;
      delete this.userSkillPrefixByMessageKey[key];
      delete this.userSkillPrefixSourceByMessageKey[key];
    }
  }

  /** 模板调用：O(1) 读取联合前缀缓存（/skill + @worker） */
  getUserMessagePrefix(message: ChatMessage): ParsedMessagePrefix {
    const key = this.getMessageKey(message);
    // feedback-analyst 报障 run：UI 不展示「快照文件名xxx」
    const content = displayUserInputForMessage(message);
    const teamTitles = (message.runWorkers ?? []).filter((ref) => ref.teamId).map((ref) => this.runWorkerChipLabel(ref));
    const source = JSON.stringify([content, teamTitles]);
    const cachedSource = this.userMessagePrefixSourceByMessageKey[key];
    const cached = this.userMessagePrefixByMessageKey[key];
    if (cached && cachedSource === source) {
      return cached;
    }

    const availableSkills: SkillPrefixSkill[] = (this.chatState.getState().availableSkills ?? []).map((s) => ({
      skillId: s.skillId,
      skillName: s.skillName,
    }));
    // 使用"只增不减"的已知 worker 白名单（含 localStorage 持久化），
    // 保证刷新后、会话被 clear() 后历史气泡里的 @worker chip 仍能命中高亮。
    const workerNames = [...(this.dwState.knownDisplayNamesSnapshot ?? []), ...teamTitles];
    const parsed = parseMessagePrefix(content, availableSkills, workerNames);
    this.userMessagePrefixByMessageKey[key] = parsed;
    this.userMessagePrefixSourceByMessageKey[key] = source;
    return parsed;
  }

  private refreshUserMessagePrefixes(): void {
    const workerNames = Array.from(this.dwState.knownDisplayNamesSnapshot ?? []);
    const signature = workerNames.sort().join('|');
    if (signature !== this.userMessagePrefixWorkersSignature) {
      this.userMessagePrefixWorkersSignature = signature;
      this.userMessagePrefixByMessageKey = {};
      this.userMessagePrefixSourceByMessageKey = {};
    }

    const nextKeys = new Set<string>();
    for (const message of this.messages ?? []) {
      if (message.role !== 'user') continue;
      if (!message.content && !this.getManualRunSkillsCount(message)) continue;
      const key = this.getMessageKey(message);
      nextKeys.add(key);
      if (message.content) {
        this.getUserMessagePrefix(message);
      }
    }

    for (const key of Object.keys(this.userMessagePrefixByMessageKey)) {
      if (nextKeys.has(key)) continue;
      delete this.userMessagePrefixByMessageKey[key];
      delete this.userMessagePrefixSourceByMessageKey[key];
    }
  }

  getVisibleTaskBundle(step: WorkflowStepViewModel): WorkflowStepTaskBundle | null {
    if (this.hiddenTaskBundleSteps.has(step.stepName)) {
      return null;
    }

    const bundle = step.taskBundle;
    if (!bundle || bundle.totalCount <= 0) {
      return null;
    }

    return bundle;
  }

  openPlanTaskBundle(runId: string, step: WorkflowStepViewModel, card: WorkflowPlanTaskCard): void {
    this.openTaskTabsPreviewWithLayoutIfWasClosed(this.toTaskTabsPreview(runId, step, card));
    this.previewService.markUserManuallySelected();
  }

  /** 点击 plan 卡片中的子任务 tag，打开 review 详情并定位到该 tab */
  onPlanTabClick(runId: string, step: WorkflowStepViewModel, card: WorkflowPlanTaskCard, tab: WorkflowTaskTabItem): void {
    this.openTaskTabsPreviewWithLayoutIfWasClosed(this.toTaskTabsPreview(runId, step, card, tab.tabId));
    this.previewService.markUserManuallySelected();
  }

  /** plan 卡片 pipeline 横向滚动（鼠标滚轮转为水平滚动） */
  onPlanPipelineWheel(event: WheelEvent): void {
    const el = event.currentTarget as HTMLElement;
    if (el.scrollWidth > el.clientWidth) {
      event.preventDefault();
      el.scrollLeft += event.deltaY;
    }
  }

  openTaskBundle(runId: string, step: WorkflowStepViewModel, bundle: WorkflowStepTaskBundle): void {
    this.openTaskTabsPreviewWithLayoutIfWasClosed(this.toTaskTabsPreview(runId, step, bundle));
    this.previewService.markUserManuallySelected();
  }

  getStepIconType(step: WorkflowStepViewModel): string {
    if ((step.planTaskCards ?? []).length > 0) return 'rocket';
    if (step.stepName === 'orchestrate') return 'bulb';
    if (step.stepName === 'flatten_plan') return 'unordered-list';
    if (step.stepName === 'execute_plan') return 'rocket';
    if (step.stepName === 'format_result') return 'file-done';
    return 'appstore';
  }

  /** 步骤图标语义色修饰类后缀（与 workflow-step__icon--* 对应） */
  getStepIconColorKey(step: WorkflowStepViewModel): string {
    if ((step.planTaskCards ?? []).length > 0) return 'execute_cards';
    if (step.stepName === 'orchestrate') return 'orchestrate';
    if (step.stepName === 'flatten_plan') return 'flatten_plan';
    if (step.stepName === 'execute_plan') return 'execute_plan';
    if (step.stepName === 'format_result') return 'format_result';
    return 'default';
  }

  private shouldShowFinalContent(message: ChatMessage): boolean {
    const timeline = message.workflowTimeline;
    if (this.isWorkflowMessage(message) && timeline) {
      if (!hasDisplayableMainAgentReply(timeline) && !message.content) {
        return false;
      }
    } else if (!message.content) {
      return false;
    }
    if (!this.isWorkflowMessage(message) || !timeline) return true;

    const finalStep = this.findFinalResultStep(timeline);
    if (!finalStep || !finalStep.renderContent) return true;

    if (finalStep.renderContent.type !== 'format_result') return true;

    const stepText = this.normalizeComparableContent(finalStep.renderContent.text ?? '');
    const messageText = this.normalizeComparableContent(resolveWorkflowReplyContent(timeline) || message.content);
    if (!stepText) return true;
    return stepText !== messageText;
  }

  private normalizeComparableContent(content: string): string {
    const trimmed = content.trim();
    const fencedJsonMatch = trimmed.match(/^```(?:json)?\r?\n([\s\S]*?)\r?\n```$/);
    return fencedJsonMatch ? fencedJsonMatch[1].trim() : trimmed;
  }

  private findFinalResultStep(timeline: WorkflowTimelineMessage): WorkflowStepViewModel | undefined {
    return [...timeline.steps].sort((a, b) => b.stepIndex - a.stepIndex).find((step) => step.stepName === 'format_result');
  }

  trackByMessage = (_: number, item: WorkflowMessageViewModel): string => item.key;

  trackByStep = (_: number, step: WorkflowStepViewModel): string => step.stepId;
  trackByToolCallId = (_: number, tc: WorkflowToolCallItem): string => tc.toolCallId;
  trackByMainAgentSegment = (index: number, segment: MainAgentReplySegmentViewModel): string =>
    segment.type === 'steer' ? `steer-${segment.steer.startIndex}-${index}`
    : segment.type === 'hitl' ? `hitl-${segment.hitlId}`
    : segment.type === 'checkpoint' ? `checkpoint-${segment.checkpointKey}`
    : segment.type === 'reasoning' ? segment.segmentKey
    : `run-${index}`;

  private buildMainAgentReplySegmentViews(
    messageKey: string,
    segments: WorkflowMainAgentReplySegment[] | undefined,
    timelineRunning: boolean
  ): MainAgentReplySegmentViewModel[] {
    if (!segments?.length) {
      return [];
    }
    const lastIndex = segments.length - 1;
    return segments.map((segment, index) => {
      if (segment.type === 'run_content') {
        return {
          type: 'run_content',
          text: segment.text,
          displayText: stabilizeStreamingMarkdown(segment.text),
        };
      }
      if (segment.type === 'reasoning') {
        const segmentKey = `${messageKey}::reasoning::${index}`;
        // 末段且仍在跑 → 流式窗口，强制展开并清掉手动态
        const streaming = timelineRunning && index === lastIndex;
        if (streaming) {
          delete this.reasoningManualExpandedByKey[segmentKey];
        }
        const expanded = streaming || this.reasoningManualExpandedByKey[segmentKey] === true;
        return {
          type: 'reasoning',
          text: segment.text,
          displayText: stabilizeStreamingMarkdown(segment.text),
          segmentKey,
          streaming,
          expanded,
        };
      }
      if (segment.type === 'hitl') {
        return { type: 'hitl', hitlId: segment.hitlId };
      }
      if (segment.type === 'checkpoint') {
        return { type: 'checkpoint', checkpointKey: segment.checkpointKey };
      }
      return segment;
    });
  }

  /** 结束后手动展开/收起；流式中保持自动展开，点击无效 */
  toggleReasoningExpanded(segment: MainAgentReplySegmentViewModel): void {
    if (segment.type !== 'reasoning' || segment.streaming) {
      return;
    }
    const next = !segment.expanded;
    this.reasoningManualExpandedByKey[segment.segmentKey] = next;
    segment.expanded = next;
    this.cdr.markForCheck();
  }

  /** 是否存在正文类 segment（run_content/steer）；仅有 hitl/reasoning 时返回 false，使 flat 兜底能显示 WorkflowCompleted 内容 */
  private hasReplyTextSegment(segments: WorkflowMainAgentReplySegment[] | undefined): boolean {
    if (!segments?.length) return false;
    return segments.some((s) => s.type === 'run_content' || s.type === 'steer');
  }

  /** 流式可见片段（正文或 reasoning），用于压制底部 loading 点 */
  private hasStreamingVisibleSegments(segments: WorkflowMainAgentReplySegment[] | undefined): boolean {
    if (!segments?.length) return false;
    return segments.some(
      (s) =>
        (s.type === 'run_content' || s.type === 'reasoning') && typeof s.text === 'string' && s.text.length > 0
    );
  }

  formatMessageTimestamp(timestamp: number): string {
    const date = this.toMessageDate(timestamp);
    if (!date) return '--';
    return this.timestampFormatter.format(date).replace(/\//g, '-');
  }

  formatMessageTimestampFull(timestamp: number): string {
    const date = this.toMessageDate(timestamp);
    if (!date) return '--';
    return this.timestampTooltipFormatter.format(date).replace(/\//g, '-');
  }

  /** 点击下载按钮，通过隐藏 <a> 标签触发浏览器下载 */
  downloadFile(file: WorkflowDownloadFile): void {
    if (!file.url) return;
    const a = document.createElement('a');
    a.href = file.url;
    // 从 name 中提取文件名（可能含路径如 "111/ffmpeg.bat"）
    const fileName = file.name?.split('/').pop() || 'download';
    a.download = fileName;
    a.target = '_blank';
    a.rel = 'noopener noreferrer';
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
  }

  /** 拦截消息中 markdown 渲染的链接点击，新窗口打开 */
  onMessageLinkClick(event: MouseEvent): void {
    const anchor = (event.target as HTMLElement).closest('a');
    if (!anchor) return;
    const href = anchor.getAttribute('href');
    if (!href || href.startsWith('#')) return;
    if (anchor.hasAttribute('download')) return;
    event.preventDefault();
    window.open(href, '_blank', 'noopener,noreferrer');
  }

  /** 格式化文件过期时间戳为可读日期 */
  formatExpiresAt(timestamp: number): string {
    if (!timestamp) return '';
    // 兼容秒级和毫秒级时间戳
    const ms = timestamp > 1e12 ? timestamp : timestamp * 1000;
    const date = new Date(ms);
    if (isNaN(date.getTime())) return '';
    const y = date.getFullYear();
    const m = String(date.getMonth() + 1).padStart(2, '0');
    const d = String(date.getDate()).padStart(2, '0');
    const h = String(date.getHours()).padStart(2, '0');
    const min = String(date.getMinutes()).padStart(2, '0');
    return `${y}-${m}-${d} ${h}:${min}`;
  }

  async copyUserMessageContent(view: WorkflowMessageViewModel): Promise<void> {
    const text = this.buildCopyableUserMessageText(view);
    if (!text) return;

    try {
      if (navigator?.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
      } else {
        this.copyTextWithFallback(text);
      }
      this.message.success('复制成功');
    } catch {
      this.copyTextWithFallback(text);
      this.message.success('复制成功');
    }
  }

  /**
   * 拼装可复制的用户消息原文：与气泡渲染顺序一致 ——
   * 1) `runSkills`（手动调用，跳过 defaultMount）→ `/{skillName}`
   * 2) `visibleRunWorkers`（接口回填、去重 content 已渲染的）→ `@{displayName}`
   * 3) `message.content`（其内部已包含自带的 /skill 与 @worker 前缀 + body）
   * 这两类前缀仅渲染在气泡里、不在 content 内。如果只复制 content，粘贴回输入框
   * 会丢失 skill 和 worker 上下文，使复用历史输入失去意义。
   */
  private buildCopyableUserMessageText(view: WorkflowMessageViewModel): string {
    const message = view.message;
    const chips: string[] = [];
    for (const rs of message.runSkills ?? []) {
      if (rs.defaultMount) continue;
      const name = this.runSkillChipLabel(rs);
      if (name) chips.push(`/${name}`);
    }
    for (const rw of view.visibleRunWorkers ?? []) {
      const name = this.runWorkerChipLabel(rw);
      if (name) chips.push(`@${name}`);
    }
    const content = displayUserInputForMessage(message);
    if (chips.length === 0) return content;
    const prefix = chips.join(' ');
    return content ? `${prefix} ${content}` : prefix;
  }

  formatBundleStatus(bundle: WorkflowStepTaskBundle): string {
    if (bundle.totalCount <= 0) return '等待执行';
    if (bundle.runningCount > 0) return `${bundle.runningCount} 进行中`;
    if (bundle.failedCount > 0) return `${bundle.failedCount} 失败`;
    if (bundle.cancelledCount > 0) return `${bundle.cancelledCount} 已取消`;
    return `${bundle.completedCount} 已完成`;
  }

  trackByPlanTaskCard = (_: number, card: WorkflowPlanTaskCard): string => card.planBindingKey;

  // ==================== 执行流程图 ====================

  /** 流程图折叠状态，key 为 timeline.runId */
  flowchartCollapsed: Record<string, boolean> = {};

  /** 流程图缩放比例，key 为 timeline.runId */
  flowchartZoom: Record<string, number> = {};

  /** 当前全屏的流程图 runId（null 表示无全屏） */
  flowchartFullscreen: string | null = null;

  /** 头像总数 */
  private readonly AVATAR_COUNT = 20;

  /** 执行流程图列：plan 列与按 createdAt 插入的 HITL 列 */
  getFlowchartColumns(timeline: WorkflowTimelineMessage): FlowchartColumn[] {
    return buildFlowchartColumns(this.getFlowchartCards(timeline), timeline.hitlItems);
  }

  trackByFlowchartColumn = (_: number, column: FlowchartColumn): string => column.key;

  trackByFlowchartNode = (_: number, node: FlowchartLaneNode): string => node.key;

  /** 获取 timeline 中 execute_plan 步骤的有序 planTaskCards */
  getFlowchartCards(timeline: WorkflowTimelineMessage): WorkflowPlanTaskCard[] {
    const step = timeline.steps.find((s) => s.stepName === 'execute_plan' || (s.planTaskCards ?? []).length > 0);
    if (!step) return [];
    return this.getPlanTaskCards(timeline.runId, step.stepId);
  }

  /** 获取 execute_plan 步骤（供模板 onPlanTabClick 传参） */
  getExecutePlanStep(timeline: WorkflowTimelineMessage): WorkflowStepViewModel {
    return timeline.steps.find((s) => s.stepName === 'execute_plan' || (s.planTaskCards ?? []).length > 0)!;
  }

  /** 切换流程图折叠状态 */
  toggleFlowchart(runId: string): void {
    this.flowchartCollapsed[runId] = !this.flowchartCollapsed[runId];
  }

  /** 获取流程图当前缩放比例 */
  getFlowchartZoom(runId: string): number {
    return this.flowchartZoom[runId] ?? 1;
  }

  /** 获取流程图缩放百分比（模板展示用） */
  getFlowchartZoomPercent(runId: string): number {
    return Math.round((this.flowchartZoom[runId] ?? 1) * 100);
  }

  /** 缩放流程图 */
  zoomFlowchart(runId: string, delta: number): void {
    const current = this.flowchartZoom[runId] ?? 1;
    const next = Math.min(2, Math.max(0.3, current + delta));
    this.flowchartZoom[runId] = Math.round(next * 100) / 100;
  }

  /** 重置流程图缩放 */
  resetFlowchartZoom(runId: string): void {
    this.flowchartZoom[runId] = 1;
  }

  /** 鼠标滚轮缩放流程图（Ctrl/Cmd + wheel） */
  onFlowchartWheel(event: WheelEvent, runId: string): void {
    if (event.ctrlKey || event.metaKey) {
      event.preventDefault();
      const delta = event.deltaY > 0 ? -0.05 : 0.05;
      this.zoomFlowchart(runId, delta);
    }
  }

  /** 切换全屏。顶栏在另一层叠上下文里，全屏时先让开，避免盖住右上角操作 */
  toggleFlowchartFullscreen(runId: string): void {
    if (this.flowchartFullscreen === runId) {
      this.flowchartFullscreen = null;
      this.setFlowchartFullscreenOpen(false);
    } else {
      this.flowchartFullscreen = runId;
      this.setFlowchartFullscreenOpen(true);
    }
  }

  private setFlowchartFullscreenOpen(open: boolean): void {
    document.body.classList.toggle('workflow-flowchart-fullscreen-open', open);
    document.body.style.overflow = open ? 'hidden' : '';
  }

  /** 基于 agent 名称的稳定头像映射 */
  getAgentAvatar(title: string): string {
    let hash = 0;
    for (let i = 0; i < title.length; i++) {
      hash = ((hash << 5) - hash + title.charCodeAt(i)) | 0;
    }
    const index = (Math.abs(hash) % this.AVATAR_COUNT) + 1;
    return `assets/defaultHeaderIcons/${index}.png`;
  }

  /** 流程图状态文案 */
  getFlowchartStatusLabel(status: string): string {
    switch (status) {
      case 'completed': return '已完成';
      case 'running': return '运行中';
      case 'error': return '失败';
      case 'cancelled': return '已取消';
      default: return status;
    }
  }

  /** 格式化时间戳为 HH:mm:ss */
  formatTimestamp(ts: number): string {
    if (!ts) return '';
    const d = new Date(ts * 1000);
    return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}:${String(d.getSeconds()).padStart(2, '0')}`;
  }

  openHistoryEventDemo(message: ChatMessage): void {
    const sessionId = message.sessionId?.trim();
    const runId = message.runId?.trim();
    if (!sessionId || !runId) return;

    this.router.navigate(['/history-event-demo'], {
      queryParams: {
        session: sessionId,
        run: runId,
      },
    });
  }

  /** 超时 run：继续 / 终止流程 */
  timeoutActionLoadingByRun: Record<string, boolean> = {};
  @ViewChild('terminateConfirmTpl', { static: true }) terminateConfirmTpl!: TemplateRef<unknown>;

  onTimeoutRunAction(view: WorkflowMessageViewModel, action: 'resume' | 'terminate'): void {
    const sessionId = view.message.sessionId ?? this.chatState.getState().sessionId;
    const runId = view.runId;
    if (!sessionId || !runId) return;

    if (action === 'terminate') {
      this.modal
        .create<unknown, 'confirm' | 'cancel' | undefined>({
          nzContent: this.terminateConfirmTpl,
          nzFooter: null,
          nzClosable: true,
          nzCentered: true,
          nzMaskClosable: false,
          nzWidth: 449,
          nzClassName: 'agno-confirm-modal',
        })
        .afterClose
        .subscribe((result) => {
          if (result !== 'confirm') return;
          this.doTimeoutRunAction(sessionId, runId, action);
        });
      return;
    }
    this.doTimeoutRunAction(sessionId, runId, action);
  }

  private doTimeoutRunAction(sessionId: string, runId: string, action: 'resume' | 'terminate'): void {
    this.timeoutActionLoadingByRun = { ...this.timeoutActionLoadingByRun, [runId]: true };
    this.cdr.markForCheck();
    this.taskDashboardService.timeoutAction(sessionId, action).subscribe({
      next: () => {
        this.timeoutActionLoadingByRun = { ...this.timeoutActionLoadingByRun, [runId]: false };
        this.message.success(action === 'resume' ? '已继续流程' : '已终止流程');
        this.chatState.emitReloadSessionHistory(sessionId);
        this.cdr.markForCheck();
      },
      error: (err) => {
        this.timeoutActionLoadingByRun = { ...this.timeoutActionLoadingByRun, [runId]: false };
        const errorMsg = err?.error?.message || err?.message || err?.statusText || '操作失败';
        this.message.error(`${action === 'resume' ? '继续' : '终止'}流程失败: ${errorMsg}`);
        this.cdr.markForCheck();
      },
    });
  }

  /** 复制本轮 agent 回复内容到剪贴板 */
  async copyAgentReply(view: WorkflowMessageViewModel): Promise<void> {
    const content = this.extractAgentReplyContent(view);
    if (!content) {
      this.message.warning('暂无可复制的内容');
      return;
    }
    try {
      if (navigator?.clipboard?.writeText) {
        await navigator.clipboard.writeText(content);
      } else {
        this.copyTextWithFallback(content);
      }
      this.message.success('已复制到剪贴板');
    } catch {
      this.copyTextWithFallback(content);
      this.message.success('已复制到剪贴板');
    }
  }

  /** 分享本轮会话 */
  async shareSession(view: WorkflowMessageViewModel): Promise<void> {
    const sessionId = view.message.sessionId ?? this.chatState.getState().sessionId;
    if (!sessionId) {
      this.message.warning('当前无可分享的会话');
      return;
    }
    if (this.sharingByKey[view.key]) return;
    this.sharingByKey = { ...this.sharingByKey, [view.key]: true };
    this.cdr.markForCheck();

    try {
      const res = await this.multiAgentService.getSharedToken(sessionId).toPromise();
      const shareToken = res?.token;
      if (!shareToken) {
        this.message.error('获取分享链接失败');
        return;
      }
      // 生成干净的分享链接：serverhost/?session=xxx&share_token=xxx
      const baseUrl = window.location.href.split('#')[0].split('?')[0];
      const shareParams = new URLSearchParams();
      shareParams.set('session', sessionId);
      shareParams.set('share_token', shareToken);
      const shareUrl = `${baseUrl}?${shareParams.toString()}`;
      try {
        if (navigator?.clipboard?.writeText) {
          await navigator.clipboard.writeText(shareUrl);
        } else {
          this.copyTextWithFallback(shareUrl);
        }
        this.message.success('分享链接已复制到剪贴板');
      } catch {
        this.copyTextWithFallback(shareUrl);
        this.message.success('分享链接已复制到剪贴板');
      }
    } catch (err: any) {
      this.message.error('获取分享链接失败');
    } finally {
      const next = { ...this.sharingByKey };
      delete next[view.key];
      this.sharingByKey = next;
      this.cdr.markForCheck();
    }
  }

  isSharingSession(view: WorkflowMessageViewModel): boolean {
    return !!this.sharingByKey[view.key];
  }

  /** 切换运行指标面板的展开状态 */
  toggleRunMetrics(key: string): void {
    this.expandedMetricsKey = this.expandedMetricsKey === key ? null : key;
  }

  formatCost(cost: number | undefined): string {
    if (cost === undefined || cost === null) return '';
    const str = String(cost);
    const dotIndex = str.indexOf('.');
    return dotIndex > -1 && str.length - dotIndex - 1 > 5 ? cost.toFixed(5) : str;
  }

  /** 点击任意处收起运行指标面板（面板和触发按钮除外） */
  @HostListener('document:click', ['$event'])
  onDocumentClick(event: MouseEvent): void {
    if (!this.expandedMetricsKey) return;
    const target = event.target as HTMLElement;
    if (!target.closest('.workflow-round-actions__metrics-wrap')) {
      this.expandedMetricsKey = null;
      this.cdr.markForCheck();
    }
  }

  /** 从 agent 消息中提取最终回复内容 */
  private extractAgentReplyContent(view: WorkflowMessageViewModel): string {
    // workflow 消息优先取 finalContent / content
    if (view.isWorkflowMessage && view.message.workflowTimeline) {
      return resolveWorkflowReplyContent(view.message.workflowTimeline) || view.message.content || '';
    }
    return view.message.content ?? '';
  }

  /** 发射用户消息索引列表 */
  private emitUserRoundIndices(): void {
    const indices: number[] = [];
    (this.messages ?? []).forEach((msg, idx) => {
      if (msg.role === 'user') indices.push(idx);
    });
    this.userRoundIndicesChange.emit(indices);
  }

  isLastMainAgent(index: number): boolean {
    for (let i = this.messages.length - 1; i >= 0; i--) {
      const item = this.messages[i];
      if (item.role === 'agent' && !item.parentRunId) {
        return i === index;
      }
    }
    return false;
  }

  private shouldShowLoading(message: ChatMessage, index: number): boolean {
    if (!this.isWorkflowMessage(message) || !message.workflowTimeline) return false;
    if (message.workflowTimeline.status !== 'running') return false;
    return this.isLastMainAgent(index);
  }

  private shouldShowFallbackLoading(message: ChatMessage, index: number): boolean {
    if (this.isWorkflowMessage(message) || message.role === 'user' || message.role === 'system') return false;
    if (message.parentRunId) return false;
    if (message.streamingCancelled || message.streamingCompleted || message.streamingError) return false;
    if (message.content) return false;
    return this.isStreaming && this.isLastMainAgent(index);
  }

  isOrchestrateDetailExpanded(message: ChatMessage): boolean {
    return this.orchestrateDetailExpandedByMessageKey[this.getMessageKey(message)] === true;
  }

  toggleOrchestrateDetailExpanded(message: ChatMessage): void {
    const key = this.getMessageKey(message);
    this.orchestrateDetailExpandedByMessageKey[key] = !this.orchestrateDetailExpandedByMessageKey[key];
    const view = this.messageViewModels.find((item) => item.key === key);
    if (view) {
      view.orchestrateDetailCollapsed = this.shouldCollapseOrchestrateDetail(
        message,
        view.message.workflowTimeline ?? null
      );
    }
    this.cdr.markForCheck();
  }

  /**
   * 任务理解下方详情：当轮 running 展开；结束后默认收起（除非用户手动展开）。
   */
  shouldCollapseOrchestrateDetail(
    message: ChatMessage,
    timeline: WorkflowTimelineMessage | null | undefined
  ): boolean {
    if (!timeline) return true;
    if (timeline.status === 'running') return false;
    return !this.isOrchestrateDetailExpanded(message);
  }

  isIntermediateContentExpanded(message: ChatMessage): boolean {
    return this.intermediateContentExpandedByMessageKey[this.getMessageKey(message)] === true;
  }

  toggleIntermediateContent(message: ChatMessage): void {
    const key = this.getMessageKey(message);
    this.intermediateContentExpandedByMessageKey[key] = !this.isIntermediateContentExpanded(message);
  }

  isVideoFile(type: string, fileName: string): boolean {
    if (type.startsWith('video/')) {
      return true;
    }

    const videoExtensions = ['.mp4', '.webm', '.wmv', '.flv', '.mov', '.qt', '.mpeg', '.mpg', '.3gp', '.3gpp', '.mkv'];
    const lowerFileName = fileName.toLowerCase();
    return videoExtensions.some((ext) => lowerFileName.endsWith(ext));
  }

  getMessageFiles(message: ChatMessage): ChatMessageFile[] {
    return this.processedFilesByMessageKey[this.getMessageKey(message)] ?? message.files ?? [];
  }

  private rebuildTemplateState(): void {
    const nextStepCardsByStepId: Record<string, WorkflowPlanTaskCard[]> = {};
    const nextMessageKeys = new Set<string>();
    const lastMainAgentIndex = this.findLastMainAgentIndex();
    const nextCache = new Map<string, WorkflowMessageViewModel>();

    this.messageViewModels = (this.messages ?? []).map((message, index) => {
      const key = this.getMessageKey(message);
      nextMessageKeys.add(key);

      // 缓存复用：已结束的消息且 message 引用未变 → 直接复用旧 viewModel
      // 这样 OnPush 子组件 input 引用相同，跳过 CD
      const cached = this.viewModelCache.get(key);
      if (cached && cached.message === message && cached.isRoundCompleted) {
        // 仍需要重建 stepCards 索引（这是组件级共享状态）
        const cachedTimeline = cached.isWorkflowMessage ? message.workflowTimeline : null;
        if (cachedTimeline) {
          for (const step of cachedTimeline.steps) {
            nextStepCardsByStepId[this.planCardsLookupKey(cachedTimeline.runId, step.stepId)] =
              this.sortPlanTaskCards(step.planTaskCards ?? []);
          }
        }
        nextCache.set(key, cached);
        return cached;
      }

      const files = this.getMessageFiles(message);
      const userSkillPrefix =
        message.role === 'user' && (message.content || this.getManualRunSkillsCount(message) > 0) ? this.getUserSkillPrefix(message) : null;
      const userMessagePrefix = message.role === 'user' && message.content ? this.getUserMessagePrefix(message) : null;
      const visibleRunWorkers = message.role === 'user' ? this.getVisibleRunWorkers(message, userMessagePrefix) : [];
      const isWorkflowMessage = this.isWorkflowMessage(message);
      const isKnowledgeReview = !!message.knowledgeReview;
      const timeline = isWorkflowMessage ? (message.workflowTimeline ?? null) : null;

      if (timeline) {
        for (const step of timeline.steps) {
          nextStepCardsByStepId[this.planCardsLookupKey(timeline.runId, step.stepId)] =
            this.sortPlanTaskCards(step.planTaskCards ?? []);
        }
      }

      const isTimelineRunning = timeline?.status === 'running';
      if (this.orchestrateDetailWasRunningByMessageKey[key] && !isTimelineRunning) {
        delete this.orchestrateDetailExpandedByMessageKey[key];
      }
      this.orchestrateDetailWasRunningByMessageKey[key] = !!isTimelineRunning;

      // 判断本轮回复是否已结束
      const isRoundCompleted = this.checkRoundCompleted(message, isWorkflowMessage, timeline);
      const mainAgentReplySegments = this.buildMainAgentReplySegmentViews(
        key,
        timeline?.mainAgentReplySegments,
        !!isTimelineRunning
      );

      const vm: WorkflowMessageViewModel = {
        key,
        message,
        files,
        userSkillPrefix,
        userMessagePrefix,
        visibleRunWorkers,
        isWorkflowMessage,
        isKnowledgeReview,
        formattedTimestamp: this.formatMessageTimestamp(message.createdAt),
        formattedTimestampFull: this.formatMessageTimestampFull(message.createdAt),
        formattedRoundEndTime: this.formatMessageTimestamp(timeline?.updatedAt ?? message.createdAt),
        formattedRoundEndTimeFull: this.formatMessageTimestampFull(timeline?.updatedAt ?? message.createdAt),
        orchestrateDetailCollapsed: this.shouldCollapseOrchestrateDetail(message, timeline),
        shouldShowFinalContent: this.shouldShowFinalContent(message),
        mainAgentReplySegments,
        hasReplyTextSegment: this.hasReplyTextSegment(timeline?.mainAgentReplySegments),
        workflowFinalFlatContent: stabilizeStreamingMarkdown(message.content ?? ''),
        shouldShowLoading:
          this.shouldShowLoading(message, index)
          && !this.hasStreamingVisibleSegments(timeline?.mainAgentReplySegments),
        shouldShowFallbackLoading: this.shouldShowFallbackLoading(message, index),
        isRoundCompleted,
        prePlanSteps: timeline?.prePlanSteps ?? [],
        hasPlanUpdated: timeline?.hasPlanUpdated ?? false,
        hideOrchestrateForSimpleQA: this.shouldHideOrchestrateForSimpleQA(timeline),
        hideMainAgentToolCalls: this.shouldHideMainAgentToolCalls(timeline),
        runMetrics: timeline?.runMetrics,
        isTimeoutRun: timeline?.platformStatus === 'timeout',
        runId: timeline?.runId ?? '',
        intermediateContentCollapsed: !this.isIntermediateContentExpanded(message),
        hasIntermediateContent: !!(timeline?.intermediateContent),
        hitlItemById: this.buildHitlItemById(timeline),
        checkpointItemById: this.buildCheckpointItemById(timeline),
      };
      nextCache.set(key, vm);
      return vm;
    });

    this.viewModelCache = nextCache;
    this.sortedPlanTaskCardsByStepId = nextStepCardsByStepId;

    for (const key of Object.keys(this.orchestrateDetailExpandedByMessageKey)) {
      if (!nextMessageKeys.has(key)) {
        delete this.orchestrateDetailExpandedByMessageKey[key];
      }
    }
    for (const key of Object.keys(this.orchestrateDetailWasRunningByMessageKey)) {
      if (!nextMessageKeys.has(key)) {
        delete this.orchestrateDetailWasRunningByMessageKey[key];
      }
    }
    for (const key of Object.keys(this.intermediateContentExpandedByMessageKey)) {
      if (!nextMessageKeys.has(key)) {
        delete this.intermediateContentExpandedByMessageKey[key];
      }
    }
  }

  /** 将 timeline.hitlItems 按 id 索引，供 segment 流内联渲染 HITL 面板时 O(1) 查找 */
  private buildHitlItemById(
    timeline: import('@domain/workflow').WorkflowTimelineMessage | null | undefined
  ): Record<string, import('@domain/workflow').WorkflowHitlItem> {
    const map: Record<string, import('@domain/workflow').WorkflowHitlItem> = {};
    if (!timeline?.hitlItems?.length) return map;
    for (const item of timeline.hitlItems) {
      map[item.id] = item;
    }
    return map;
  }

  /** 将 timeline.checkpointItems 按 checkpointKey 索引，供 segment 流内联渲染 checkpoint 卡片时 O(1) 查找 */
  private buildCheckpointItemById(
    timeline: import('@domain/workflow').WorkflowTimelineMessage | null | undefined
  ): Record<string, import('@domain/workflow').WorkflowCheckpointItem> {
    const map: Record<string, import('@domain/workflow').WorkflowCheckpointItem> = {};
    if (!timeline?.checkpointItems?.length) return map;
    for (const item of timeline.checkpointItems) {
      map[item.checkpointKey] = item;
    }
    return map;
  }

  /** 检查 agent 消息是否代表一轮会话结束 */
  private checkRoundCompleted(message: ChatMessage, isWorkflow: boolean, timeline: WorkflowTimelineMessage | null): boolean {
    if (message.role === 'user' || message.role === 'system') return false;
    if (message.parentRunId) return false;
    if (isWorkflow && timeline) {
      return timeline.status === 'completed' || timeline.status === 'error' || timeline.status === 'cancelled';
    }
    // 非 workflow：流式结束或有错误
    return !!message.streamingCompleted || !!message.streamingError || !!message.streamingCancelled;
  }

  private findLastMainAgentIndex(): number {
    for (let i = this.messages.length - 1; i >= 0; i--) {
      const item = this.messages[i];
      if (item.role === 'agent' && !item.parentRunId) {
        return i;
      }
    }
    return -1;
  }

  private sortPlanTaskCards(cards: WorkflowPlanTaskCard[]): WorkflowPlanTaskCard[] {
    return cards.slice().sort((a, b) => a.createdAt - b.createdAt);
  }

  private getTaskPlaceholder(status: 'running' | 'completed' | 'error' | 'cancelled'): string {
    if (status === 'running') return '子任务执行中...';
    if (status === 'error') return '子任务执行失败';
    if (status === 'cancelled') return '子任务已取消';
    return '子任务已完成';
  }

  private processMessageFiles(): void {
    const nextProcessedFilesByMessageKey: Record<string, ChatMessageFile[]> = {};

    this.messages.forEach((message) => {
      if (!message.files || message.files.length === 0) {
        return;
      }

      const messageKey = this.getMessageKey(message);
      const existingFiles = this.processedFilesByMessageKey[messageKey];

      // 检查文件是否已经处理过，避免重复处理
      if (existingFiles && this.areFilesEqual(existingFiles, message.files)) {
        nextProcessedFilesByMessageKey[messageKey] = existingFiles;
        return;
      }

      const processedFiles = message.files.map((file) => ({ ...file }));
      nextProcessedFilesByMessageKey[messageKey] = processedFiles;

      message.files.forEach((file, fileIndex) => {
        if (!this.isVideoFile(file.type, file.name) || file.preview || !file.url) {
          return;
        }

        this.extractVideoFrame(file.url).then((preview) => {
          if (!preview) {
            return;
          }

          const currentFiles = this.processedFilesByMessageKey[messageKey];
          if (!currentFiles || !currentFiles[fileIndex]) {
            return;
          }

          const updatedFiles = currentFiles.map((item, index) => (index === fileIndex ? { ...item, preview } : item));

          this.processedFilesByMessageKey = {
            ...this.processedFilesByMessageKey,
            [messageKey]: updatedFiles,
          };
        });
      });
    });

    this.processedFilesByMessageKey = nextProcessedFilesByMessageKey;
  }

  private areFilesEqual(existingFiles: ChatMessageFile[], newFiles: ChatMessageFile[]): boolean {
    if (existingFiles.length !== newFiles.length) {
      return false;
    }
    return existingFiles.every((existing, index) => {
      const newFile = newFiles[index];
      return (
        existing.name === newFile.name && existing.size === newFile.size && existing.type === newFile.type && existing.url === newFile.url
      );
    });
  }

  private extractVideoFrame(videoUrl: string): Promise<string | undefined> {
    return new Promise((resolve) => {
      const video = document.createElement('video');
      const canvas = document.createElement('canvas');
      const context = canvas.getContext('2d');
      let timeoutId: number | null = null;

      const cleanup = () => {
        if (timeoutId !== null) {
          clearTimeout(timeoutId);
        }
        video.src = '';
        video.load();
      };

      if (!context) {
        resolve(undefined);
        return;
      }

      video.preload = 'metadata';
      video.muted = true;
      video.playsInline = true;
      video.crossOrigin = 'anonymous';

      video.onloadedmetadata = () => {
        if (video.videoWidth > 0 && video.videoHeight > 0) {
          video.currentTime = 0.1;
        } else {
          cleanup();
          resolve(undefined);
        }
      };

      video.onseeked = () => {
        try {
          if (video.videoWidth > 0 && video.videoHeight > 0) {
            canvas.width = video.videoWidth;
            canvas.height = video.videoHeight;
            context.drawImage(video, 0, 0, canvas.width, canvas.height);
            const dataUrl = canvas.toDataURL('image/jpeg', 0.8);
            cleanup();
            resolve(dataUrl);
          } else {
            cleanup();
            resolve(undefined);
          }
        } catch {
          cleanup();
          resolve(undefined);
        }
      };

      video.onerror = () => {
        cleanup();
        resolve(undefined);
      };

      timeoutId = window.setTimeout(() => {
        cleanup();
        resolve(undefined);
      }, 5000);

      try {
        video.src = videoUrl;
        video.load();
      } catch {
        cleanup();
        resolve(undefined);
      }
    });
  }

  private getMessageKey(message: ChatMessage): string {
    return `${message.runId ?? 'msg'}-${message.createdAt}-${message.role}`;
  }

  private toMessageDate(timestamp: number): Date | null {
    if (!Number.isFinite(timestamp)) return null;
    const normalized = timestamp > 1e12 ? timestamp : timestamp * 1000;
    const date = new Date(normalized);
    return Number.isNaN(date.getTime()) ? null : date;
  }

  private copyTextWithFallback(text: string): void {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.style.position = 'fixed';
    textarea.style.left = '-9999px';
    textarea.style.top = '-9999px';
    document.body.appendChild(textarea);
    textarea.focus();
    textarea.select();
    document.execCommand('copy');
    document.body.removeChild(textarea);
  }

  private syncActiveTaskTabsPreview(): void {
    const state = this.previewService.peekPreviewState();
    if (!state.isOpen || state.previewMode !== 'taskTabs' || !state.taskTabs) {
      return;
    }

    const sourceRunId = state.taskTabs.sourceRunId;
    const sourceStepId = state.taskTabs.sourceStepId;
    const sourcePlanBindingKey = state.taskTabs.sourcePlanBindingKey;
    if (!sourceRunId || !sourceStepId) {
      return;
    }

    const message = this.messages.find((item) => this.isWorkflowMessage(item) && item.runId === sourceRunId);
    const timeline = message?.workflowTimeline;
    if (!timeline) {
      return;
    }

    const step = timeline.steps.find((item) => item.stepId === sourceStepId);
    if (!step) {
      return;
    }

    // 先同步当前 plan card 的数据
    let planCard: WorkflowPlanTaskCard | undefined;
    let bundle: WorkflowStepTaskBundle | null = null;

    if (sourcePlanBindingKey) {
      planCard = this.getPlanTaskCards(timeline.runId, step.stepId).find((item) => item.planBindingKey === sourcePlanBindingKey);
      bundle = planCard?.taskBundle ?? null;
      if (!bundle) return;
    } else {
      bundle = this.getVisibleTaskBundle(step);
      if (!bundle) return;
    }

    this.previewService.updateTaskTabsPreview(
      this.toTaskTabsPreview(sourceRunId, step, planCard ?? bundle, state.taskTabs.activeTabId, timeline.thinking)
    );

    // 用户手动选过 tab 时不做跨 plan 自动切换
    if (this.previewService.isUserManuallySelectedTab()) {
      return;
    }

    // 检测是否有其他 plan card 出现了新增 tab，如果有则自动切换过去
    if (sourcePlanBindingKey) {
      const allCards = this.getPlanTaskCards(sourceRunId, step.stepId);
      for (const card of allCards) {
        if (card.planBindingKey === sourcePlanBindingKey) continue;
        const cardTabs = card.taskBundle?.tabs ?? [];
        if (cardTabs.length === 0) continue;
        // 找到评17 card 中尚未处理过的17 running tab
        const newRunningTab = cardTabs.find(
          (tab) => tab.status === 'running' && !this.autoSwitchedCrossPlanTabIds.has(tab.tabId)
        );
        if (newRunningTab) {
          this.autoSwitchedCrossPlanTabIds.add(newRunningTab.tabId);
          this.previewService.openTaskTabsPreview(this.toTaskTabsPreview(sourceRunId, step, card, undefined, timeline.thinking));
          return;
        }
      }
    }
  }

  /**
   * 打开子任务 Review：若此前预览未展开，则收起侧栏并将预览宽度设为根容器约 70%（与自动打开一致）。
   * openTaskTabsPreview 若因无 tab 未打开，则不执行布局。
   */
  private openTaskTabsPreviewWithLayoutIfWasClosed(payload: TaskTabsPreview): void {
    const wasOpen = this.previewService.peekPreviewState().isOpen;
    this.previewService.openTaskTabsPreview(payload);
    if (!wasOpen && this.previewService.peekPreviewState().isOpen) {
      this.previewService.expandReviewToFractionOfRoot(0.5);
    }
  }

  private autoOpenRunningTaskTabsPreview(): void {
    const state = this.previewService.peekPreviewState();
    if (state.isOpen) {
      return;
    }

    for (let i = this.messages.length - 1; i >= 0; i--) {
      const message = this.messages[i];
      if (!this.isWorkflowMessage(message) || !message.workflowTimeline || !message.runId) {
        continue;
      }

      const timeline = message.workflowTimeline;
      const executePlanStep = timeline.steps.find((step) => step.stepName === 'execute_plan');
      if (!executePlanStep) {
        continue;
      }

      const runningCard = this.getPlanTaskCards(message.runId, executePlanStep.stepId).find(
        (card) => card.taskBundle.runningCount > 0 && (card.taskBundle.tabs?.length ?? 0) > 0
      );
      if (runningCard) {
        const key = `${message.runId}:${executePlanStep.stepId}:${runningCard.planBindingKey}`;
        if (!this.autoOpenedRunningTaskKeys.has(key)) {
          this.openTaskTabsPreviewWithLayoutIfWasClosed(
            this.toTaskTabsPreview(message.runId, executePlanStep, runningCard, undefined, timeline.thinking)
          );
          this.autoOpenedRunningTaskKeys.add(key);
        }
        return;
      }

      const bundle = this.getVisibleTaskBundle(executePlanStep);
      if (bundle && bundle.runningCount > 0 && (bundle.tabs?.length ?? 0) > 0) {
        const key = `${message.runId}:${executePlanStep.stepId}:bundle`;
        if (!this.autoOpenedRunningTaskKeys.has(key)) {
          this.openTaskTabsPreviewWithLayoutIfWasClosed(
            this.toTaskTabsPreview(message.runId, executePlanStep, bundle, undefined, timeline.thinking)
          );
          this.autoOpenedRunningTaskKeys.add(key);
        }
        return;
      }
    }
  }

  private toTaskTabsPreview(
    runId: string,
    step: WorkflowStepViewModel,
    source: WorkflowPlanTaskCard | WorkflowStepTaskBundle,
    activeTabId?: string,
    thinking?: { event: string; content: string } | null
  ): TaskTabsPreview {
    const isPlanCard = 'planWorkflowId' in source;
    const bundle = isPlanCard ? source.taskBundle : source;
    const panelTitle = isPlanCard ? source.planDescription || `${step.displayName} 子任务` : step.displayName;

    return {
      title: `${panelTitle} - 子任务详情`,
      sourceRunId: runId,
      sourceStepId: step.stepId,
      sourcePlanWorkflowId: isPlanCard ? source.planWorkflowId : undefined,
      sourcePlanBindingKey: isPlanCard ? source.planBindingKey : undefined,
      activeTabId,
      thinking: thinking ?? null,
      subWorkflowSteps: isPlanCard ? source.subWorkflowSteps : undefined,
      tabs: bundle.tabs.map((tab) => ({
        id: tab.tabId,
        title: tab.title,
        subtitle: tab.subtitle,
        status: tab.status,
        replySegments: tab.replySegments,
        intermediateContent: tab.intermediateContent,
        runId: tab.runId,
        runType: tab.runType,
        updatedAt: tab.updatedAt,
        toolCalls: (step.toolCalls ?? [])
          .filter((item) => item.taskRunId === tab.runId)
          .slice()
          .sort((a, b) => a.createdAt - b.createdAt),
      })),
    };
  }

  // ─── 用户消息展开/收起 ─────────────────────────────────────────────

  /** 检测用户消息文本是否超出 5 行（通过 scrollHeight vs clientHeight 对比） */
  private checkUserMessageOverflows(): void {
    const refs = this.userMsgTextRefs;
    if (!refs || refs.length === 0) return;
    refs.forEach((ref, index) => {
      const el = ref.nativeElement;
      const key = this.getUserMsgKeyFromIndex(index);
      if (!key) return;
      // 仅在 collapsed 状态下检测，否则 scrollHeight === clientHeight
      if (this.userMessageExpandedSet.has(key)) {
        // 已展开的保持 overflow 标记
        return;
      }
      if (el.scrollHeight > el.clientHeight + 2) {
        this.userMessageOverflowSet.add(key);
      }
    });
  }

  /** 获取用户消息的唯一 key（按 viewModel 中 user 消息的顺序与 ViewChildren 对应） */
  private getUserMsgKeyFromIndex(index: number): string | null {
    let userMsgCount = 0;
    for (const view of this.messageViewModels) {
      if (view.message.role === 'user' && (view.message.content || view.message.runSkills?.some(s => !s.defaultMount) || view.visibleRunWorkers?.length)) {
        if (userMsgCount === index) {
          return this.getMessageKey(view.message);
        }
        userMsgCount++;
      }
    }
    return null;
  }

  isUserMessageExpanded(message: ChatMessage): boolean {
    return this.userMessageExpandedSet.has(this.getMessageKey(message));
  }

  isUserMessageOverflowing(message: ChatMessage): boolean {
    return this.userMessageOverflowSet.has(this.getMessageKey(message));
  }

  toggleUserMessageExpand(message: ChatMessage): void {
    const key = this.getMessageKey(message);
    if (this.userMessageExpandedSet.has(key)) {
      this.userMessageExpandedSet.delete(key);
    } else {
      this.userMessageExpandedSet.add(key);
    }
  }

  // ─── 任务理解 goal 展开/收起 ──────────────────────────────────────

  private checkGoalOverflows(): void {
    const refs = this.goalTextRefs;
    if (!refs || refs.length === 0) return;
    refs.forEach((ref) => {
      const el = ref.nativeElement;
      const stepId = el.getAttribute('data-step-id') || '';
      if (!stepId) {
        // 无法从 attr 获取时，通过 DOM 内容反查 — 使用备用方案
        return;
      }
      if (this.goalExpandedSet.has(stepId)) return;
      if (el.scrollHeight > el.clientHeight + 2 && !this.goalOverflowSet.has(stepId)) {
        this.goalOverflowSet.add(stepId);
        this.cdr.markForCheck();
      }
    });
  }

  isGoalExpanded(stepId: string): boolean {
    return this.goalExpandedSet.has(stepId);
  }

  isGoalOverflowing(stepId: string): boolean {
    return this.goalOverflowSet.has(stepId);
  }

  toggleGoalExpand(stepId: string): void {
    if (this.goalExpandedSet.has(stepId)) {
      this.goalExpandedSet.delete(stepId);
    } else {
      this.goalExpandedSet.add(stepId);
    }
  }

  /** 判断是否应隐藏任务理解 step（简单问答：workflow 完成/出错但始终没有 PlanUpdated） */
  private shouldHideOrchestrateForSimpleQA(timeline: WorkflowTimelineMessage | null | undefined): boolean {
    if (!timeline) return false;
    if (timeline.hasPlanUpdated) return false;
    // workflow 尚未结束时不隐藏
    if (timeline.status === 'running') return false;
    // workflow 已结束（completed/error/cancelled）且没有 PlanUpdated → 简单问答
    return true;
  }

  /**
   * 判断是否应隐藏编排 Agent ToolCall 窗口。
   * 简单问答也需要保留 toolcall / 动态上下文 / checkpoint 可见，故不再因无 execute_plan 而隐藏。
   */
  private shouldHideMainAgentToolCalls(_timeline: WorkflowTimelineMessage | null | undefined): boolean {
    return false;
  }

  // ─── Pre-plan step 中文映射 ────────────────────────────────────────
  private readonly PRE_PLAN_STEP_DISPLAY_MAP: Record<string, string> = {
    prepare_session_data: '准备会话数据',
    prepare_sandbox: '准备任务沙箱',
    download_skills: '准备任务skills',
  };

  /** 获取 prePlanStep 的显示名称（有映射用映射，否则原样返回） */
  getPrePlanStepDisplayName(stepName: string): string {
    return this.PRE_PLAN_STEP_DISPLAY_MAP[stepName] ?? stepName;
  }

  // ─── Main-agent tool call 展开/复制 ─────────────────────────────────

  /** 从 step.toolCalls 中过滤出 main-agent 的 toolCalls（taskRunId 不含 ':'） */
  getMainAgentToolCalls(step: WorkflowStepViewModel): WorkflowToolCallItem[] {
    return (step.toolCalls ?? []).filter((tc) => !tc.taskRunId.includes(':'));
  }

  /** 点击 plan 卡片"调用详情"按钮时：设置当前展示列表，让 popover 模板读取 */
  onShowPlanCalls(calls: WorkflowToolCallItem[]): void {
    this.planCardPopoverCalls = calls ?? [];
  }

  onToggleMainAgentToolCalls(runId: string): void {
    this.mainAgentToolCallManuallyCollapsed = {
      ...this.mainAgentToolCallManuallyCollapsed,
      [runId]: !this.mainAgentToolCallManuallyCollapsed[runId]
    };
  }

  private handleStreamEndAutoCollapseToolCalls(): void {
    if (this.isStreaming) {
      this.mainAgentToolCallManuallyCollapsed = {};
    } else {
      // 非流式（历史或是已完成）：遍历已完成 timeline 设收起
      const messages = this.messages ?? [];
      const collapsed = { ...this.mainAgentToolCallManuallyCollapsed };
      for (const msg of messages) {
        const timeline = msg.workflowTimeline;
        if (timeline?.runId && timeline.status === 'completed') {
          collapsed[timeline.runId] = true;
        }
      }
      this.mainAgentToolCallManuallyCollapsed = collapsed;
    }
  }

}
