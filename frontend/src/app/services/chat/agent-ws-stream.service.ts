import { Injectable, inject } from '@angular/core';
import { Router } from '@angular/router';
import { forkJoin, Subject } from 'rxjs';
import { distinctUntilChanged, map } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { AgentChatStateService } from './agent-chat-state.service';
import { WebSocketService } from '../core/web-socket.service';
import { SessionStreamStore } from '../../agno-agent/store/session-stream.store';
import { NO_SESSION_KEY, toSessionKey } from '../../agno-agent/store/session-stream.types';
import { WorkflowStreamStore } from '../../agno-agent/store/workflow-stream.store';
import { TestAgentExecutionStore } from '../../agno-agent/store/test-agent-execution.store';
import { ContextQueueStore } from '../../agno-agent/store/context-queue.store';
import { ContextQueueItem } from '@domain/context-queue';
import { parseSessionAsyncTask, upsertSessionAsyncTask } from '@domain/session-async-task';
import { applySessionPlatformStatus, SessionMeta } from '@domain/session-meta/session-meta';
import { RawTestAgentExecution } from '@domain/test-agent';
import { EXTERNAL_URLS, openImClient } from '@config/app.config.helpers';
import {
  DISPLAY_STEP_NAMES,
  WORKFLOW_EVENTS,
  STEP_TASK_RUN_EVENTS,
  TOOL_CALL_EVENTS,
  ERROR_EVENTS,
  resolveHitlOptionLabel,
  WorkflowHistoryRunEvent,
  parseExecutorHitlRequirement,
} from '@domain/workflow';
import { TaskInfoStreamService } from '../live-stream/task-info-stream.service';
import {
  isStrictEmptyRunContent,
  toMarkdownDisplayText,
  toPlainDisplayText,
  toThinkingText,
} from '../../agno-agent/utils/workflow-content.util';
import { isMainAgentRun, isStreamToMainChat, extractSteerMessagesFromPayload } from '../../agno-agent/utils/workflow-timeline.util';
import { environment } from 'src/environments/environment';
import { MultiAgentService } from './multiAgentService';
import { UserRoleService } from '../core/userRole.service';
import {
  workflowRunsToMessages,
  rebuildTimelineFromRun,
  isMailboxSessionRunTriggeredEvent,
  TimelineRebuildResumeState,
} from '../../agno-agent/utils/session-workflow-runs-to-messages';
import { stashParsedToolImages, stripReplayEventPayload } from '../../agno-agent/utils/replay-event-strip.util';
import { ReplayImageCacheService } from './replay-image-cache.service';
import { FeedbackSnapshotCacheService } from './feedback-snapshot-cache.service';
import { groupSessionAttachmentsByRunId } from '../../agno-agent/utils/session-attachment.util';
import {
  groupSessionSkillsByRunId,
  groupSessionWorkersByRunId,
  groupCreatedByUsernameByRunId,
} from '../../agno-agent/utils/session-function.util';
import { ResourcePreviewService } from '../preview/resource-preview.service';
import { GlobalStateService } from '../core/globalState.service';
import { KnowledgeReviewService, ReviewStatusUpdatedEvent } from '../preview/knowledge-review.service';
import { DigitalWorkerWsStreamService } from '../digital-worker/digital-worker-ws-stream.service';
import { DEFAULT_MOUNT_SKILLS_GLOBAL_KEY, DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY, SUGGEST_WORKERS_GLOBAL_KEY } from '@domain/mount';
import { DigitalWorker } from '@domain/digital-worker';
import { EnabledDocset, EnabledSkill } from '../settings/agent-skills.service';
import { isVideoFile, isTxtFile, extractVideoFrame } from '../../agno-agent/utils/file-type.util';
import { trigger } from '@angular/animations';

/** 用户标记「转人工」时打开的 Im SSID */
const USER_MARK_ESCALATE_IM_SSID = '';

/** 报障排查固定召唤的数字员工。推荐列表尚未加载时用这份兜底。 */
const FEEDBACK_ANALYST_WORKER = {
  name: 'feedback-analyst',
  display_name: 'QA Agent用户助手',
  description: '自动定位用户报障的前端问题',
  agent_url: EXTERNAL_URLS.worker.feedbackAnalyst,
};

const RUN_EVENTS = {
  ...WORKFLOW_EVENTS,
  ...STEP_TASK_RUN_EVENTS,
  ...TOOL_CALL_EVENTS,
  ...ERROR_EVENTS,
} as const;

/**
 * 动态上下文队列 WS 协议事件名
 * TODO: context_consumed 格式待与后端正式 WS 事件对齐
 */
const CONTEXT_QUEUE_PROTOCOL = {
  /** Server → Client：服务端通知已消费某些队列项 */
  EVENT_CONSUMED: 'ContextMessageConsumed',
  /** Server → Client：服务端重连回放某 run 的上下文消息列表 */
  EVENT_LIST: 'ContextMessageList',
  /** Server → Client：服务端已创建上下文消息 */
  EVENT_CREATED: 'ContextMessageCreated',
  /** Server → Client：服务端已更新上下文消息 */
  EVENT_UPDATED: 'ContextMessageUpdated',
  /** Server → Client：服务端已删除上下文消息 */
  EVENT_DELETED: 'ContextMessageDeleted',
} as const;

/**
 * 日志分析演示附件。
 * assetUrl 为构建产物内的本地日志副本，仅用于前端预览；测试资源。
 */
const DEMO_SHOP_RATE_ATTACHMENT = {
  remoteUrl: EXTERNAL_URLS.demo.shopRateLog,
  name: 'demo-game1.log',
  assetUrl: '/assets/demo-game1.log',
  size: 14265604,
};

export interface WsUploadedFile {
  url: string;
  name: string;
  type: string;
  size: number;
}

type WsChunk = {
  event?: string;
  custom_event?: string;
  customEvent?: string;
  /** 新格式消息类型："run" | "tool" | "model" | "step" */
  type?: string;
  content?: unknown;
  reasoning_content?: unknown;
  reasoningContent?: unknown;
  sessionId?: string;
  session_id?: string;
  runId?: string;
  run_id?: string;
  /** run/tool/model 类型消息用此字段标识所属的顶层 workflow run */
  workflow_run_id?: string;
  workflowId?: string;
  workflow_id?: string;
  workflowName?: string;
  workflow_name?: string;
  plan_description?: string;
  planDescription?: string;
  stepId?: string;
  step_id?: string;
  stepName?: string;
  step_name?: string;
  stepIndex?: number;
  step_index?: number;
  agent_id?: string;
  agentId?: string;
  agent_name?: string;
  agentName?: string;
  team_name?: string;
  teamName?: string;
  metadata?: unknown;
  createdAt?: number;
  created_at?: number;
  /** workflow 消息流中的事件序号（per-run 递增），用于断线恢复时定位进度 */
  event_index?: number;
  eventIndex?: number;
  /** replay_events 批量回放事件的 payload 数组 */
  payload?: unknown[];
  tool?: unknown;
  /** TaskInfo 事件专有字段 */
  mode?: string;
  info?: {
    run_id?: string;
    session_id?: string;
    /** 流身份标识，一个 run 可对应多个 stream */
    stream?: string;
    /** 可选展示标签，优先用于 UI tab 标题 */
    label?: string;
    video_url?: string;
    status?: number;
  };
};

/** WS 断开时记录的待恢复 workflow run 信息 */
interface DisconnectEntry {
  lastEventIndex: number;
  sessionId: string;
}

/** loop_execute StepStarted/StepCompleted 的延迟缓冲条目，等到首个 PlanExecutorNodeStarted 到来时先 flush */
interface LoopExecuteStepArgs {
  sessionId: string;
  runId?: string;
  workflowId?: string;
  workflowName?: string;
  stepId?: string;
  stepName?: string;
  stepIndex?: number;
  createdAt?: number;
}
interface PendingLoopExecuteEntry {
  startArgs: LoopExecuteStepArgs;
  completionArgs?: LoopExecuteStepArgs & { content?: unknown };
  flushed: boolean;
}

@Injectable({
  providedIn: 'root',
})
export class AgentWsStreamService {
  private sessionStreamStore = inject(SessionStreamStore);
  private workflowStreamStore = inject(WorkflowStreamStore);
  private testAgentExecutionStore = inject(TestAgentExecutionStore);
  private contextQueueStore = inject(ContextQueueStore);
  private feedbackSnapshotCache = inject(FeedbackSnapshotCacheService);
  private lastSentInputMessage = '';
  private lastSentPreviousSessionId = '';
  /** 发送消息时的 scope：'project' 表示协同会话，空字符串表示个人会话 */
  private lastSentScope: 'project' | '' = '';
  /**
   * 报障排查：原会话可能仍在 running，不能在其上再发一轮。
   * 快照上传成功后另开 session_id 为空的 start-workflow，RunStarted 带回新 session 再切过去。
   */
  private feedbackDiagnosisSwitch: { fromSessionId: string; draftText: string } | null = null;
  private newSessionId: string | null = null;
  /** 最近一次 fork_session 的源 session_id；用于匹配 session_forked / error 回执 */
  private pendingForkSourceSessionId: string | null = null;
  private readonly message = inject(NzMessageService);
  /**
   * RunStarted / TeamRunStarted 后对外通知（含新建会话拿到的 sessionId）。
   * 供数字员工 AI 评测等「先发 WS、再跳转」编排订阅。
   */
  private readonly runStartedSubject = new Subject<{ sessionId: string; runId?: string }>();
  readonly runStarted$ = this.runStartedSubject.asObservable();
  private liveStreamingRunIds = new Set<string>();
  /** 实时消息排队：单条抛错只跳过本条，处理超过一帧就让出主线程，避免后面的 HITL 被堵死 */
  private chatMessageQueue: unknown[] = [];
  private chatMessageDrainScheduled = false;
  /**
   * 记录已收到 CustomEvent RunCancelled 的 "sessionId:runId" 键值对。
   * 收到该事件后立即解锁输入框，并过滤该 run 后续到来的残余 agent 内容事件（WorkflowCancelled 仍正常处理）。
   * 用户重新发消息后，新的 runId 不在该 Set 中，自然恢复正常处理。
   */
  private cancelledRunIds = new Set<string>();
  private taskInfoStreamService = inject(TaskInfoStreamService);
  /**
   * WS 断开时所有 running 状态的 workflow run 快照。
   * key: workflowRunId, value: { lastEventIndex, sessionId }
   * 重连后根据此 map 决定增量 reconnect 还是走历史渲染。
   */
  private disconnectMap = new Map<string, DisconnectEntry>();
  /**
   * loop_execute StepStarted / StepCompleted 的暂存 buffer，keyed by stepId。
   * 在与其关联的首个 PlanExecutorNodeStarted 到来前暂不写入 store。
   * 到来时先 flush（保证 UI 中 execute_plan 步骤出现在任务卡片之前）再处理卡片。
   */
  private pendingLoopExecuteByStepId = new Map<string, PendingLoopExecuteEntry>();

  /**
   * replay_events 按 runId 累加。flush 用 resumeState 只 apply 尚未处理的新片。
   * baseline：该 run 本轮 reconnect 收到首包 replay 前的 timeline 快照（首片 seed）。
   */
  private replayAccumByRunId = new Map<
    string,
    {
      sessionId: string;
      events: unknown[];
      appliedCount: number;
      resumeState?: TimelineRebuildResumeState;
      latestEventIndex?: number;
      baseline: import('@domain/workflow').WorkflowTimelineMessage | null;
    }
  >();
  /** 本帧需要 flush 的 runId */
  private replayDirtyRunIds = new Set<string>();
  private replayFlushRafId: number | null = null;

  /** 上一条 thinking 事件名，用于去重连续的 TeamRunIntermediateContent */
  private lastThinkingEventName = '';

  /** 缓存默认挂载的 skill IDs，由 GlobalState 订阅实时更新 */
  private defaultMountSkillIds: string[] = [];
  /** 缓存默认挂载的知识库，由 GlobalState 订阅实时更新 */
  private defaultMountBmDocsets: Array<{ env: string; name: string; docsetId: string; hierarchicalLabels: string[] }> = [];

  constructor(
    private chatState: AgentChatStateService,
    private webSocketService: WebSocketService,
    private multiAgentService: MultiAgentService,
    private userRoleService: UserRoleService,
    private resourcePreviewService: ResourcePreviewService,
    private globalState: GlobalStateService,
    private knowledgeReviewService: KnowledgeReviewService,
    private router: Router,
    private replayImageCache: ReplayImageCacheService,
    // 注入以确保全局实例化（构造时自动 start 监听 WS 在线状态）
    private _dwWsStream: DigitalWorkerWsStreamService
  ) {
    this.globalState.subscribe(DEFAULT_MOUNT_SKILLS_GLOBAL_KEY, (skills: EnabledSkill[]) => {
      this.defaultMountSkillIds = (skills ?? []).map((s) => s.skillId).filter((id): id is string => !!id);
    });
    this.globalState.subscribe(DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY, (docsets: EnabledDocset[]) => {
      this.defaultMountBmDocsets = (docsets ?? [])
        .filter((d) => !!d.docsetId)
        .map((d) => ({
          env: d.env ?? '',
          name: d.name ?? '',
          docsetId: d.docsetId,
          hierarchicalLabels: Array.isArray(d.hierarchicalLabels) ? d.hierarchicalLabels : [],
        }));
    });
    this.webSocketService.messages('chat').subscribe((msg: unknown) => this.enqueueChatMessage(msg));
    this.webSocketService.disconnected('chat').subscribe(() => this.onWsDisconnected());
    this.webSocketService.connected('chat').subscribe(() => this.onWsConnected());
    this.chatState.state$.pipe(
      map((state) => (state.sessionId ?? '').trim()),
      distinctUntilChanged(),
    ).subscribe((sessionId) => {
      this.feedbackSnapshotCache.setActiveSession(sessionId, this.getLiveStreamingSessionIds());
    });

    // 切组清理：WebSocketService.connectAll() 走 cleanupChannel 路径，不触发 disconnected('chat')，
    // 因此 onWsDisconnected 不会被调用，liveStreamingRunIds 会残留旧 runId，
    // 导致切组后新绑 session 的 reconnectSessionStream 可能被守卫拦截。
    // 这里主动监听 selectTeamChange，在真实切组时清理脏数据。
    this.subscribeGroupSwitchReset();
  }

  /** 标记是否已收到 selectTeamChange 的首次派发（BehaviorSubject 会同步 replay 初始值） */
  private selectTeamInitialized = false;
  /** 上一次生效的 selectTeam，用于精确判断真实切组 */
  private previousSelectTeam: string | null = null;

  private subscribeGroupSwitchReset(): void {
    this.userRoleService.selectTeamChange.subscribe((next) => {
      const nextTeam = (next ?? '').trim();
      if (!this.selectTeamInitialized) {
        // BehaviorSubject 首次同步 replay，只记录不清理
        this.selectTeamInitialized = true;
        this.previousSelectTeam = nextTeam;
        return;
      }
      if (nextTeam === this.previousSelectTeam) return;
      this.previousSelectTeam = nextTeam;
      this.onGroupSwitchReset();
    });
  }

  /**
   * 切组重置：清空与旧组 session 相关的 WS 流追踪状态。
   * 避免残留 runId 导致新组 session 的 reconnectSessionStream 被守卫误拦截。
   */
  private onGroupSwitchReset(): void {
    this.liveStreamingRunIds.clear();
    this.cancelledRunIds.clear();
    this.disconnectMap.clear();
    this.clearReplayAccumulation();
    this.lastSentPreviousSessionId = '';
    this.feedbackSnapshotCache.clearAll();
    this.feedbackSnapshotCache.setActiveSession((this.chatState.getState().sessionId || '').trim(), []);
  }

  /** 仍在推流的 run 所属会话。切会话时这些快照不能丢。 */
  getLiveStreamingSessionIds(): string[] {
    const runSessionMap = this.sessionStreamStore.runSessionMap();
    const ids = new Set<string>();
    for (const runId of this.liveStreamingRunIds) {
      const sessionId = runSessionMap[runId];
      if (sessionId) ids.add(sessionId);
    }
    const runningBySession = this.sessionStreamStore.historyRunningRunIdBySession();
    for (const [sessionId, runId] of Object.entries(runningBySession)) {
      if (!runId || sessionId === NO_SESSION_KEY) continue;
      if (this.liveStreamingRunIds.has(runId)) ids.add(sessionId);
    }
    return [...ids];
  }

  /** 人已经不在这个会话上、且没有别的 run 还在跑时，丢掉报障快照。 */
  private releaseBackgroundFeedbackSnapshot(sessionId?: string): void {
    const id = (sessionId || '').trim();
    if (!id) return;
    if ((this.chatState.getState().sessionId || '').trim() === id) return;
    if (this.getLiveStreamingSessionIds().includes(id)) return;
    this.feedbackSnapshotCache.drop(id);
  }

  /** 清空 replay 累加状态（切组 / 发起新一轮 reconnect 时） */
  private clearReplayAccumulation(runId?: string): void {
    if (runId) {
      this.replayAccumByRunId.delete(runId);
      this.replayDirtyRunIds.delete(runId);
      this.replayImageCache.clearRun(runId);
      return;
    }
    this.replayAccumByRunId.clear();
    this.replayDirtyRunIds.clear();
    this.replayImageCache.clearAll();
    if (this.replayFlushRafId != null) {
      cancelAnimationFrame(this.replayFlushRafId);
      this.replayFlushRafId = null;
    }
  }

  /** 处理知识库审核状态 WS 实时更新 */
  private handleReviewStatusUpdated(chunk: any): void {
    const sessionId = chunk.session_id ?? chunk.sessionId ?? '';
    const reviews = Array.isArray(chunk.reviews) ? chunk.reviews : [];
    const updatedCount = chunk.updated_count ?? chunk.updatedCount ?? reviews.length;

    const event: ReviewStatusUpdatedEvent = {
      sessionId,
      updatedCount,
      reviews: reviews.map((r: any) => ({
        id: r.id,
        group: r.group ?? 0,
        path: r.path ?? '',
        mode: r.mode ?? '',
        diff: r.diff ?? '',
        status: r.status ?? 'pending',
        decidedReason: r.decided_reason ?? r.decidedReason ?? '',
        updateBy: r.update_by ?? r.updateBy ?? 0,
        updateByUsername: r.update_by_username ?? r.updateByUsername ?? '',
        createAt: r.create_at ?? r.createAt ?? '',
        updateAt: r.update_at ?? r.updateAt ?? '',
      })),
    };

    this.knowledgeReviewService.emitReviewStatusUpdated(event);
  }

  /**
   * CustomEvent usermark：用户标记已解决 / 转人工时，用本轮原问题触发 Im 通知。
   * 识别：event=CustomEvent 且 custom_event/event_name=usermark；数据在 payload。
   * extra_data 仅传 label（原样）；unresolved_followup 不通知。
   */
  private handleUserMarkCustomEvent(msg: Record<string, unknown>): void {
    const rawPayload = msg['payload'];
    const payload =
      rawPayload != null && typeof rawPayload === 'object' && !Array.isArray(rawPayload)
        ? (rawPayload as Record<string, unknown>)
        : {};

    const userMark = String(payload['user_mark'] ?? payload['userMark'] ?? '').trim();
    if (userMark !== 'resolved' && userMark !== 'unresolved_escalate') return;

    const content = String(payload['user_question'] ?? payload['userQuestion'] ?? '').trim();
    if (!content) return;

    const label = payload['label'];
    if (label == null || String(label).trim() === '') return;

    const sessionId =
      String(payload['session_id'] ?? payload['sessionId'] ?? msg['session_id'] ?? msg['sessionId'] ?? '').trim()
      || undefined;
    const groupName = this.userRoleService.getSelectTeam() || undefined;

    this.multiAgentService
      .submitUserMarkFeedback({
        content,
        label: String(label),
        sessionId,
        groupName,
      })
      .subscribe({
        error: (err) => {
          console.warn('[usermark] IM 通知提交失败', err);
        },
      });

    if (userMark === 'unresolved_escalate') {
      openImClient(USER_MARK_ESCALATE_IM_SSID);
    }
  }

  /** 处理知识库审核 session 过期 WS 事件 */
  private handleReviewSessionSuperseded(chunk: any): void {
    const sessionId = chunk.session_id ?? chunk.sessionId ?? '';
    const active = chunk.active !== undefined ? !!chunk.active : false;

    // 更新 store 源头数据，避免被后续消息覆盖
    this.sessionStreamStore.patchKnowledgeReviewActive(sessionId, active);

    // 通知面板组件
    this.knowledgeReviewService.emitReviewSessionSuperseded({ sessionId, active });
  }

  /**
   * WS 意外断开时的处理：
   * 1. 遍历所有 session 的 workflow timelines，将 running 状态的写入 disconnectMap
   * 2. 如果当前活跃 session 有 running workflow，标记 isWsReconnecting（UI 提示）
   * 3. 清空 liveStreamingRunIds，防止守卫拦截后续 reconnect
   */
  private onWsDisconnected(): void {
    // 采集所有 running 的 workflow timeline 入 disconnectMap
    const allSessions = this.workflowStreamStore.workflowBySession();
    for (const [, timelines] of Object.entries(allSessions)) {
      for (const timeline of timelines) {
        if (timeline.status === 'running' && timeline.runId) {
          this.disconnectMap.set(timeline.runId, {
            lastEventIndex: timeline.lastEventIndex ?? 0,
            sessionId: timeline.sessionId,
          });
        }
      }
    }

    // 如果当前活跃 session 有断开的 workflow，标记重连中
    const activeSessionId = this.chatState.getState().sessionId;
    if (activeSessionId && this.hasDisconnectEntriesForSession(activeSessionId)) {
      this.chatState.setIsWsReconnecting(true);
    }

    console.log('[WsReconnect] WS 断开，disconnectMap:', Object.fromEntries(this.disconnectMap));

    // 清空所有 liveStreaming 标记，防止守卫拦截后续 reconnect
    this.liveStreamingRunIds.clear();
    this.cancelledRunIds.clear();
  }

  /** 检查 disconnectMap 中是否存在属于指定 session 的条目 */
  private hasDisconnectEntriesForSession(sessionId: string): boolean {
    for (const entry of this.disconnectMap.values()) {
      if (entry.sessionId === sessionId) return true;
    }
    return false;
  }

  /**
   * WS 重连成功后的恢复逻辑（仅处理当前活跃 session）：
   * 1. 如果 disconnectMap 中无该 session 的条目 -> 不做处理
   * 2. 调用 getSessionDetail 确认 run 状态：
   * - 情况 1（最新 run 仍为 running 且在 disconnectMap 中）：
   * 不清 store，用 lastEventIndex 发起增量 reconnect
   * - 情况 2（最新 run 已终态）：
   * 从 disconnectMap 删除，清空 store，用接口数据走历史渲染
   */
  private onWsConnected(): void {
    if (this.disconnectMap.size === 0) return;

    const activeSessionId = this.chatState.getState().sessionId;
    if (!activeSessionId || !this.hasDisconnectEntriesForSession(activeSessionId)) {
      // 当前活跃 session 无断开条目，关闭重连提示即可
      this.chatState.setIsWsReconnecting(false);
      return;
    }

    const groupCode = this.userRoleService.getSelectTeam();
    console.log('[WsReconnect] WS 重连成功，查询活跃 session 状态', { activeSessionId });

    forkJoin({
      res: this.multiAgentService.getSessionDetail(activeSessionId, groupCode),
      meta: this.multiAgentService.getSessionMeta(activeSessionId, groupCode),
    }).subscribe({
      next: ({ res, meta }) => {
        this.handleReconnectSessionDetail(activeSessionId, res, meta);
      },
      error: (err) => {
        this.removeDisconnectEntriesForSession(activeSessionId);
        this.chatState.setIsWsReconnecting(false);
      },
    });
  }

  /**
   * 处理 getSessionDetail 返回后的重连恢复逻辑。
   * 供 onWsConnected 和切换 session 时复用。
   */
  handleReconnectSessionDetail(sessionId: string, res: any, meta?: SessionMeta | null): void {
    if (meta) {
      this.chatState.update({
        imGroup: meta.imGroup,
        redmineUrl: meta.redmineUrl,
        redmineIssueId: meta.redmineIssueId,
        sessionAsyncTasks: meta.asyncJobs,
      });
      if (meta.groupName) {
        this.chatState.setActiveSessionGroup(meta.groupName);
      }
    }

    const rawRuns: any[] = Array.isArray(res) ? res : (res?.runs ?? res?.data?.runs ?? []);
    const latestRun = rawRuns.length > 0 ? rawRuns[rawRuns.length - 1] : null;
    const latestRunId = latestRun?.runId ?? latestRun?.run_id ?? null;
    const latestRunStatus = (latestRun?.status ?? '').toLowerCase();

    const isRunning = latestRunStatus === 'running' || latestRunStatus === 'paused';
    const disconnectEntry = latestRunId ? this.disconnectMap.get(latestRunId) : null;

    if (isRunning && disconnectEntry) {
      // 情况 1：仍为 running 且在 disconnectMap 中 -> 增量 reconnect
      console.log('[WsReconnect] run 仍为 running，增量 reconnect', {
        sessionId,
        runId: latestRunId,
        lastEventIndex: disconnectEntry.lastEventIndex,
      });
      this.sessionStreamStore.setHistoryRunningRun(sessionId, latestRunId);
      this.sessionStreamStore.bindRunSession(latestRunId, sessionId);
      this.reconnectSessionStream(sessionId, latestRunId, disconnectEntry.lastEventIndex);
    } else {
      // 情况 2：已终态或不在 disconnectMap 中 -> 清空 store，走历史渲染
      console.log('[WsReconnect] run 已终态或不在 disconnectMap，走历史渲染', {
        sessionId,
        latestRunId,
        latestRunStatus,
      });
      // 清除该 session 的所有 disconnectMap 条目
      this.removeDisconnectEntriesForSession(sessionId);
      // latest run 非运行态时，确保 queue active run 也被清理，避免旧 run 残留误入队列
      this.contextQueueStore.clearActiveRunForSession(sessionId);
      // 清空 store 并重建
      this.sessionStreamStore.clearSession(sessionId);
      this.workflowStreamStore.clearSession(sessionId);
      this.resourcePreviewService.closePreview();

      this.feedbackSnapshotCache.stashHistory(sessionId, res);
      const workflowMessages = workflowRunsToMessages(res, sessionId, {
        imageCache: this.replayImageCache,
        onLatestRunningRun: (runningSessionId, runningRunId) => {
          // 接口判定为 running 但不在 disconnectMap 中（如新 run）→ 从头 reconnect
          this.sessionStreamStore.setHistoryRunningRun(runningSessionId, runningRunId);
          this.sessionStreamStore.bindRunSession(runningRunId, runningSessionId);
          this.reconnectSessionStream(runningSessionId, runningRunId, 0);
        },
        onReviewRun: (reviewSessionId, reviewRunId) => {
          this.reconnectSessionStream(reviewSessionId, reviewRunId, 0);
        },
      });
      applySessionPlatformStatus(workflowMessages, meta?.platformStatus);

      this.sessionStreamStore.setSessionHistory(sessionId, workflowMessages);
      this.workflowStreamStore.setSessionWorkflowHistory(
        sessionId,
        workflowMessages
          .filter((m) => m.messageType === 'workflow' && !!m.workflowTimeline && m.workflowTimeline.status !== 'running')
          .map((m) => m.workflowTimeline!)
      );

      // 附件异步回填
      const groupCode = this.userRoleService.getSelectTeam();
      this.multiAgentService.getSessionAttachments(sessionId, groupCode).subscribe({
        next: (items) => {
          const list = Array.isArray(items) ? items : [];
          this.sessionStreamStore.mergeHistoryAttachments(sessionId, groupSessionAttachmentsByRunId(list));
        },
        error: () => {},
      });

      // skill 列表异步回填
      this.multiAgentService.getSessionFunction(sessionId, groupCode).subscribe({
        next: (fnRes) => {
          this.sessionStreamStore.mergeHistoryRunSkills(sessionId, groupSessionSkillsByRunId(fnRes));
          this.sessionStreamStore.mergeHistoryRunWorkers(sessionId, groupSessionWorkersByRunId(fnRes));
          this.sessionStreamStore.mergeHistoryRunCreatedBy(sessionId, groupCreatedByUsernameByRunId(fnRes));
        },
        error: () => {},
      });
    }

    // 关闭重连提示
    this.chatState.setIsWsReconnecting(false);
  }

  /** 从 disconnectMap 中删除指定 session 的所有条目 */
  private removeDisconnectEntriesForSession(sessionId: string): void {
    for (const [runId, entry] of this.disconnectMap.entries()) {
      if (entry.sessionId === sessionId) {
        this.disconnectMap.delete(runId);
      }
    }
  }

  /**
   * @param taskDescription 发给后端的任务描述（不含有效 /skill 前缀；由调用方解析）
   * @param draftDisplayText 用户气泡展示用原文；缺省则与 taskDescription 相同
   * @param digitalWorkers 已召唤的数字员工列表
   * @param postHook 普通发送可选 post_hook（如数字员工回调）
   * @param expertTeams 已 @ 的数字员工组 team_id 列表
   */
  async sendMessage(
    taskDescription: string,
    files: File[] = [],
    uploadedFiles: WsUploadedFile[] = [],
    draftDisplayText?: string,
    digitalWorkers?: Array<{ name: string; display_name: string; description: string; agent_url: string }>,
    postHook?: { digital_worker: string },
    expertTeams?: string[]
  ): Promise<void> {
    this.feedbackDiagnosisSwitch = null;
    const state = this.chatState.getState();
    const sessionId = state.sessionId ?? '';
    // 合并用户手动选择的 skill + 默认挂载的 skill，去重
    const manualSkillIds = state.selectedSkillIds ?? [];
    const selectedSkillIds = [...new Set([...manualSkillIds, ...this.defaultMountSkillIds])];
    const manualBmDocsets = state.selectedBmDocsets ?? [];
    const selectedBmDocsets = this.mergeBmDocsetsForSend(manualBmDocsets, this.defaultMountBmDocsets);
    const selectedLlmModelName = state.selectedLlmModelName ?? null;
    const wsText = (taskDescription ?? '').trim();
    const draftText = (draftDisplayText ?? taskDescription ?? '').trim();
    const bmDocsets = selectedBmDocsets.map((docset) => ({
      env: docset.env,
      docset_id: docset.docsetId,
      name: docset.name,
      hierarchical_labels: Array.isArray(docset.hierarchicalLabels) ? docset.hierarchicalLabels : [],
    }));
    this.lastSentInputMessage = wsText || draftText;
    this.lastSentPreviousSessionId = sessionId;
    this.lastSentScope = state.activeTab === 'task' ? 'project' : '';
    // 新建会话时，将当前所选组设为 session 的 group
    if (!sessionId) {
      this.chatState.setActiveSessionGroup(this.userRoleService.getSelectTeam() || null);
    }

    const fileDrafts = files.length > 0 ? await this.processFilesForMessages(files) : [];
    const uploadedDrafts = uploadedFiles
      .map((file) => this.toDraftUploadedFile(file))
      .filter((file): file is { name: string; size: number; type: string; url?: string; preview?: string } => !!file);
    const draftFiles = this.mergeDraftFiles(fileDrafts, uploadedDrafts);
    this.beginLocalWorkflowTurn({
      sessionId: state.sessionId,
      draftText,
      files: draftFiles.length > 0 ? draftFiles : undefined,
    });

    const data: Record<string, unknown> = {
      action: 'start-workflow',
      task_description: wsText,
      workflow_id: 'bug-detector-workflow',
      airtest_agent_task_id: 'demo-airtest-task-001',
      session_id: sessionId,
      skills_id: selectedSkillIds,
      bm_docsets: bmDocsets,
      files: uploadedFiles,
    };
    if (state.activeTab === 'task') {
      data.scope = 'project';
    }
    if (digitalWorkers && digitalWorkers.length > 0) {
      data.digital_workers = digitalWorkers;
    }
    if (postHook?.digital_worker) {
      data.post_hook = { digital_worker: postHook.digital_worker };
    }
    if (expertTeams && expertTeams.length > 0) {
      data.expert_team = expertTeams;
    }
    if (selectedLlmModelName) {
      data.model = selectedLlmModelName;
    }
    this.webSocketService.sendMessage('chat', JSON.stringify(data));
  }

  /**
   * 报障排查走一条全新会话，不占用当前（可能仍在 running 的）会话。
   * 草稿先放在无 session 的占位上，等 RunStarted 迁移并切到新会话。
   */
  startFeedbackDiagnosisSession(draftText: string, uploadedFiles: WsUploadedFile[] = []): void {
    const text = draftText.trim();
    if (!text) return;
    const fromSessionId = this.chatState.getState().sessionId ?? '';
    this.feedbackDiagnosisSwitch = { fromSessionId, draftText: text };
    const worker = this.resolveFeedbackAnalystWorker();
    const files = uploadedFiles.filter((file) => !!file?.url);
    this.sessionStreamStore.beginDraft({
      sessionId: null,
      inputText: text,
      files: files.map((file) => ({
        name: file.name,
        size: file.size,
        type: file.type,
        url: file.url,
      })),
      runWorkers: [{ name: worker.name, displayName: worker.display_name }],
    });
    this.webSocketService.sendMessage(
      'chat',
      JSON.stringify({
        action: 'start-workflow',
        task_description: text,
        workflow_id: 'bug-detector-workflow',
        airtest_agent_task_id: 'demo-airtest-task-001',
        session_id: '',
        skills_id: [],
        bm_docsets: [],
        files,
        digital_workers: [worker],
      })
    );
  }

  /** 优先用当前组推荐列表里的报障员工，保证 agent_url 与手动 @ 一致。 */
  private resolveFeedbackAnalystWorker(): {
    name: string;
    display_name: string;
    description: string;
    agent_url: string;
  } {
    const suggest = this.globalState.getValue<DigitalWorker[] | undefined>(SUGGEST_WORKERS_GLOBAL_KEY);
    const worker = Array.isArray(suggest)
      ? suggest.find((item) => item.name === FEEDBACK_ANALYST_WORKER.name)
        ?? suggest.find((item) => item.displayName === FEEDBACK_ANALYST_WORKER.display_name)
      : undefined;
    if (!worker?.name) return FEEDBACK_ANALYST_WORKER;
    return {
      name: worker.name,
      display_name: worker.displayName || FEEDBACK_ANALYST_WORKER.display_name,
      description: worker.description || FEEDBACK_ANALYST_WORKER.description,
      agent_url: worker.agentUrl || FEEDBACK_ANALYST_WORKER.agent_url,
    };
  }

  private mergeBmDocsetsForSend(
    manual: Array<{ env: string; name: string; docsetId: string; hierarchicalLabels: string[] }>,
    defaultMount: Array<{ env: string; name: string; docsetId: string; hierarchicalLabels: string[] }>
  ): Array<{ env: string; name: string; docsetId: string; hierarchicalLabels: string[] }> {
    const map = new Map<string, { env: string; name: string; docsetId: string; hierarchicalLabels: string[] }>();
    for (const docset of [...defaultMount, ...manual]) {
      if (!docset?.docsetId) continue;
      const key = `${docset.env ?? ''}::${docset.docsetId}`;
      map.set(key, docset);
    }
    return Array.from(map.values());
  }

  private toDraftUploadedFile(file: WsUploadedFile): { name: string; size: number; type: string; url?: string; preview?: string } | null {
    if (this.isDemoShopRateAttachment(file)) {
      return {
        name: file.name,
        size: DEMO_SHOP_RATE_ATTACHMENT.size,
        type: file.type,
        url: DEMO_SHOP_RATE_ATTACHMENT.assetUrl,
      };
    }

    return null;
  }

  private mergeDraftFiles(
    fileDrafts: Array<{ name: string; size: number; type: string; url?: string; preview?: string }>,
    uploadedDrafts: Array<{ name: string; size: number; type: string; url?: string; preview?: string }>
  ): Array<{ name: string; size: number; type: string; url?: string; preview?: string }> {
    if (uploadedDrafts.length === 0) {
      return fileDrafts;
    }

    const merged = [...fileDrafts];
    for (const draft of uploadedDrafts) {
      const duplicated = merged.some((item) => {
        if (item.url && draft.url) {
          return item.url === draft.url;
        }
        return item.name === draft.name;
      });
      if (!duplicated) {
        merged.push(draft);
      }
    }
    return merged;
  }

  private isDemoShopRateAttachment(file: WsUploadedFile): boolean {
    const name = (file.name ?? '').trim();
    const url = (file.url ?? '').trim();

    if (name !== DEMO_SHOP_RATE_ATTACHMENT.name) {
      return false;
    }

    if (!url) {
      return true;
    }

    return url === DEMO_SHOP_RATE_ATTACHMENT.remoteUrl || url.includes('69cf782198ecf9afcfa1bce0dAwjhrlS0');
  }

  reconnectSessionStream(sessionId: string, runId: string, lastEventIndex: number = 0): void {
    if (this.isRunActivelyStreaming(runId)) {
      console.log('[reconnectSessionStream] 正在流式传输，跳过重连', { runId, liveIds: [...this.liveStreamingRunIds] });
      return;
    }
    // 新一轮 reconnect：丢掉上一轮残留的 replay 累加，避免串台
    this.clearReplayAccumulation(runId);
    // 如果 disconnectMap 中有该 runId 的条目，优先使用其 lastEventIndex（增量恢复）
    const disconnectEntry = this.disconnectMap.get(runId);
    if (disconnectEntry) {
      lastEventIndex = disconnectEntry.lastEventIndex;
      this.disconnectMap.delete(runId);
    }
    // 标记为已有 session 的重连，避免 handleRunStarted 误判为新会话
    this.lastSentPreviousSessionId = sessionId;
    // 发送 reconnect 后立即标记为 streaming，避免切换 session 时重复发送 reconnect
    this.markRunStreaming(runId);
    console.log('[reconnectSessionStream] 执行重连', { sessionId, runId, lastEventIndex, liveIds: [...this.liveStreamingRunIds] });
    const msg: Record<string, unknown> = {
      action: 'reconnect',
      session_id: sessionId,
      run_id: runId,
    };
    if (lastEventIndex > 0) {
      msg.last_event_index = lastEventIndex;
    }
    this.webSocketService.sendMessage('chat', JSON.stringify(msg));
  }

  cancelRun(): void {
    const runId = this.chatState.getState().runId;
    const session_id = this.chatState.getState().sessionId;
    if (!runId) return;

    this.webSocketService.sendMessage(
      'chat',
      JSON.stringify({
        action: 'cancel',
        run_id: runId,
        session_id,
      })
    );
  }

  /**
   * 发送 HITL 回复（继续被 RunPaused 中断的运行）
   *
   * 后端需要原 schema 对象原样回传，并将用户值回填到对应字段：
   * - 填空题：user_inputs 由 user_input_schema 数组 + value 组成
   * - 选择题：user_selections 由 user_feedback_schema 数组 +
   * selected_options（string[]） + options[].selected 组成
   *
   * 仅设置与当前 schema 对应的一侧，另一侧传 null。
   */
  sendHitlResume(payload: {
    sessionId: string;
    hitlId: string;
    userInputs?: Array<{ name: string; field_type: string; description: string; value: string }> | null;
    userSelections?: Array<{
      question: string;
      header: string;
      multi_select: boolean;
      selected_options: string[];
      options: Array<{ label: string; description: string; selected: boolean }>;
    }> | null;
    confirmations?: Array<{ id: string; confirmed: boolean; note: string | null }> | null;
    output_reviews?: Array<{ id: string; approved: boolean }> | null;
  }): void {
    if (!payload.sessionId || !payload.hitlId) {
      console.warn('[HITL] sendHitlResume 缺少 sessionId 或 hitlId，已跳过发送', payload);
      return;
    }

    this.webSocketService.sendMessage(
      'chat',
      JSON.stringify({
        action: 'hitl-resume',
        session_id: payload.sessionId,
        hitl_id: payload.hitlId,
        user_inputs: payload.userInputs ?? null,
        user_selections: payload.userSelections ?? null,
        confirmations: payload.confirmations ?? null,
        output_reviews: payload.output_reviews ?? null,
      })
    );
  }

  /**
   * 发送 continue-workflow（主 agent StepExecutorPaused 的 HITL 提交）
   */
  sendContinueWorkflow(payload: { sessionId: string; runId: string; stepRequirements: unknown[] }): void {
    if (!payload.sessionId || !payload.runId) {
      console.warn('[HITL] sendContinueWorkflow 缺少 sessionId 或 runId，已跳过发送', payload);
      return;
    }
    if (!Array.isArray(payload.stepRequirements) || payload.stepRequirements.length === 0) {
      console.warn('[HITL] sendContinueWorkflow 缺少 stepRequirements，已跳过发送', payload);
      return;
    }

    this.webSocketService.sendMessage(
      'chat',
      JSON.stringify({
        action: 'continue-workflow',
        run_id: payload.runId,
        session_id: payload.sessionId,
        step_requirements: payload.stepRequirements.map((item) => ({
          ...(item as Record<string, unknown>),
          step_type: 'Step',
          requires_executor_input: true,
          executor_session_id: payload.sessionId,
        })),
      })
    );
  }

  /**
   * 发送 fork_session（从源会话 fork 出新会话）。
   * 本期仅发送并提示回执；新会话列表插入 / 切换 / 续跑后续再接。
   */
  sendForkSession(sessionId: string): void {
    const sourceSessionId = (sessionId || '').trim();
    if (!sourceSessionId) {
      console.warn('[ForkSession] sendForkSession 缺少 sessionId，已跳过发送');
      return;
    }
    this.pendingForkSourceSessionId = sourceSessionId;
    this.webSocketService.sendMessage(
      'chat',
      JSON.stringify({
        action: 'fork_session',
        session_id: sourceSessionId,
      })
    );
  }

  /** session_forked：静默刷新历史列表并跳转到新 session */
  private handleSessionForked(raw: Record<string, unknown>): void {
    const newSessionId = String(raw['session_id'] ?? raw['sessionId'] ?? '').trim();
    const forkedFrom = String(
      raw['forked_from_session_id'] ?? raw['forkedFromSessionId'] ?? ''
    ).trim();
    if (
      this.pendingForkSourceSessionId &&
      forkedFrom &&
      forkedFrom !== this.pendingForkSourceSessionId
    ) {
      // 非本次请求的回执，忽略
      return;
    }
    this.pendingForkSourceSessionId = null;
    if (!newSessionId) {
      this.message.error('创建新会话失败：未返回 session_id');
      return;
    }
    this.message.success('已创建新会话');
    this.chatState.emitSessionForked({
      sessionId: newSessionId,
      forkedFromSessionId: forkedFrom || undefined,
    });
  }

  /**
   * 发送 continue-from-checkpoint（从指定 checkpoint 续跑）。
   * 前端本地轮次与 start-workflow 完全同链路（beginLocalWorkflowTurn → WorkflowStarted 绑 runId）；
   * 差异仅在：user 气泡文案取自所属 run 的原始 userInput，WS action 为 continue-from-checkpoint。
   */
  sendContinueFromCheckpoint(payload: {
    sessionId: string;
    runId: string;
    continueFrom: number;
    input?: string;
  }): void {
    if (!payload.sessionId || !payload.runId) {
      console.warn('[Checkpoint] sendContinueFromCheckpoint 缺少 sessionId 或 runId，已跳过发送', payload);
      return;
    }

    const draftText = this.findRunUserInput(payload.sessionId, payload.runId);
    this.lastSentInputMessage = draftText;
    this.lastSentPreviousSessionId = payload.sessionId;
    this.lastSentScope = this.chatState.getState().activeTab === 'task' ? 'project' : '';
    this.beginLocalWorkflowTurn({
      sessionId: payload.sessionId,
      draftText,
    });

    this.webSocketService.sendMessage(
      'chat',
      JSON.stringify({
        action: 'continue-from-checkpoint',
        run_id: payload.runId,
        session_id: payload.sessionId,
        continue_from: payload.continueFrom,
        input: payload.input ?? '',
      })
    );
  }

  /**
   * 本地开启一轮 workflow 对话（与 start-workflow / continue-from-checkpoint 共用）。
   * - setIsStreaming + beginDraft：驱动中止按钮、输入区流式态、user/agent 占位气泡
   * - 不预绑旧 runId：等内容侧 WorkflowStarted 再 attachRunIdToLatestMainPair，避免并入上一轮 timeline
   */
  private beginLocalWorkflowTurn(options: {
    sessionId: string | null | undefined;
    draftText: string;
    files?: Array<{ name: string; size: number; type: string; url?: string; preview?: string }>;
  }): void {
    this.chatState.setIsStreaming(true);
    this.sessionStreamStore.beginDraft({
      sessionId: options.sessionId ?? null,
      inputText: options.draftText,
      files: options.files,
    });
    this.chatState.emitScrollToBottom();
  }

  /** 查找指定 run 对应的用户原始输入（历史 / inflight / 当前 UI messages） */
  private findRunUserInput(sessionId: string, runId: string): string {
    if (!sessionId || !runId) return '';

    const key = toSessionKey(sessionId);
    const sources = [
      this.sessionStreamStore.historyBySession()[key],
      this.sessionStreamStore.inflightBySession()[key],
      this.chatState.getState().messages,
    ];
    for (const messages of sources) {
      const text = this.pickRunUserInputFromMessages(messages, runId);
      if (text) return text;
    }
    return '';
  }

  private pickRunUserInputFromMessages(
    messages: Array<{ role?: string; runId?: string; content?: string; messageType?: string }> | undefined,
    runId: string
  ): string {
    if (!messages?.length) return '';

    for (let i = messages.length - 1; i >= 0; i--) {
      const msg = messages[i];
      if (msg?.role === 'user' && msg.runId === runId && typeof msg.content === 'string') {
        const text = msg.content.trim();
        if (text) return text;
      }
    }

    for (let i = 0; i < messages.length; i++) {
      const msg = messages[i];
      if (msg?.role !== 'agent' || msg.runId !== runId) continue;
      for (let j = i - 1; j >= 0; j--) {
        const prev = messages[j];
        if (prev?.role === 'user' && typeof prev.content === 'string') {
          const text = prev.content.trim();
          if (text) return text;
        }
        if (prev?.role === 'agent') break;
      }
    }

    return '';
  }

  /** 标记主 agent HITL 已提交 */
  markHitlSubmitted(sessionId: string, hitlId: string, hitlState: import('@domain/workflow').WorkflowHitlState): void {
    this.workflowStreamStore.updateTimelineHitlItem(sessionId, hitlId, {
      ...hitlState,
      submitted: true,
    });
  }

  private async processFilesForMessages(
    files: File[]
  ): Promise<Array<{ name: string; size: number; type: string; url?: string; preview?: string }>> {
    const fileInfos: Array<{ name: string; size: number; type: string; url?: string; preview?: string }> = [];
    const filePromises = files.map(async (file) => {
      const fileInfo: { name: string; size: number; type: string; url?: string; preview?: string } = {
        name: file.name,
        size: file.size,
        type: file.type,
      };
      if (file.type.startsWith('image/')) {
        return new Promise<typeof fileInfo>((resolve) => {
          const reader = new FileReader();
          reader.onload = (e) => {
            fileInfo.preview = e.target?.result as string;
            resolve(fileInfo);
          };
          reader.onerror = () => resolve(fileInfo);
          reader.readAsDataURL(file);
        });
      }
      if (isVideoFile(file.type, file.name)) {
        const preview = await extractVideoFrame(file);
        fileInfo.preview = preview;
        fileInfo.url = URL.createObjectURL(file);
        return fileInfo;
      }
      if (isTxtFile(file.type, file.name)) {
        fileInfo.url = URL.createObjectURL(file);
        return fileInfo;
      }
      return fileInfo;
    });
    const processedFiles = await Promise.all(filePromises);
    fileInfos.push(...processedFiles);
    return fileInfos;
  }

  /**
   * 从 WS 消息中提取 event_index，并更新对应 workflow timeline 的 lastEventIndex。
   * 仅当该 workflowRunId 已在 store 中存在（由 WorkflowStarted 创建）时才更新，否则跳过。
   */
  private trackEventIndex(chunk: WsChunk): void {
    const eventIndex = chunk.event_index ?? chunk.eventIndex;
    if (eventIndex == null || typeof eventIndex !== 'number') return;

    const rawRunId = chunk.run_id ?? chunk.runId;
    // 解析 workflowRunId：优先 workflow_run_id，其次三段式 runId 的第三段，最后 runId 本身
    const workflowRunId =
      chunk.workflow_run_id ?? (rawRunId && rawRunId.split(':').length >= 3 ? rawRunId.split(':')[2] : undefined) ?? rawRunId;

    if (!workflowRunId) return;
    this.workflowStreamStore.updateLastEventIndex(workflowRunId, eventIndex);
  }

  /**
   * 接收 replay_events：按 runId 跨帧累加全部 payload，rAF 节流后用「当前已累积全集」重建 timeline。
   * 不再按「当前片」重建，避免 loop_execute pending 等上文在分片 flush 时丢失。
   */
  private handleReplayEvents(chunk: WsChunk): void {
    const sessionId = chunk.session_id ?? chunk.sessionId;
    const runId = chunk.run_id ?? chunk.runId;
    const eventIndex = chunk.event_index ?? chunk.eventIndex;
    const payload = chunk.payload;

    if (!sessionId || !runId || !Array.isArray(payload) || payload.length === 0) {
      return;
    }

    let entry = this.replayAccumByRunId.get(runId);
    if (!entry) {
      // 首包：冻结 reconnect 前 timeline，作为增量重连的 baseline（全集重建的 seed）
      const existingTimelines = this.workflowStreamStore.workflowBySession()[sessionId] ?? [];
      const existingTimeline = existingTimelines.find((t) => t.runId === runId) ?? null;
      entry = {
        sessionId,
        events: [],
        appliedCount: 0,
        latestEventIndex: undefined,
        baseline: existingTimeline
          ? {
              ...existingTimeline,
              steps: (existingTimeline.steps ?? []).map((s) => ({ ...s })),
              hitlItems: existingTimeline.hitlItems?.map((h) => ({ ...h })),
              checkpointItems: existingTimeline.checkpointItems?.map((c) => ({ ...c })),
              mainAgentReplySegments: existingTimeline.mainAgentReplySegments?.map((seg) => ({ ...seg })),
              prePlanSteps: existingTimeline.prePlanSteps?.map((p) => ({ ...p })),
            }
          : null,
      };
      this.replayAccumByRunId.set(runId, entry);
    }

    for (const item of payload) {
      entry.events.push(stripReplayEventPayload(item, this.replayImageCache));
    }
    if (typeof eventIndex === 'number') {
      entry.latestEventIndex = Math.max(entry.latestEventIndex ?? 0, eventIndex);
    }
    this.replayDirtyRunIds.add(runId);
    // 实时异步任务不单独推 CustomEvent，而是放在 replay payload 里。和历史一样只认本轮第一条。
    this.captureMailboxTurnFromReplay(sessionId, runId, entry.events);

    // 确保标记存在（即使还没 flush）
    this.markRunStreaming(runId);
    this.sessionStreamStore.bindRunSession(runId, sessionId);
    this.sessionStreamStore.setHistoryRunningRun(sessionId, runId);
    if (this.shouldActivateQueueRun(sessionId, runId)) {
      this.contextQueueStore.setActiveRunForSession(sessionId, runId);
    }

    // 安排下一帧 flush（幂等）——仅节流 patchState，不截断事件语义
    if (this.replayFlushRafId == null) {
      this.replayFlushRafId = requestAnimationFrame(() => {
        this.replayFlushRafId = null;
        this.flushReplayBuffer();
      });
    }
  }

  /**
   * 只把尚未 apply 的新片喂给 rebuild（resumeState 续跑 pending / stepMap）。
   * 服务端保证顺序到达；event_index 只作水位，不用于判跳号。
   */
  private flushReplayBuffer(): void {
    const dirtyRunIds = Array.from(this.replayDirtyRunIds);
    this.replayDirtyRunIds.clear();

    for (const runId of dirtyRunIds) {
      const entry = this.replayAccumByRunId.get(runId);
      if (!entry || entry.events.length === 0) continue;

      const { sessionId, events, latestEventIndex, baseline } = entry;
      const slice = events.slice(entry.appliedCount);
      if (slice.length === 0) continue;

      console.log('[handleReplayEvents] flush 增量回放', {
        sessionId,
        runId,
        latestEventIndex,
        appliedCount: entry.appliedCount,
        sliceCount: slice.length,
        eventCount: events.length,
        hasResume: !!entry.resumeState,
      });

      const seedMaps = {
        runToStepMap: entry.resumeState ? undefined : this.workflowStreamStore.runToStepMap(),
        runToPlanWorkflowMap: entry.resumeState ? undefined : this.workflowStreamStore.runToPlanWorkflowMap(),
        planBindingLookupMap: entry.resumeState ? undefined : this.workflowStreamStore.planBindingLookupMap(),
        existingSteps: entry.resumeState ? undefined : (baseline?.steps ?? []),
        resumeState: entry.resumeState,
      };

      const virtualRun = {
        runId,
        sessionId,
        status: 'running' as const,
        events: slice,
        createdAt: baseline?.createdAt ?? Math.floor(Date.now() / 1000),
      };

      try {
        const result = rebuildTimelineFromRun(virtualRun, sessionId, seedMaps);
        if (!result) continue;

        entry.resumeState = result.resumeState;
        entry.appliedCount = events.length;

        this.workflowStreamStore.applyAccumulatedReplayTimeline(
          sessionId,
          runId,
          result.timeline,
          baseline,
          latestEventIndex
        );
        this.workflowStreamStore.mergeRoutingMaps({
          runToStepMap: result.runToStepMap,
          runToPlanWorkflowMap: result.runToPlanWorkflowMap,
          planWorkflowToStepMap: result.planWorkflowToStepMap,
          stepToSessionMap: result.stepToSessionMap,
          planBindingLookupMap: result.planBindingLookupMap,
        });

        const replayedStatus = result.timeline.status;
        if (replayedStatus === 'completed' || replayedStatus === 'cancelled' || replayedStatus === 'error') {
          this.clearRunStreaming(runId);
          this.sessionStreamStore.setHistoryRunningRun(sessionId, null);
          this.contextQueueStore.clearActiveRunForSession(sessionId);
          // 终态后可释放该 run 的事件累加，避免长会话占内存
          this.clearReplayAccumulation(runId);
          this.releaseBackgroundFeedbackSnapshot(sessionId);
        }
      } catch (err) {
        // 单 run 重建失败不得中断本帧其它 run。
        // resumeState 可能已半更新，丢掉后续跑以免同一片重复 apply；下次用全集兜底。
        entry.resumeState = undefined;
        entry.appliedCount = 0;
        console.warn('[handleReplayEvents] rebuildTimelineFromRun failed', {
          sessionId,
          runId,
          eventCount: events.length,
          sliceCount: slice.length,
          err,
        });
      }
    }
  }

  /**
   * replay payload 里的 SessionRunTriggered 不经过单条事件处理。
   * 本轮累计事件的第一条是 mailbox 触发时，用它的 run_input 补用户气泡。
   * 历史 rundetail 已经写过同 runId 的用户消息时，store 会直接跳过，不会渲染第二遍。
   */
  private captureMailboxTurnFromReplay(sessionId: string, runId: string, events: unknown[]): void {
    if (!isMailboxSessionRunTriggeredEvent(events[0])) return;
    const raw = events[0] as Record<string, unknown>;
    const runInput = raw['run_input'] ?? raw['runInput'];
    if (typeof runInput !== 'string' || !runInput.trim()) return;
    const createdAt = raw['created_at'] ?? raw['createdAt'];
    this.sessionStreamStore.ensureMailboxTriggeredTurn(sessionId, runId, runInput, createdAt);
  }

  /**
   * 仅当 run 仍是当前会话的“最后一轮且运行中”时，才允许写入 ContextQueue active run。
   * 目的：避免重连回放/迟到事件把旧 run 误激活，导致后续发送误入 Queue。
   */
  private shouldActivateQueueRun(sessionId: string, runId: string): boolean {
    if (!sessionId || !runId) return false;

    // 优先使用 session-stream 的运行标记；若存在则必须严格匹配
    const runningRunId = this.sessionStreamStore.historyRunningRunIdBySession()[sessionId];
    if (runningRunId) {
      return runningRunId === runId;
    }

    // 其次使用 workflow timeline 判断“最后一轮 + running”
    const timelines = this.workflowStreamStore.workflowBySession()[sessionId] ?? [];
    if (timelines.length > 0) {
      const latest = timelines[timelines.length - 1];
      const target = timelines.find((timeline) => timeline.runId === runId);
      if (!target) return false;
      const isTargetRunning = target.status === 'running';
      return latest?.runId === runId && isTargetRunning;
    }

    // 最后兜底：仅当当前 run 在 live streaming 集合中
    return this.isRunActivelyStreaming(runId);
  }

  /** 只入队。套接字回调里不做解析，避免一条大消息占住 onmessage。 */
  private enqueueChatMessage(msg: unknown): void {
    this.chatMessageQueue.push(msg);
    this.scheduleChatMessageDrain();
  }

  private scheduleChatMessageDrain(): void {
    if (this.chatMessageDrainScheduled) return;
    this.chatMessageDrainScheduled = true;
    setTimeout(() => this.drainChatMessageQueue(), 0);
  }

  /**
   * 逐条处理实时消息。本条抛错只记录并继续；单次占用超过一帧则把剩余消息改到下一次任务，
   * 让浏览器先画出已经写入的 HITL，再处理后面的包。
   */
  private drainChatMessageQueue(): void {
    this.chatMessageDrainScheduled = false;
    const started = Date.now();
    while (this.chatMessageQueue.length > 0) {
      const msg = this.chatMessageQueue.shift();
      try {
        this.handleWsMessage(msg);
      } catch (err) {
        console.error('[AgentWsStream] 处理实时消息失败，已跳过本条并继续接收', err);
      }
      if (this.chatMessageQueue.length > 0 && Date.now() - started >= 16) {
        this.scheduleChatMessageDrain();
        return;
      }
    }
  }

  private handleWsMessage(msg: unknown): void {
    if (!msg || typeof msg !== 'object') return;
    if (!('event' in msg) && !('type' in msg)) return;
    const chunk = msg as WsChunk;

    // 统一提取 event_index 并更新对应 timeline 的水位
    this.trackEventIndex(chunk);

    const e = chunk.event;
    const msgType = chunk.type;

    if (e === 'AsyncJobRegistered' || e === 'AsyncJobUpdated') {
      this.handleAsyncJobEvent(chunk as Record<string, unknown>);
      return;
    }

    // 知识库审核状态实时更新
    if (e === 'ReviewStatusUpdated') {
      this.handleReviewStatusUpdated(chunk);
      return;
    }
    if (e === 'ReviewSessionSuperseded') {
      this.handleReviewSessionSuperseded(chunk);
      return;
    }

    // usermark：CustomEvent 侧信道，只发 Im，不进 timeline
    if (e === 'CustomEvent') {
      const raw = msg as Record<string, unknown>;
      const customEventName = chunk.customEvent ?? chunk.custom_event;
      const eventNameField = raw['event_name'] ?? raw['eventName'];
      if (customEventName === 'usermark' || eventNameField === 'usermark') {
        this.handleUserMarkCustomEvent(raw);
        return;
      }
    }

    // 上下文消息消费通知
    if (e === CONTEXT_QUEUE_PROTOCOL.EVENT_CONSUMED) {
      const raw = chunk as Record<string, unknown>;
      const runId = (raw['run_id'] ?? raw['runId']) as string | undefined;
      const rawIds = raw['consumed_ids'] ?? raw['consumedIds'];
      const itemIds = Array.isArray(rawIds)
        ? (rawIds as unknown[]).map(Number).filter((id) => !isNaN(id))
        : [];
      if (runId && itemIds.length > 0) {
        this.contextQueueStore.markConsumed(runId, itemIds);
      }
      return;
    }

    // 上下文消息列表（重连恢复）
    if (e === CONTEXT_QUEUE_PROTOCOL.EVENT_LIST) {
      this.handleContextMessageList(chunk as Record<string, unknown>);
      return;
    }

    // 上下文消息创建（服务端 WS 推送，权威数据来源）
    if (e === CONTEXT_QUEUE_PROTOCOL.EVENT_CREATED) {
      this.handleContextMessageCreated(chunk as Record<string, unknown>);
      return;
    }

    // 上下文消息更新（服务端 WS 推送）
    if (e === CONTEXT_QUEUE_PROTOCOL.EVENT_UPDATED) {
      this.handleContextMessageUpdated(chunk as Record<string, unknown>);
      return;
    }

    // 上下文消息删除（服务端 WS 推送）
    if (e === CONTEXT_QUEUE_PROTOCOL.EVENT_DELETED) {
      this.handleContextMessageDeleted(chunk as Record<string, unknown>);
      return;
    }

    // fork_session 成功回执（新会话落地后续再接，本期仅提示）
    if (e === 'session_forked') {
      this.handleSessionForked(chunk as Record<string, unknown>);
      return;
    }

    // fork_session 失败回执（仅匹配 pending 源 session，避免误伤其它 error）
    if (e === 'error' && this.pendingForkSourceSessionId) {
      const raw = chunk as Record<string, unknown>;
      const errSessionId = String(raw['session_id'] ?? raw['sessionId'] ?? '');
      if (errSessionId && errSessionId === this.pendingForkSourceSessionId) {
        const content = String(raw['content'] ?? '').trim() || '创建新会话失败';
        this.pendingForkSourceSessionId = null;
        this.message.error(content);
        return;
      }
    }

    // TestAgent 执行记录事件（设备执行计划弹窗用）
    // 路由到独立 store，与 workflow / chat session 流解耦
    if (e === 'TestAgentExecutionList' || e === 'TestAgentStart' || e === 'TestAgentStep' || e === 'TestAgentEnd') {
      this.handleTestAgentEvent(msg as Record<string, unknown>, e);
      return;
    }

    // 重连后批量回放历史事件
    if (e === 'replay_events') {
      this.captureReplaySnapshot(chunk);
      this.handleReplayEvents(chunk);
      return;
    }

    // 类型化消息（run/tool/model/step）：重连后服务端凭 type 字段区分消息种类
    if (!e && msgType) {
      this.handleTypedChunk(chunk, msgType);
      return;
    }

    if (!e) return;

    // 事件流中优先使用 run_id 作为子任务 run 标识；某些场景 runId(驼峰)可能是主 workflow run；
    // 若反过来取会导致多个子任务内容错误归并到同一个 tab。
    const runId = chunk.run_id ?? chunk.runId;
    const runIdForRouting = chunk.workflow_run_id ?? runId;
    const knownStepId = runIdForRouting ? this.workflowStreamStore.resolveStepByRunId(runIdForRouting) : undefined;
    const stepId = chunk.stepId ?? chunk.step_id ?? knownStepId;
    const customEventName = chunk.customEvent ?? chunk.custom_event;
    const workflowId = chunk.workflowId ?? chunk.workflow_id;
    const isPlanExecutorNodeStarted = this.isPlanExecutorNodeStartedEvent(e, customEventName);
    const isPlanExecutorNodeCompleted = this.isPlanExecutorNodeCompletedEvent(e, customEventName);
    const sessionId =
      isPlanExecutorNodeStarted || isPlanExecutorNodeCompleted
        ? this.resolvePlanEventSessionId(chunk, runIdForRouting, stepId, workflowId)
        : this.resolveChunkSessionId(chunk, runIdForRouting, stepId, workflowId);

    const snapshotRunId = chunk.workflow_run_id ?? runId;
    this.captureLiveSnapshot(sessionId, snapshotRunId, chunk, e);
    this.handleWorkflowChunk(chunk, e, sessionId, runId, stepId);
  }

  private captureReplaySnapshot(chunk: WsChunk): void {
    const sessionId = chunk.session_id ?? chunk.sessionId;
    const runId = chunk.run_id ?? chunk.runId;
    const payload = chunk.payload;
    if (!sessionId || !runId || !Array.isArray(payload)) return;
    for (const item of payload) {
      if (!item || typeof item !== 'object') continue;
      this.feedbackSnapshotCache.ingestLive(sessionId, runId, item as WorkflowHistoryRunEvent);
    }
  }

  private captureLiveSnapshot(sessionId: string | undefined, runId: string | undefined, chunk: WsChunk, eventName: string): void {
    if (!sessionId || !runId || !eventName) return;
    this.feedbackSnapshotCache.ingestLive(sessionId, runId, { ...chunk, event: eventName });
  }

  /** rundetail 之外的增量：只更新当前会话的 async job */
  private handleAsyncJobEvent(raw: Record<string, unknown>): void {
    const sessionId = String(raw['session_id'] ?? raw['sessionId'] ?? '').trim();
    const currentSessionId = this.chatState.getState().sessionId?.trim() ?? '';
    if (!sessionId || sessionId !== currentSessionId) return;
    const task = parseSessionAsyncTask(raw);
    if (!task) return;
    this.chatState.update({
      sessionAsyncTasks: upsertSessionAsyncTask(this.chatState.getState().sessionAsyncTasks, task),
    });
  }

  /**
   * 处理重连后服务端推送的类型化消息（type 字段）
   *
   * - run / tool / model：使用 workflow_run_id 作为所属 runId
   * - step：使用 run_id 作为所属 runId
   *
   * 收到任意一条此类消息即说明该 run 仍在运行中，
   * 因此刷新 historyRunningRunIdBySession，保持停止按钮可见，
   * 直到后续的 WorkflowCompleted/Error/Cancelled 将其清除。
   */
  private handleTypedChunk(chunk: WsChunk, msgType: string): void {
    let runId: string | undefined;

    if (msgType === 'run' || msgType === 'tool' || msgType === 'model') {
      runId = chunk.workflow_run_id ?? chunk.runId ?? chunk.run_id;
    } else if (msgType === 'step') {
      runId = chunk.run_id ?? chunk.runId;
    }

    if (!runId) return;
    this.markRunStreaming(runId);

    const sessionId = this.resolveChunkSessionId(chunk, runId, undefined, chunk.workflow_run_id);
    if (!sessionId) return;

    // 确保 runId→sessionId 映射已建立，后续 event 类消息可直接路由
    this.sessionStreamStore.bindRunSession(runId, sessionId);
    // 维持 inflight 标志，让 activeHasInflight() 持续返回 true
    this.sessionStreamStore.setHistoryRunningRun(sessionId, runId);
    // 同步 ContextQueueStore，刷新后 live 事件到来时保证 isQueueMode 正确（若尚未通过 replay 设置）
    if (!this.contextQueueStore.activeRunBySession()[sessionId] && this.shouldActivateQueueRun(sessionId, runId)) {
      this.contextQueueStore.setActiveRunForSession(sessionId, runId);
    }

    const thinkingContent = toThinkingText(chunk.content) ?? '';
    // SSE 流消息不再更新 thinking（thinking 仅由 WS 编排 agent 事件驱动）
  }

  // ---------------------------------------------------------------------------
  // TestAgent 执行记录事件（设备执行计划弹窗）
  // ---------------------------------------------------------------------------

  /**
   * 路由 TestAgent 4 类事件到 TestAgentExecutionStore
   *
   * 关键约束：
   * - 仅当事件 session_id 与当前订阅 sessionId 一致时才处理（避免切换 session 后旧推送污染）
   * - WS JSON 不经 HttpClientService 转换，所以字段全是 snake_case
   */
  private handleTestAgentEvent(msg: Record<string, unknown>, eventName: string): void {
    const eventSessionId = (msg['session_id'] as string | undefined) ?? (msg['sessionId'] as string | undefined);
    const subscribedSessionId = this.testAgentExecutionStore.sessionId();
    if (subscribedSessionId && eventSessionId !== subscribedSessionId) {
      // 不属于当前订阅 session（含 eventSessionId 缺失场景），丢弃
      return;
    }

    if (eventName === 'TestAgentExecutionList') {
      const results = (msg['results'] as RawTestAgentExecution[] | undefined) ?? [];
      this.testAgentExecutionStore.applyExecutionList(results);
      return;
    }

    if (eventName === 'TestAgentStart') {
      this.testAgentExecutionStore.upsertExecutionStart(msg as unknown as RawTestAgentExecution);
      return;
    }

    if (eventName === 'TestAgentStep') {
      const tesId = (msg['testagent_session_id'] as string | undefined) ?? (msg['testagentSessionId'] as string | undefined) ?? '';
      const xmindNodeId = (msg['xmind_node_id'] as string | undefined) ?? (msg['xmindNodeId'] as string | undefined) ?? '';
      if (!tesId || !xmindNodeId) return;
      this.testAgentExecutionStore.applyStepResult({
        sessionId: eventSessionId,
        testagentSessionId: tesId,
        xmindNodeId,
        success: !!msg['success'],
        description: msg['description'] as string | undefined,
        assertion: msg['assertion'] as string | undefined,
      });
      return;
    }

    if (eventName === 'TestAgentEnd') {
      const tesId = (msg['testagent_session_id'] as string | undefined) ?? (msg['testagentSessionId'] as string | undefined) ?? '';
      if (!tesId) return;
      this.testAgentExecutionStore.applyEnd({
        sessionId: eventSessionId,
        testagentSessionId: tesId,
        status: msg['status'] as string | undefined,
        success: msg['success'] as boolean | undefined,
        statistics: msg['statistics'] as Record<string, number> | undefined,
      });
      return;
    }
  }

  private resolveChunkSessionId(chunk: WsChunk, runId?: string, stepId?: string, planWorkflowId?: string): string | undefined {
    const directSessionId = chunk.sessionId ?? chunk.session_id;
    if (directSessionId) return directSessionId;

    if (stepId) {
      const mappedSession = this.workflowStreamStore.resolveSessionByStepId(stepId);
      if (mappedSession) return mappedSession;
    }

    if (runId) {
      const runSessionMap = this.sessionStreamStore.runSessionMap();
      const mappedSession = runSessionMap[runId];
      if (mappedSession) return mappedSession;
    }

    if (planWorkflowId) {
      const mappedStep = this.workflowStreamStore.resolveStepByPlanWorkflowId(planWorkflowId, stepId);
      if (mappedStep) {
        const mappedSession = this.workflowStreamStore.resolveSessionByStepId(mappedStep);
        if (mappedSession) return mappedSession;
      }
    }

    return undefined;
  }

  private resolvePlanEventSessionId(chunk: WsChunk, runId?: string, stepId?: string, planWorkflowId?: string): string | undefined {
    const mappedSession = this.resolveChunkSessionId(chunk, runId, stepId, planWorkflowId);
    if (mappedSession) return mappedSession;

    const activeSession = this.chatState.getState().sessionId;
    if (activeSession) return activeSession;

    if (this.newSessionId) return this.newSessionId;

    if (this.lastSentPreviousSessionId) return this.lastSentPreviousSessionId;

    return undefined;
  }

  private isPlanExecutorNodeStartedEvent(eventName?: string, customEventName?: string): boolean {
    return eventName === 'PlanExecutorNodeStarted' || customEventName === 'PlanExecutorNodeStarted';
  }

  private isPlanExecutorNodeCompletedEvent(eventName?: string, customEventName?: string): boolean {
    return eventName === 'PlanExecutorNodeCompleted' || customEventName === 'PlanExecutorNodeCompleted';
  }

  private resolvePlanDescription(chunk: WsChunk): string | undefined {
    const direct = chunk.planDescription ?? chunk.plan_description;
    if (typeof direct === 'string' && direct.trim() !== '') {
      return direct.trim();
    }

    const content = chunk.content;
    if (content && typeof content === 'object' && !Array.isArray(content)) {
      const record = content as Record<string, unknown>;
      const nested = record['plan_description'] ?? record['planDescription'];
      if (typeof nested === 'string' && nested.trim() !== '') {
        return nested.trim();
      }
    }

    if (typeof content === 'string') {
      const trimmed = content.trim();
      if (!trimmed) return undefined;

      try {
        const parsed = JSON.parse(trimmed) as Record<string, unknown>;
        const nested = parsed['plan_description'] ?? parsed['planDescription'];
        if (typeof nested === 'string' && nested.trim() !== '') {
          return nested.trim();
        }
      } catch {
        return undefined;
      }
    }

    return undefined;
  }

  private normalizeChunkText(content: unknown): string | undefined {
    return toPlainDisplayText(content, { preserveWhitespace: true });
  }

  private normalizeTerminalContent(content: unknown): string | undefined {
    return toMarkdownDisplayText(content, { preserveWhitespace: true });
  }

  /** Workflow 终态事件正文：优先 content，兜底 error / message 字段 */
  private resolveWorkflowTerminalContent(chunk: WsChunk): string | undefined {
    const fromContent = this.normalizeTerminalContent(chunk.content);
    if (fromContent) return fromContent;

    const raw = chunk as Record<string, unknown>;
    for (const key of ['error', 'message', 'detail', 'error_message', 'errorMessage'] as const) {
      const value = raw[key];
      if (typeof value === 'string' && value.trim() !== '') {
        return value.trim();
      }
    }
    return undefined;
  }

  /** 解析 RemoteAgentHITLRequest 事件中的二次确认（confirmation_requests） */
  private parseRemoteHitlConfirmations(
    rawEvent: Record<string, unknown>
  ): import('@domain/workflow').WorkflowHitlConfirmation[] {
    const rawConfirmations = rawEvent['confirmation_requests'] ?? rawEvent['confirmationRequests'];
    const arr = Array.isArray(rawConfirmations) ? (rawConfirmations as Record<string, unknown>[]) : [];
    return arr.map((c) => ({
      id: String(c['id'] ?? ''),
      toolName: String(c['tool_name'] ?? c['toolName'] ?? ''),
      message: c['message'] != null ? String(c['message']) : null,
      note: c['note'] != null ? String(c['note']) : null,
      confirmed: null,
      rejectNote: '',
    }));
  }

  /** 从 raw event 中解析 tools 数组 -> tool_call_id -> tool_name Map */
  private buildToolsMap(rawEvent: Record<string, unknown>): Map<string, { name: string; args?: unknown }> {
    const map = new Map<string, { name: string; args?: unknown }>();
    const tools = rawEvent['tools'];
    if (!Array.isArray(tools)) return map;
    for (const t of tools as Record<string, unknown>[]) {
      const id = String(t['tool_call_id'] ?? t['toolCallId'] ?? '');
      const name = String(t['tool_name'] ?? t['toolName'] ?? '');
      if (id) map.set(id, { name, args: t['tool_args'] ?? t['toolArgs'] });
    }
    return map;
  }

  private applySourceToolNames(
    schemas: Array<{ id?: string; sourceToolName?: string }>,
    toolsMap: Map<string, { name: string; args?: unknown }>
  ): void {
    for (const s of schemas) {
      if (s.id && toolsMap.has(s.id)) {
        s.sourceToolName = toolsMap.get(s.id)!.name;
      }
    }
  }

  /** 为 confirmation 注入 sourceToolName + toolArgs */
  private applyConfirmToolsInfo(
    confirmations: Array<{ id: string; sourceToolName?: string; toolArgs?: unknown }>,
    toolsMap: Map<string, { name: string; args?: unknown }>
  ): void {
    for (const c of confirmations) {
      const info = toolsMap.get(c.id);
      if (info) {
        c.sourceToolName = info.name;
        c.toolArgs = info.args;
      }
    }
  }

  /** 解析 RemoteAgentHITLRequest 事件中的输出审核（output_review_requests） */
  private parseRemoteHitlOutputReviews(rawEvent: Record<string, unknown>): import('@domain/workflow').WorkflowHitlOutputReview[] {
    const raw = rawEvent['output_review_requests'] ?? rawEvent['outputReviewRequests'];
    const arr = Array.isArray(raw) ? (raw as Record<string, unknown>[]) : [];
    return arr.map((r) => ({
      id: String(r['id'] ?? ''),
      message: String(r['message'] ?? ''),
      isPostExecution: !!(r['is_post_execution'] ?? r['isPostExecution']),
      approved: null,
    }));
  }
  /** 解析 RemoteAgentHITLRequest 事件中的选择题（user_feedback_schema） */
  private parseRemoteHitlFeedbackSchemas(
    rawEvent: Record<string, unknown>
  ): import('@domain/workflow').WorkflowHitlFeedbackSchema[] {
    const rawFeedback = rawEvent['user_feedback_schema'] ?? rawEvent['userFeedbackSchema'];
    const feedbackArr = Array.isArray(rawFeedback) ? (rawFeedback as Record<string, unknown>[]) : [];
    return feedbackArr.map((fb) => {
      const rawOptions = (fb['options'] as Record<string, unknown>[] | undefined) ?? [];
      return {
        question: String(fb['question'] ?? ''),
        header: String(fb['header'] ?? ''),
        multiSelect: !!(fb['multi_select'] ?? fb['multiSelect']),
        selectedOptions: (fb['selected_options'] ?? fb['selectedOptions']) as string[] | null,
        allowFreeText: !!(fb['allow_free_text'] ?? fb['allowFreeText']),
        options: rawOptions.map((o) => ({
          ...resolveHitlOptionLabel(o['label'], o['description']),
          selected: !!o['selected'],
        })),
        id: fb['id'] != null ? String(fb['id']) : undefined,
      };
    });
  }

  /** 解析 RemoteAgentHITLRequest 事件中的填空题（user_input_schema） */
  private parseRemoteHitlInputSchemas(
    rawEvent: Record<string, unknown>
  ): import('@domain/workflow').WorkflowHitlInputSchema[] {
    const rawInput = rawEvent['user_input_schema'] ?? rawEvent['userInputSchema']
      ?? rawEvent['user_input_fields'] ?? rawEvent['userInputFields'];
    const inputArr = Array.isArray(rawInput) ? (rawInput as Record<string, unknown>[]) : [];
    return inputArr.map((inp) => ({
      name: String(inp['fieldName'] ?? inp['field_name'] ?? inp['name'] ?? ''),
      fieldType: String(inp['field_type'] ?? inp['fieldType'] ?? 'str'),
      description: String(inp['fieldDescription'] ?? inp['field_description'] ?? inp['description'] ?? ''),
      value: inp['value'] != null ? String(inp['value']) : null,
    }));
  }

  private resolveToolPayload(chunk: WsChunk): {
    toolCallId?: string;
    toolName?: string;
    toolArgs?: unknown;
    metricsDuration?: unknown;
    result?: unknown;
    images?: import('@domain/workflow').WorkflowToolCallImage[];
  } {
    const raw = chunk as Record<string, unknown>;
    const nested = raw['tool'];
    const tool = nested && typeof nested === 'object' && !Array.isArray(nested) ? (nested as Record<string, unknown>) : {};

    const toolCallId = tool['tool_call_id'] ?? tool['toolCallId'] ?? raw['tool_call_id'] ?? raw['toolCallId'];
    const toolName = tool['tool_name'] ?? tool['toolName'] ?? raw['tool_name'] ?? raw['toolName'];
    const toolArgs = tool['tool_args'] ?? tool['toolArgs'] ?? raw['tool_args'] ?? raw['toolArgs'];
    const metrics = tool['metrics'] && typeof tool['metrics'] === 'object' ? (tool['metrics'] as Record<string, unknown>) : {};
    const metricsDuration = metrics['duration'] ?? raw['duration'];
    const result = tool['result'] ?? raw['result'];

    // 解析 images 字段（兼容老格式 content 和新格式 url/filepath+altText）
    const rawImages = tool['images'] ?? raw['images'];
    let images: import('@domain/workflow').WorkflowToolCallImage[] | undefined;
    if (Array.isArray(rawImages) && rawImages.length > 0) {
      images = rawImages
        .filter((img: unknown) => img && typeof img === 'object')
        .map((img: Record<string, unknown>) => {
          const id = typeof img['id'] === 'string' ? img['id'] : '';
          const content = typeof img['content'] === 'string' ? img['content'] : undefined;
          const contentOmitted = img['contentOmitted'] === true;
          const contentBytes = typeof img['contentBytes'] === 'number' ? img['contentBytes'] : 0;
          const mimeType =
            typeof img['mimeType'] === 'string' ? img['mimeType'] : typeof img['mime_type'] === 'string' ? img['mime_type'] : 'image/png';
          const url = typeof img['url'] === 'string' ? img['url'] : undefined;
          const filepath = typeof img['filepath'] === 'string' ? img['filepath'] : typeof img['file_path'] === 'string' ? img['file_path'] : undefined;
          const altText = typeof img['altText'] === 'string' ? img['altText'] : typeof img['alt_text'] === 'string' ? img['alt_text'] : undefined;
          // 根据字段存在性和格式推断 source：有 filepath 为 workspace，有 url 且匹配 URL 格式 为 url，否则为 workspace
          let source: 'workspace' | 'url' | undefined;
          if (filepath) {
            source = 'workspace';
          } else if (url && /^(https?:|data:|blob:|\/\/)/i.test(url)) {
            source = 'url';
          } else if (url) {
            source = 'workspace';
          }
          return { id, content, mimeType, url, filepath, source, altText, contentOmitted, contentBytes };
        })
        .filter((img) => img.content || img.url || img.filepath || img.contentOmitted);
      if (images.length === 0) images = undefined;
    }
    stashParsedToolImages(
      String(raw['run_id'] ?? raw['runId'] ?? ''),
      typeof toolCallId === 'string' ? toolCallId : '',
      images,
      this.replayImageCache,
    );

    return {
      toolCallId: typeof toolCallId === 'string' ? toolCallId : undefined,
      toolName: typeof toolName === 'string' ? toolName : undefined,
      toolArgs,
      metricsDuration,
      result,
      images,
    };
  }

  private resolveRunType(eventName: string): 'run' | 'team' {
    return eventName.startsWith('Team') ? 'team' : 'run';
  }

  /** 解析任务 title（agentName 优先）和 subtitle（stepName） */
  private resolveTaskTitle(chunk: WsChunk, eventName: string): { title?: string; subtitle?: string } {
    const agentName = chunk.agent_name ?? chunk.agentName ?? chunk.team_name ?? chunk.teamName;
    const stepNameRaw = (chunk as Record<string, unknown>)['step_name'] ?? (chunk as Record<string, unknown>)['stepName'];
    const title =
      typeof agentName === 'string' && agentName.trim() !== '' ? agentName.trim() : eventName.startsWith('Team') ? 'Team' : undefined;
    const subtitle = typeof stepNameRaw === 'string' && stepNameRaw.trim() !== '' ? stepNameRaw.trim() : undefined;
    return { title, subtitle };
  }

  private isDefinedDisplayEvent(eventName: string): boolean {
    return (
      eventName === RUN_EVENTS.WorkflowStarted ||
      eventName === RUN_EVENTS.StepStarted ||
      eventName === RUN_EVENTS.StepCompleted ||
      eventName === RUN_EVENTS.RunStarted ||
      eventName === RUN_EVENTS.TeamRunStarted ||
      eventName === RUN_EVENTS.RunContent ||
      eventName === RUN_EVENTS.TeamRunContent ||
      eventName === RUN_EVENTS.RunCompleted ||
      eventName === RUN_EVENTS.TeamRunCompleted ||
      eventName === RUN_EVENTS.RunError ||
      eventName === RUN_EVENTS.TeamRunError ||
      eventName === RUN_EVENTS.RunCancelled ||
      eventName === RUN_EVENTS.TeamRunCancelled ||
      eventName === RUN_EVENTS.ToolCallStarted ||
      eventName === RUN_EVENTS.ToolCallCompleted ||
      eventName === RUN_EVENTS.TeamToolCallStarted ||
      eventName === RUN_EVENTS.TeamToolCallCompleted ||
      eventName === RUN_EVENTS.WorkflowCompleted ||
      eventName === RUN_EVENTS.WorkflowCancelled ||
      eventName === RUN_EVENTS.WorkflowError ||
      eventName === RUN_EVENTS.HILError ||
      eventName === RUN_EVENTS.ReconnectError ||
      eventName === RUN_EVENTS.Error
    );
  }

  private handleWorkflowChunk(chunk: WsChunk, eventName: string, sessionId?: string, runId?: string, stepId?: string): void {
    const createdAt = chunk.createdAt ?? chunk.created_at;
    const customEventName = chunk.customEvent ?? chunk.custom_event;
    const stepName = chunk.stepName ?? chunk.step_name;
    const stepIndex = chunk.stepIndex ?? chunk.step_index;
    const workflowId = chunk.workflowId ?? chunk.workflow_id;
    const workflowName = chunk.workflowName ?? chunk.workflow_name;
    const agentId = chunk.agentId ?? chunk.agent_id;
    const agentName = chunk.agentName ?? chunk.agent_name;
    const streamToMainChat = isStreamToMainChat(chunk.metadata);
    const planDescription = this.resolvePlanDescription(chunk);
    const textContent = this.normalizeChunkText(chunk.content);
    const reasoningContent = this.normalizeChunkText(chunk.reasoning_content ?? chunk.reasoningContent);
    const terminalContent = this.resolveWorkflowTerminalContent(chunk);

    // TaskInfo 事件：直播流开始 / 结束，session_id 和 run_id 在 info 字段内
    // stream 为流身份 key（一个 run 可对应多个 stream），缺失则跳过
    if (eventName === 'TaskInfo') {
      const mode = chunk.mode;
      const info = chunk.info;
      const infoRunId = info?.run_id;
      const infoSessionId = info?.session_id;
      const infoStream = info?.stream;
      const infoLabel = info?.label || undefined;
      if (infoStream && infoSessionId) {
        if (mode === 'start') {
          const url = `${environment.serverHost}/rtc/v1/whep/?app=live&stream=${infoStream}`;
          this.taskInfoStreamService.setLive(infoStream, infoSessionId, infoRunId, url, infoLabel);
        } else if (mode === 'stop') {
          const videoUrl = info?.video_url;
          if (videoUrl) {
            this.taskInfoStreamService.setVideo(infoStream, infoSessionId, infoRunId, videoUrl, infoLabel);
          } else {
            // stop 但无录像 → 流异常中断，不重连直播流
            this.taskInfoStreamService.setError(infoStream, infoSessionId, infoRunId, infoLabel);
          }
        }
      }
      return;
    }

    // 异步任务在 WorkflowStarted 之前推送：用 run_input 补用户气泡，并标「异步任务」
    if (isMailboxSessionRunTriggeredEvent(chunk)) {
      const raw = chunk as Record<string, unknown>;
      const targetSessionId = sessionId || this.chatState.getState().sessionId || '';
      const targetRunId = (typeof runId === 'string' && runId) || String(raw['run_id'] ?? raw['runId'] ?? '');
      const runInput = String(raw['run_input'] ?? raw['runInput'] ?? '');
      if (!targetSessionId || !targetRunId || targetRunId.includes(':') || !runInput.trim()) return;
      this.sessionStreamStore.bindRunSession(targetRunId, targetSessionId);
      this.sessionStreamStore.ensureMailboxTriggeredTurn(targetSessionId, targetRunId, runInput, createdAt);
      return;
    }

    if (eventName === RUN_EVENTS.WorkflowStarted) {
      // 携带 stepId 的 WorkflowStarted 是子 workflow 启动事件，不在主流程处理
      // runId 格式为 "planId:selfRunId"（包含冒号）时也是子 workflow，跳过
      if (stepId || (runId && runId.includes(':'))) return;
      this.markRunStreaming(runId);
      this.handleRunStarted(chunk, sessionId, runId);
      if (sessionId && runId) {
        // 本地草稿已由 handleRunStarted 绑定；没有草稿时（posthook）按该 session 补 agent 占位
        this.sessionStreamStore.ensureAutoStartedAgentPlaceholder(sessionId, runId, createdAt);
        this.workflowStreamStore.upsertWorkflowStart({
          sessionId,
          runId,
          workflowId,
          workflowName,
          createdAt,
        });
      }
      return;
    }

    // CustomEvent: PlanUpdated -> 将 goal 作为任务理解内容，steps 作为计划内容，记录 plan_id→agent_id 映射
    if (eventName === 'CustomEvent' && customEventName === 'PlanUpdated') {
      if (!sessionId) return;
      const goal = (chunk as Record<string, unknown>)['goal'];
      const rawSteps = (chunk as Record<string, unknown>)['steps'];
      // 后端 PlanUpdated.steps 常用 step_id（与 PlanExecutor.plan_id 对齐）；兼容 plan_id
      const planUpdatedSteps = Array.isArray(rawSteps)
        ? (rawSteps as Record<string, unknown>[]).map((s) => ({
            plan_id: String(s['plan_id'] ?? s['planId'] ?? s['step_id'] ?? s['stepId'] ?? ''),
            agent_id: String(s['agent_id'] ?? s['agentId'] ?? ''),
            description: String(s['description'] ?? ''),
            status: String(s['status'] ?? ''),
            depends_on: String(s['depends_on'] ?? s['dependsOn'] ?? ''),
          }))
        : [];
      this.workflowStreamStore.handlePlanUpdatedEvent({
        sessionId,
        runId,
        stepId,
        stepName: stepName ?? chunk.step_name,
        stepIndex,
        goal: typeof goal === 'string' ? goal : undefined,
        steps: planUpdatedSteps,
        createdAt,
      });
      return;
    }

    // CustomEvent: file_download -> 将下载文件列表附加到 execute_plan 步骤
    // 后端 event_name 字段为 "file_download"，custom_event 可能为空
    const eventNameField = (chunk as Record<string, unknown>)['event_name'] ?? (chunk as Record<string, unknown>)['eventName'];
    if (eventName === 'CustomEvent' && (customEventName === 'file_download' || eventNameField === 'file_download')) {
      if (!sessionId) return;
      const payload = (chunk as Record<string, unknown>)['payload'] as Record<string, unknown> | undefined;
      const rawFiles = payload?.['files'] ?? (chunk as Record<string, unknown>)['files'];
      const expiresAtRaw = payload?.['expires_at'] ?? payload?.['expiresAt'];
      const globalExpiresAt = typeof expiresAtRaw === 'number' ? expiresAtRaw : undefined;
      const files = Array.isArray(rawFiles)
        ? (rawFiles as Array<Record<string, unknown>>)
            .filter((f) => typeof f['url'] === 'string' && typeof f['name'] === 'string')
            .map((f) => {
              const fileExpiresAt = f['expires_at'] ?? f['expiresAt'];
              return {
                url: String(f['url']),
                name: String(f['name']),
                expiresAt: typeof fileExpiresAt === 'number' ? fileExpiresAt : globalExpiresAt,
              };
            })
        : [];
      if (files.length > 0) {
        // 子 agent 事件（runId 含 ":"）的 stepId 是内部步骤 ID，对不上主流程，不传 stepId，直接归属 execute_plan
        const isChildAgent = runId ? runId.includes(':') : false;
        this.workflowStreamStore.attachDownloadFiles({
          sessionId,
          runId,
          stepId: isChildAgent ? undefined : stepId,
          files,
          createdAt,
        });
      }
      return;
    }

    if (this.isPlanExecutorNodeStartedEvent(eventName, customEventName) && workflowId) {
      // plan_description 可能为空字符串：仍应建卡（可用 plan_id / 后续 PlanUpdated 回填标题）
      if (!sessionId) {
        return;
      }

      // 首个 PlanExecutorNodeStarted：先 flush 被 buffer 的 loop_execute StepStarted/StepCompleted，
      // 保证 UI 中任务执行步骤出现在任务卡片列表之前
      // HITL 流程后 stepId 可能改变，因此精确匹配失败时回退到同 session 未 flush 的条目
      if (stepId) {
        let pending = this.pendingLoopExecuteByStepId.get(stepId);
        if (!pending || pending.flushed) {
          // stepId 精确匹配失败或已 flush，尝试找同 session 的未 flush 条目
          for (const [, entry] of this.pendingLoopExecuteByStepId) {
            if (!entry.flushed && entry.startArgs.sessionId === sessionId) {
              pending = entry;
              break;
            }
          }
        }
        if (pending && !pending.flushed) {
          pending.flushed = true;
          this.workflowStreamStore.upsertStepStart(pending.startArgs);
          const pendingCompletion = pending.completionArgs;
          if (pendingCompletion) {
            this.workflowStreamStore.upsertStepCompletion(pendingCompletion);
          }
        }
      }

      const rawPlanId = (chunk as Record<string, unknown>)['plan_id'] ?? (chunk as Record<string, unknown>)['planId'];
      const planId = typeof rawPlanId === 'string' ? rawPlanId : undefined;
      // 必须挂到主 workflow run：chunk.run_id 在部分场景是子 run / 嵌套 id，
      // 多轮复用 stepId 时若用错会把卡片写进上一轮 timeline
      const parentWorkflowRunId =
        chunk.workflow_run_id
        ?? (typeof (chunk as Record<string, unknown>)['workflowRunId'] === 'string'
          ? ((chunk as Record<string, unknown>)['workflowRunId'] as string)
          : undefined)
        ?? (runId && !runId.includes(':') ? runId : undefined);

      this.workflowStreamStore.upsertPlanTaskCardStart({
        sessionId,
        runId: parentWorkflowRunId,
        stepId,
        stepName: 'execute_plan',
        stepIndex,
        planWorkflowId: workflowId,
        planDescription,
        planId,
        createdAt,
      });
      return;
    }

    // PlanExecutorNodeCompleted -> plan 节点执行完成
    // nodeStatus 为 "failed" 时，根据 planId + remoteRunId 找到对应子任务 tab 标记为失败
    if (this.isPlanExecutorNodeCompletedEvent(eventName, customEventName)) {
      const raw = chunk as Record<string, unknown>;
      const nodeStatus = raw['nodeStatus'] ?? raw['node_status'];
      // 仅处理 failed 场景
      if (nodeStatus !== 'failed') return;

      const rawPlanId = raw['plan_id'] ?? raw['planId'];
      const planId = typeof rawPlanId === 'string' ? rawPlanId.trim() : undefined;
      const rawRemoteRunId = raw['remoteRunId'] ?? raw['remote_run_id'];
      const remoteRunId = typeof rawRemoteRunId === 'string' ? rawRemoteRunId.trim() : undefined;

      if (!sessionId || !planId || !remoteRunId) return;

      const parentWorkflowRunId =
        chunk.workflow_run_id
        ?? (typeof raw['workflowRunId'] === 'string' ? (raw['workflowRunId'] as string) : undefined)
        ?? (runId && !runId.includes(':') ? runId : undefined);

      this.workflowStreamStore.markPlanTaskTabFailed({
        sessionId,
        planId,
        remoteRunId,
        workflowRunId: parentWorkflowRunId,
        createdAt,
      });
      return;
    }

    // StepExecutorPaused -> 主 agent HITL 创建（与 replay / 历史 rebuildTimelineFromRun 共用 parseExecutorHitlRequirement）
    // executor_requirements 中可能包含多个 item，每个 item 代表一次独立的 HITL 交互
    // 此处仅负责创建 HITL 组件（按 executorId 去重），不修改已有组件状态
    // 状态更新由后续的 UserResponseRecorded 事件负责
    if (eventName === 'StepExecutorPaused') {
      if (!sessionId || !runId) return;
      const rawRequirements =
        (chunk as Record<string, unknown>)['executor_requirements'] ?? (chunk as Record<string, unknown>)['executorRequirements'];
      const requirements = Array.isArray(rawRequirements) ? (rawRequirements as Record<string, unknown>[]) : [];
      const rawStepRequirements =
        (chunk as Record<string, unknown>)['step_requirements'] ?? (chunk as Record<string, unknown>)['stepRequirements'];
      const parsedStepReqs = Array.isArray(rawStepRequirements) ? (rawStepRequirements as unknown[]) : [chunk];

      const allParsed = requirements.map((item, idx) => parseExecutorHitlRequirement(item, idx));

      // 所有未回答的 requirements 创建为可交互的 HITL item
      const unansweredReqs = allParsed.filter((r) => !r.answered);
      if (unansweredReqs.length > 0) {
        this.workflowStreamStore.setTimelineHitl(sessionId, {
          sessionId,
          runId,
          hitlType: 'main',
          requirements: unansweredReqs,
          rawStepRequirements: parsedStepReqs,
          submitted: false,
        }, createdAt);
      }

      // 已回答的 requirements 也创建为已提交状态的 HITL item（首次出现时）
      const answeredReqs = allParsed.filter((r) => r.answered);
      if (answeredReqs.length > 0) {
        this.workflowStreamStore.setTimelineHitl(sessionId, {
          sessionId,
          runId,
          hitlType: 'main',
          requirements: answeredReqs,
          rawStepRequirements: parsedStepReqs,
          submitted: true,
        }, createdAt);
      }
      return;
    }

    // UserSteerMessage -> 动态上下文队列
    if (eventName === 'CustomEvent' && customEventName === 'UserSteerMessage') {
      if (!sessionId) return;
      const agentRunId = (chunk.run_id ?? chunk.runId ?? runId) as string | undefined;
      if (!agentRunId) return;
      const steerMessages = extractSteerMessagesFromPayload((chunk as Record<string, unknown>)['payload']);
      if (!steerMessages.length) return;

      if (agentRunId.includes(':') && !streamToMainChat) {
        this.workflowStreamStore.appendSubTaskSteerMessages({
          sessionId,
          taskRunId: agentRunId,
          steerMessages,
          createdAt,
        });
        return;
      }

      if (!isMainAgentRun(agentId, agentName, agentRunId, chunk.metadata)) return;
      const workflowRunId = (chunk as Record<string, unknown>)['workflow_run_id'] as string | undefined;
      this.workflowStreamStore.appendMainAgentSteerMessages({
        sessionId,
        runId: workflowRunId ?? agentRunId,
        steerMessages,
        createdAt,
      });
      return;
    }

    // UserResponseRecorded -> 主 agent HITL 状态更新
    // 将 user_responses 中每个 item 的 id 匹配已有的 HITL 组件，更新为已回答状态
    if (eventName === 'CustomEvent' && customEventName === 'UserResponseRecorded') {
      if (!sessionId) return;
      const rawEvent = chunk as Record<string, unknown>;
      const userResponses = (rawEvent['user_responses'] ?? rawEvent['userResponses']) as Record<string, unknown>[] | undefined;
      if (!Array.isArray(userResponses) || userResponses.length === 0) return;
      this.workflowStreamStore.applyUserResponseRecorded(sessionId, userResponses);
      return;
    }

    // RemoteAgentHITLRequest -> 子 agent HITL 创建
    if (eventName === 'CustomEvent' && customEventName === 'RemoteAgentHITLRequest') {
      if (!sessionId) return;
      const rawEvent = chunk as Record<string, unknown>;
      const hitlId = String(rawEvent['hitl_id'] ?? rawEvent['hitlId'] ?? '');
      if (!hitlId) return;

      // external_execution=true：服务端外部审核，前端仅展示等待提示
      const externalExecution = rawEvent['external_execution'] === true || rawEvent['externalExecution'] === true;
      if (externalExecution) {
        this.workflowStreamStore.setTimelineHitl(sessionId, {
          sessionId,
          runId: runId ?? '',
          hitlType: 'remote',
          remoteHitlId: hitlId,
          requirements: [],
          rawStepRequirements: [],
          submitted: false,
          externalExecution: true,
        }, createdAt);
        return;
      }



      // 解析选择题、填空题、二次确认、输出审核
      const feedbackSchemas = this.parseRemoteHitlFeedbackSchemas(rawEvent);
      const inputSchemas = this.parseRemoteHitlInputSchemas(rawEvent);
      const confirmationRequests = this.parseRemoteHitlConfirmations(rawEvent);
      const outputReviewRequests = this.parseRemoteHitlOutputReviews(rawEvent);
      if (feedbackSchemas.length === 0 && inputSchemas.length === 0 && confirmationRequests.length === 0 && outputReviewRequests.length === 0) return;

      // 注入 sourceToolName + toolArgs
      const toolsMap = this.buildToolsMap(rawEvent);
      this.applySourceToolNames(feedbackSchemas, toolsMap);
      this.applySourceToolNames(inputSchemas, toolsMap);
      this.applyConfirmToolsInfo(confirmationRequests, toolsMap);
      const requirement: import('@domain/workflow').WorkflowHitlRequirement = {
        executorId: hitlId,
        raw: rawEvent,
        feedbackSchemas,
        inputSchemas,
        confirmationRequests: confirmationRequests.length > 0 ? confirmationRequests : undefined,
        outputReviewRequests: outputReviewRequests.length > 0 ? outputReviewRequests : undefined,
        answered: false,
        originalIndex: 0,
      };
      this.workflowStreamStore.setTimelineHitl(sessionId, {
        sessionId,
        runId: runId ?? '',
        hitlType: 'remote',
        remoteHitlId: hitlId,
        requirements: [requirement],
        rawStepRequirements: [],
        submitted: false,
      }, createdAt);
      return;
    }

    // RemoteAgentHITLResumed -> 子 agent HITL 状态更新（已提交回显）
    // 用 hitl_id 匹配已有 HITL 组件，更新为已回答状态（转化为问题+答案回显）
    if (eventName === 'CustomEvent' && customEventName === 'RemoteAgentHITLResumed') {
      if (!sessionId) return;
      const rawEvent = chunk as Record<string, unknown>;
      const hitlId = String(rawEvent['hitl_id'] ?? rawEvent['hitlId'] ?? '');
      if (!hitlId) return;
      this.workflowStreamStore.applyRemoteHitlResumed(sessionId, hitlId, rawEvent);
      return;
    }

    // CustomEvent: RunCancelled -> 用户发起取消后后端立即回推的确认事件
    // 立即解锁输入框（不等待 WorkflowCancelled），并记录该 run 为"已取消"以过滤后续残余事件
    if (eventName === 'CustomEvent' && customEventName === 'RunCancelled') {
      if (!sessionId || !runId) return;
      const workflowRunId = (chunk as Record<string, unknown>)['workflow_run_id'] as string | undefined;
      const runIdParts = runId.split(':');
      const workflowRunIdFromParts = runIdParts.length >= 3 ? runIdParts[2] : undefined;
      const mainRunIdForCancel = workflowRunId ?? workflowRunIdFromParts;
      const cancelKeys = Array.from(
        new Set(
          [runId, mainRunIdForCancel]
            .filter((id): id is string => !!id)
            .map((id) => `${sessionId}:${id}`)
        )
      );
      if (cancelKeys.some((key) => this.cancelledRunIds.has(key))) {
        return;
      }
      for (const key of cancelKeys) {
        this.cancelledRunIds.add(key);
      }
      const userDisplayName = String(
        (chunk as Record<string, unknown>)['user_display_name'] ?? (chunk as Record<string, unknown>)['userDisplayName'] ?? ''
      );
      // 立即终结 workflow timeline（status -> 'cancelled'），停止 loading 动画和 rail 动画
      this.clearRunStreaming(runId);
      this.workflowStreamStore.finalizeWorkflow({
        sessionId,
        runId,
        status: 'cancelled',
        createdAt,
      });
      // isStreaming: true -> false 时 lastIsStreaming 监听会负责滚底，无需在此重复触发
      this.sessionStreamStore.cancelMainRun(sessionId, runId, userDisplayName || undefined);
      if (sessionId) {
        this.contextQueueStore.clearActiveRunForSession(sessionId);
      }
      this.newSessionId = null;
      return;
    }

    // CustomEvent: WorkflowCheckpointCreated -> 主 agent 内容流插入 checkpoint 卡片（按到达顺序）
    if (eventName === 'CustomEvent' && customEventName === 'WorkflowCheckpointCreated') {
      if (!sessionId || !runId) return;
      const raw = chunk as Record<string, unknown>;
      const nested =
        raw['content'] && typeof raw['content'] === 'object' && !Array.isArray(raw['content'])
          ? (raw['content'] as Record<string, unknown>)
          : raw['payload'] && typeof raw['payload'] === 'object' && !Array.isArray(raw['payload'])
            ? (raw['payload'] as Record<string, unknown>)
            : undefined;
      const checkpointKey = String(
        raw['checkpoint_key'] ?? raw['checkpointKey'] ?? nested?.['checkpoint_key'] ?? nested?.['checkpointKey'] ?? ''
      );
      if (!checkpointKey) return;
      const sourceAgentRunId = String(
        raw['source_agent_run_id'] ??
          raw['sourceAgentRunId'] ??
          nested?.['source_agent_run_id'] ??
          nested?.['sourceAgentRunId'] ??
          ''
      );
      this.workflowStreamStore.handleCheckpointCreated({
        sessionId,
        runId,
        checkpointKey,
        createdAt,
        messageIndex:
          Number(raw['message_index'] ?? raw['messageIndex'] ?? nested?.['message_index'] ?? nested?.['messageIndex'] ?? 0) ||
          0,
        continueFrom:
          Number(raw['continue_from'] ?? raw['continueFrom'] ?? nested?.['continue_from'] ?? nested?.['continueFrom'] ?? 0) ||
          0,
        status: String(
          raw['checkpoint_status'] ??
            raw['checkpointStatus'] ??
            nested?.['checkpoint_status'] ??
            nested?.['checkpointStatus'] ??
            ''
        ),
        sourceAgentRunId: sourceAgentRunId || undefined,
        stepId,
      });
      return;
    }

    if (!sessionId) return;

    // 已收到 RunCancelled 自定义事件的 run，过滤其后续残余的 agent 内容/步骤事件。
    // WorkflowCancelled/WorkflowCompleted/WorkflowError 是顶层终态事件，仍允许通过以正确终结状态。
    // 优先取 workflow_run_id（双冒号等嵌套格式已由后端提取）；
    // 三段式 runId (planId:selfRunId:workflowRunId) 取第三段作为 workflowRunId；
    // 两段式或无冒号时无法确定归属 workflow，不做取消过滤，让事件正常归属处理。
    const workflowRunId = (chunk as Record<string, unknown>)['workflow_run_id'] as string | undefined;
    const runIdParts = runId?.split(':');
    const workflowRunIdFromParts = runIdParts && runIdParts.length >= 3 ? runIdParts[2] : undefined;
    const mainRunIdForCancel = workflowRunId ?? workflowRunIdFromParts;
    if (
      (mainRunIdForCancel && this.cancelledRunIds.has(`${sessionId}:${mainRunIdForCancel}`)) ||
      (runId && this.cancelledRunIds.has(`${sessionId}:${runId}`))
    ) {
      const isTerminalEvent =
        eventName === RUN_EVENTS.WorkflowCancelled ||
        eventName === RUN_EVENTS.WorkflowCompleted ||
        eventName === RUN_EVENTS.WorkflowError ||
        eventName === RUN_EVENTS.HILError ||
        eventName === RUN_EVENTS.ReconnectError ||
        eventName === RUN_EVENTS.Error;
      if (!isTerminalEvent) return;
    }

    if (eventName === RUN_EVENTS.StepStarted) {
      // 子 workflow 内部 step：runId 含 ":"，记录到对应 planCard 的 subWorkflowSteps
      if (runId && runId.includes(':') && sessionId && stepName) {
        if (streamToMainChat) return;
        this.workflowStreamStore.recordSubWorkflowStep({ sessionId, runId, stepId, stepName, status: 'running', createdAt });
        return;
      }

      // Loop 模式：不在 DISPLAY_STEP_NAMES 中的 step 也记录到 prePlanSteps（用于任务理解 thinking panel）
      const normalizedStep = stepName === 'loop_execute' ? 'execute_plan' : (stepName ?? '');
      if (!DISPLAY_STEP_NAMES.has(normalizedStep)) {
        // 非展示步骤：仅记录到 prePlanSteps
        if (sessionId && stepName) {
          this.workflowStreamStore.recordPrePlanStep({ sessionId, runId, stepName, status: 'running', createdAt });
        }
        return;
      }

      const startArgs = { sessionId, runId, workflowId, workflowName, stepId, stepName, stepIndex, createdAt };
      // loop_execute 需等到首个 PlanExecutorNodeStarted 后再写入，保证 UI 顺序正确
      if (stepName === 'loop_execute' && stepId) {
        this.pendingLoopExecuteByStepId.set(stepId, { startArgs, flushed: false });
        return;
      }
      this.workflowStreamStore.upsertStepStart(startArgs);
      return;
    }

    if (eventName === RUN_EVENTS.StepCompleted) {
      // calculate_token_cost：服务端单独事件，记录 token 消耗到当前 timeline
      if (stepName === 'calculate_token_cost' && chunk.content && sessionId) {
        this.workflowStreamStore.recordRunMetrics({ sessionId, runId, content: chunk.content });
      }

      // 子 workflow 内部 step：runId 含 ":"，记录到对应 planCard 的 subWorkflowSteps
      if (runId && runId.includes(':') && sessionId && stepName) {
        if (streamToMainChat) return;
        this.workflowStreamStore.recordSubWorkflowStep({ sessionId, runId, stepId, stepName, status: 'completed', createdAt });
        return;
      }

      // Loop 模式：不在 DISPLAY_STEP_NAMES 中的 step 也记录到 prePlanSteps
      const normalizedStep = stepName === 'loop_execute' ? 'execute_plan' : (stepName ?? '');
      if (!DISPLAY_STEP_NAMES.has(normalizedStep)) {
        if (sessionId && stepName) {
          this.workflowStreamStore.recordPrePlanStep({ sessionId, runId, stepName, status: 'completed', createdAt });
        }
        return;
      }

      const completionArgs = { sessionId, runId, workflowId, workflowName, stepId, stepName, stepIndex, content: chunk.content, createdAt };
      // loop_execute StepCompleted：若尚未 flush（PlanExecutorNodeStarted 还没来），先缓存；否则正常写入
      if (stepName === 'loop_execute' && stepId) {
        const entry = this.pendingLoopExecuteByStepId.get(stepId);
        if (entry && !entry.flushed) {
          entry.completionArgs = completionArgs;
          return;
        }
      }
      this.workflowStreamStore.upsertStepCompletion(completionArgs);
      return;
    }

    if (eventName === RUN_EVENTS.RunStarted || eventName === RUN_EVENTS.TeamRunStarted) {
      if (!runId) return;
      const { title: taskTitle, subtitle: taskSubtitle } = this.resolveTaskTitle(chunk, eventName);
      this.sessionStreamStore.bindRunSession(runId, sessionId);
      this.workflowStreamStore.upsertTaskStart({
        sessionId,
        taskRunId: runId,
        stepId,
        stepName,
        stepIndex,
        planWorkflowId: workflowId,
        planDescription,
        runType: this.resolveRunType(eventName),
        taskTitle,
        taskSubtitle,
        agentId,
        streamToMainChat,
        createdAt,
      });
      return;
    }

    if (eventName === RUN_EVENTS.RunContent || eventName === RUN_EVENTS.TeamRunContent) {
      // 同事件非空 content 忽略 reasoning；空 = 严格 "" / null（不 trim）
      const useReasoning = isStrictEmptyRunContent(chunk.content) && !!reasoningContent;
      if (!runId || (!textContent && !useReasoning)) return;
      const { title: taskTitle, subtitle: taskSubtitle } = this.resolveTaskTitle(chunk, eventName);
      if (isMainAgentRun(agentId, agentName, runId, chunk.metadata)) {
        this.workflowStreamStore.appendMainAgentRunContent({
          sessionId,
          runId: streamToMainChat ? (chunk.workflow_run_id || undefined) : runId,
          content: textContent,
          reasoningContent: useReasoning ? reasoningContent : undefined,
          createdAt,
        });
      }
      this.workflowStreamStore.appendTaskContent({
        sessionId,
        taskRunId: runId,
        stepId,
        stepName,
        stepIndex,
        planWorkflowId: workflowId,
        planDescription,
        runType: this.resolveRunType(eventName),
        taskTitle,
        taskSubtitle,
        content: textContent,
        reasoningContent: useReasoning ? reasoningContent : undefined,
        agentId,
        streamToMainChat,
        createdAt,
      });
      return;
    }

    if (
      eventName === RUN_EVENTS.RunCompleted ||
      eventName === RUN_EVENTS.TeamRunCompleted ||
      eventName === RUN_EVENTS.RunError ||
      eventName === RUN_EVENTS.TeamRunError ||
      eventName === RUN_EVENTS.RunCancelled ||
      eventName === RUN_EVENTS.TeamRunCancelled
    ) {
      if (!runId) return;
      this.clearRunStreaming(runId);
      const { title: taskTitle, subtitle: taskSubtitle } = this.resolveTaskTitle(chunk, eventName);
      this.workflowStreamStore.finalizeTask({
        sessionId,
        taskRunId: runId,
        stepId,
        stepName,
        stepIndex,
        planWorkflowId: workflowId,
        planDescription,
        runType: this.resolveRunType(eventName),
        taskTitle,
        taskSubtitle,
        eventName,
        content: textContent,
        agentId,
        streamToMainChat,
        createdAt,
      });
      // 编排 agent run 结束时清空 thinking（workflow 结束后条件不满足自动隐藏）
      if (stepName === 'loop_execute' && agentId === 'main-agent') {
        this.workflowStreamStore.updateTimelineThinking(sessionId, { event: '', content: '' });
      }
      return;
    }

    if (eventName === RUN_EVENTS.ToolCallStarted || eventName === RUN_EVENTS.TeamToolCallStarted) {
      if (!runId) return;
      if (streamToMainChat) return;
      const tool = this.resolveToolPayload(chunk);
      if (!tool.toolCallId) return;
      this.workflowStreamStore.upsertToolCallStart({
        sessionId,
        taskRunId: runId,
        toolCallId: tool.toolCallId,
        toolName: tool.toolName,
        toolArgs: tool.toolArgs,
        stepId,
        stepName,
        stepIndex,
        createdAt,
      });
      return;
    }

    if (eventName === RUN_EVENTS.ToolCallCompleted || eventName === RUN_EVENTS.TeamToolCallCompleted) {
      if (!runId) return;
      if (streamToMainChat) return;
      const tool = this.resolveToolPayload(chunk);
      if (!tool.toolCallId) return;
      this.workflowStreamStore.finalizeToolCall({
        sessionId,
        taskRunId: runId,
        toolCallId: tool.toolCallId,
        toolName: tool.toolName,
        toolArgs: tool.toolArgs,
        metricsDuration: tool.metricsDuration,
        result: tool.result,
        images: tool.images,
        stepId,
        stepName,
        stepIndex,
        createdAt,
      });
      return;
    }

    // 子 workflow 的终态事件（runId 含 ":"）不触发主流程 finalize，直接跳过
    if (
      (eventName === RUN_EVENTS.WorkflowCompleted ||
        eventName === RUN_EVENTS.WorkflowCancelled ||
        eventName === RUN_EVENTS.WorkflowError ||
        eventName === RUN_EVENTS.HILError) &&
      runId &&
      runId.includes(':')
    ) {
      return;
    }

    if (eventName === RUN_EVENTS.WorkflowCompleted) {
      this.clearRunStreaming(runId);
      this.workflowStreamStore.finalizeWorkflow({
        sessionId,
        runId,
        status: 'completed',
        content: terminalContent,
        createdAt,
        stepResults: ((chunk as Record<string, unknown>)['step_results'] ?? (chunk as Record<string, unknown>)['stepResults']) as Array<Record<string, unknown>> | undefined,
      });
      const replyContent = this.workflowStreamStore.resolveTimelineReplyContent(sessionId, runId) || terminalContent;
      this.sessionStreamStore.completeMainRun(sessionId, runId, replyContent);
      if (sessionId) {
        this.contextQueueStore.clearActiveRunForSession(sessionId);
      }
      this.releaseBackgroundFeedbackSnapshot(sessionId);
      this.newSessionId = null;
      return;
    }

    if (eventName === RUN_EVENTS.WorkflowCancelled) {
      this.clearRunStreaming(runId);
      // 若已收到 RunCancelled 并已写入“该会话已被 xxx 取消”系统消息，
      // 这里避免再把后端默认的 "Run <id> was cancelled" 作为终态正文展示，防止重复提示。
      const workflowRunId = (chunk as Record<string, unknown>)['workflow_run_id'] as string | undefined;
      const runIdParts = runId?.split(':');
      const workflowRunIdFromParts = runIdParts && runIdParts.length >= 3 ? runIdParts[2] : undefined;
      const mainRunIdForCancel = workflowRunId ?? workflowRunIdFromParts;
      const cancelKeys = sessionId
        ? Array.from(
            new Set(
              [runId, mainRunIdForCancel]
                .filter((id): id is string => !!id)
                .map((id) => `${sessionId}:${id}`)
            )
          )
        : [];
      const alreadyHandled = cancelKeys.some((key) => this.cancelledRunIds.has(key));
      const normalizedTerminalContent = typeof terminalContent === 'string' ? terminalContent.trim() : '';
      const isDefaultCancelledText = /^Run\s+[\w-]+\s+was cancelled\.?$/i.test(normalizedTerminalContent);
      const cancelledTerminalContent = alreadyHandled || isDefaultCancelledText ? '' : terminalContent;
      this.workflowStreamStore.finalizeWorkflow({
        sessionId,
        runId,
        status: 'cancelled',
        content: cancelledTerminalContent,
        createdAt,
        stepResults: ((chunk as Record<string, unknown>)['step_results'] ?? (chunk as Record<string, unknown>)['stepResults']) as Array<Record<string, unknown>> | undefined,
      });
      // 检查是否已用 RunCancelled 自定义事件提前处理过
      for (const key of cancelKeys) {
        this.cancelledRunIds.delete(key);
      }
      if (!alreadyHandled) {
        // 后端未发 RunCancelled 时的兜底路径：正常走 cancelMainRun 终结状态。
        this.sessionStreamStore.cancelMainRun(sessionId, runId);
      }
      // 若已用 RunCancelled 处理过，跳过 cancelMainRun
      // 原因：cancelMainRun 会清空整个 inflightBySession[sessionId]；
      // 用户若已重新发消息，新消息的 inflight 会被误清，导致 isStreaming 变 false、按钮错乱。
      // 无论哪条路径，队列都应在此清空（幂等）
      if (sessionId) {
        this.contextQueueStore.clearActiveRunForSession(sessionId);
      }
      this.releaseBackgroundFeedbackSnapshot(sessionId);

      setTimeout(() => this.chatState.emitScrollToBottom(), 0);
      this.newSessionId = null;
      return;
    }

    if (
      eventName === RUN_EVENTS.WorkflowError ||
      eventName === RUN_EVENTS.HILError ||
      eventName === RUN_EVENTS.ReconnectError ||
      eventName === RUN_EVENTS.Error
    ) {
      this.clearRunStreaming(runId);
      this.workflowStreamStore.finalizeWorkflow({
        sessionId,
        runId,
        status: 'error',
        content: terminalContent,
        createdAt,
        stepResults: ((chunk as Record<string, unknown>)['step_results'] ?? (chunk as Record<string, unknown>)['stepResults']) as Array<Record<string, unknown>> | undefined,
      });

      if (this.newSessionId && this.newSessionId === sessionId) {
        // 从个人会话和协同会话中都尝试移除
        this.chatState.setSessions((prev) => {
          const sessions = prev ?? [];
          return sessions.filter((s) => s.sessionId !== this.newSessionId);
        });
        this.chatState.emitTaskSessionRemoved(this.newSessionId);
        this.newSessionId = null;
      }

      this.sessionStreamStore.failMainRun(
        sessionId,
        runId,
        this.workflowStreamStore.resolveTimelineReplyContent(sessionId, runId) || terminalContent
      );
      if (sessionId) {
        this.contextQueueStore.clearActiveRunForSession(sessionId);
      }
      this.releaseBackgroundFeedbackSnapshot(sessionId);
      return;
    }

    if (!this.isDefinedDisplayEvent(eventName)) {
      // TeamRunIntermediateContent 频率极高，只处理连续序列中的第一条，后续过滤
      if (eventName === 'TeamRunIntermediateContent' && this.lastThinkingEventName === 'TeamRunIntermediateContent') {
        return;
      }
      this.lastThinkingEventName = eventName;

      // RunIntermediateContent / TeamRunIntermediateContent：按 runId 归属累加到对应 workflow 的 intermediateContent
      if ((eventName === 'RunIntermediateContent' || eventName === 'TeamRunIntermediateContent') && runId) {
        const text = this.normalizeTerminalContent(chunk.content);
        if (text) {
          const targetRunId = streamToMainChat ? (chunk.workflow_run_id || runId) : runId;
          this.workflowStreamStore.appendTimelineIntermediateContent(
            sessionId,
            targetRunId,
            text,
            streamToMainChat
          );
        }
      }

    } else {
      this.lastThinkingEventName = eventName;
    }
  }

  /**
   * 处理 WS ContextMessageCreated 事件，将服务端消息加入对应 run 的队列。
   * 通过 run_id 直接匹配 activeRunBySession，找到 workflowRunId 作为队列 key。
   */
  private handleContextMessageCreated(raw: Record<string, unknown>): void {
    const runId = (raw['run_id'] ?? raw['runId']) as string | undefined;
    const sessionId = (raw['session_id'] ?? raw['sessionId']) as string | undefined;
    const id = Number(raw['id']);
    const content = (raw['content'] as string) ?? '';
    const status = ((raw['status'] as string) === 'consumed' ? 'consumed' : 'pending') as 'pending' | 'consumed';
    const createdAt = raw['created_at']
      ? Math.floor(new Date(raw['created_at'] as string).getTime() / 1000)
      : Math.floor(Date.now() / 1000);
    const createdByUsername = raw['created_by_username'] as string | undefined;

    if (!runId || isNaN(id)) return;

    // workflowRunId 即为 run_id（与 setActiveRunForSession 存储的值一致）
    const workflowRunId = runId;

    // 若该 run 尚未在 activeRunBySession 注册，先尝试从 sessionId 绑定
    if (
      sessionId &&
      !this.contextQueueStore.activeRunBySession()[sessionId] &&
      this.shouldActivateQueueRun(sessionId, workflowRunId)
    ) {
      this.contextQueueStore.setActiveRunForSession(sessionId, workflowRunId);
    }

    this.contextQueueStore.addFromServer(workflowRunId, {
      id,
      content,
      status,
      createdAt,
      createdByUsername,
    });
  }

  /**
   * 处理 WS ContextMessageUpdated 事件，更新队列项内容和状态。
   */
  private handleContextMessageUpdated(raw: Record<string, unknown>): void {
    const runId = (raw['run_id'] ?? raw['runId']) as string | undefined;
    const id = Number(raw['id']);
    const content = (raw['content'] as string) ?? '';
    const status = ((raw['status'] as string) === 'consumed' ? 'consumed' : 'pending') as 'pending' | 'consumed';
    const createdByUsername = raw['created_by_username'] as string | undefined;
    if (!runId || isNaN(id)) return;
    this.contextQueueStore.updateFromServer(runId, id, content, status, createdByUsername);
  }

  /**
   * 处理 WS ContextMessageDeleted 事件，从队列中移除对应消息。
   */
  private handleContextMessageDeleted(raw: Record<string, unknown>): void {
    const runId = (raw['run_id'] ?? raw['runId']) as string | undefined;
    const id = Number(raw['id']);
    if (!runId || isNaN(id)) return;
    this.contextQueueStore.removeFromServer(runId, id);
  }

  /**
   * 处理 WS ContextMessageList 事件（重连恢复）。
   * 将服务端返回的该 run 队列快照整体回填，随后继续接收增删改事件。
   */
  private handleContextMessageList(raw: Record<string, unknown>): void {
    const runId = (raw['run_id'] ?? raw['runId']) as string | undefined;
    const sessionId = (raw['session_id'] ?? raw['sessionId']) as string | undefined;
    const messages = raw['messages'];
    if (!runId || !Array.isArray(messages)) return;

    if (sessionId && this.shouldActivateQueueRun(sessionId, runId)) {
      this.contextQueueStore.setActiveRunForSession(sessionId, runId);
    }

    const normalized: ContextQueueItem[] = [];
    for (const m of messages) {
      if (!m || typeof m !== 'object') continue;
      const item = m as Record<string, unknown>;
      if (item['deleted'] === true) continue;
      const id = Number(item['id']);
      if (isNaN(id)) continue;

      const status = ((item['status'] as string) === 'consumed' ? 'consumed' : 'pending') as 'pending' | 'consumed';
      const createdAt = item['created_at']
        ? Math.floor(new Date(String(item['created_at'])).getTime() / 1000)
        : Math.floor(Date.now() / 1000);

      normalized.push({
        id,
        content: String(item['content'] ?? ''),
        status,
        createdAt,
        createdByUsername: (item['created_by_username'] as string | undefined) ?? undefined,
      });
    }
    normalized.sort((a, b) => (a.createdAt === b.createdAt ? a.id - b.id : a.createdAt - b.createdAt));

    this.contextQueueStore.replaceQueueFromServer(runId, normalized);
  }

  private handleRunStarted(chunk: WsChunk, sessionId?: string, runId?: string): void {    if (!sessionId) return;

    // 绑定 session → workflowRunId，支持多 session 并发各自追踪
    if (runId && sessionId) {
      this.contextQueueStore.setActiveRunForSession(sessionId, runId);
    }

    if (runId) {
      this.sessionStreamStore.bindRunSession(runId, sessionId);
    }

    this.sessionStreamStore.setHistoryRunningRun(sessionId, runId ?? null);

    const switchingToFeedbackSession =
      !!this.feedbackDiagnosisSwitch && sessionId !== this.feedbackDiagnosisSwitch.fromSessionId;
    if (switchingToFeedbackSession && this.feedbackDiagnosisSwitch) {
      this.lastSentInputMessage = this.feedbackDiagnosisSwitch.draftText;
      this.feedbackDiagnosisSwitch = null;
      this.lastSentPreviousSessionId = '';
      this.lastSentScope = '';
    }

    if (this.lastSentPreviousSessionId) {
      if (runId) {
        this.sessionStreamStore.attachRunIdToLatestMainPair(sessionId, runId);
      }
    } else {
      this.sessionStreamStore.migratePendingDraftToSession(sessionId, runId);
    }

    const previousSessionId = this.lastSentPreviousSessionId;
    const isNewSession = !previousSessionId || previousSessionId !== sessionId;

    console.log(
      'handleRunStarted',
      `isNewSession:`,
      isNewSession,
      `sessionId:`,
      sessionId,
      `runId:`,
      runId,
      `lastSentPreviousSessionId:`,
      this.lastSentPreviousSessionId
    );
    if (isNewSession) {
      this.newSessionId = sessionId;
      const createdAt = chunk.createdAt ?? chunk.created_at ?? Math.floor(Date.now() / 1000);
      const sessionName = this.lastSentInputMessage.trim().slice(0, 50) || 'New Chat';

      if (this.lastSentScope === 'project') {
        // 协同会话 -> 通知 sessions 组件插入入 taskSessions
        this.chatState.emitTaskSessionAdded({ sessionId, sessionName, createdAt });
      } else {
        // 个人会话 -> 插入到个人会话列表
        this.chatState.setSessions((prev) => {
          const sessions = prev ?? [];
          if (sessions.some((entry) => entry.sessionId === sessionId)) return sessions;
          return [{ sessionId, sessionName, createdAt, updatedAt: createdAt }, ...sessions];
        });
      }
    }

    const currentSessionId = this.chatState.getState().sessionId;
    const shouldSwitchToStartedSession =
      (currentSessionId ?? '') === (previousSessionId ?? '') || (!currentSessionId && !previousSessionId);

    if (shouldSwitchToStartedSession || switchingToFeedbackSession) {
      if (switchingToFeedbackSession) {
        this.resourcePreviewService.closePreview();
        this.chatState.setActiveSessionGroup(this.userRoleService.getSelectTeam() || null);
        this.chatState.setIsStreaming(true);
      }
      this.chatState.setSessionId(sessionId);
      // 同步 activeTab 以确保 UI 切换到正确的 tab
      if (this.lastSentScope === 'project') {
        this.chatState.update({ activeTab: 'task' });
      } else if (switchingToFeedbackSession) {
        this.chatState.update({ activeTab: 'recent' });
      }
      if (switchingToFeedbackSession) {
        this.chatState.emitScrollToBottom();
        this.openFeedbackSession(sessionId);
      }
    }

    this.runStartedSubject.next({ sessionId, runId });
  }

  /** 报障会话不在聊天页发起时，回到首页并带上新 session。已在首页则交给壳层同步 query。 */
  private openFeedbackSession(sessionId: string): void {
    const path = this.router.url.split('?')[0];
    if (path === '/' || path === '') return;
    this.router.navigate(['/'], {
      queryParams: { session: sessionId },
    });
  }

  private normalizeRunId(runId?: string): string | null {
    if (typeof runId !== 'string') return null;
    const normalized = runId.trim();
    return normalized ? normalized : null;
  }

  private isRunActivelyStreaming(runId?: string): boolean {
    const normalized = this.normalizeRunId(runId);
    if (!normalized) return false;
    return this.liveStreamingRunIds.has(normalized);
  }

  private markRunStreaming(runId?: string): void {
    const normalized = this.normalizeRunId(runId);
    if (!normalized) return;
    this.liveStreamingRunIds.add(normalized);
  }

  private clearRunStreaming(runId?: string): void {
    const normalized = this.normalizeRunId(runId);
    if (!normalized) return;
    this.liveStreamingRunIds.delete(normalized);
  }
}
