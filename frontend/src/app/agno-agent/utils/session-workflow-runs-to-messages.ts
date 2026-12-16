import { ChatMessage, KnowledgeReviewData } from '../../services/chat/agent-chat-state.service';
import { DISPLAY_STEP_NAMES, DISPLAY_STEP_ORDER, ERROR_EVENTS, STEP_ICON_MAP, STEP_TASK_RUN_EVENTS, STEP_TITLE_MAP, WORKFLOW_EVENTS } from '@domain/workflow';
import {
  WorkflowHistoryRun,
  WorkflowHistoryRunEvent,
  WorkflowHitlFeedbackSchema,
  WorkflowHitlInputSchema,
  WorkflowHitlItem,
  WorkflowHitlPlacement,
  WorkflowHitlRequirement,
  WorkflowPlanTaskCard,
  WorkflowStatus,
  WorkflowStepRenderContent,
  WorkflowStepTaskBundle,
  WorkflowToolCallItem,
  WorkflowStepViewModel,
  WorkflowTaskStatus,
  WorkflowTaskTabItem,
  WorkflowTimelineMessage,
  WorkflowMainAgentReplySegment,
  WorkflowCheckpointItem,
  WorkflowRunMetrics,
  resolveHitlOptionLabel,
  parseExecutorHitlRequirement,
} from '@domain/workflow';
import {
  formatNeedUserInputClarificationDisplay,
  isStrictEmptyRunContent,
  toMarkdownDisplayText,
  toPlainDisplayText,
} from './workflow-content.util';
import {
  isMainAgentRun,
  isStreamToMainChat,
  resolveWorkflowReplyContent,
  appendRunContentToSegments,
  appendReasoningToSegments,
  appendSteerToSegments,
  appendHitlToSegments,
  appendCheckpointToSegments,
  removeHitlSegment,
  extractSteerMessagesFromPayload,
  flattenMainAgentReplySegments,
  buildStableHitlItemId,
  parseEventCreatedAtUnix,
  resolveRunUpdatedAtFromHistoryEvents,
} from './workflow-timeline.util';
import { stashParsedToolImages, stripReplayEventPayload } from './replay-event-strip.util';
import { ReplayImageCacheService } from '../../services/chat/replay-image-cache.service';
import {
  appendTaskTabRunContent,
  appendTaskTabReasoning,
  appendTaskTabSteer,
  appendTaskTabToolCall,
  applyTaskTabTerminalContent,
  migrateTaskTabSegments,
  mutateTaskTabSegmentsInPlace,
  resolveTaskTabPrimaryContent,
} from './task-tab-reply.util';

export type WorkflowRunsToMessagesOptions = {
  onLatestRunningRun?: (sessionId: string, runId: string) => void;
  onReviewRun?: (sessionId: string, runId: string) => void;
  imageCache?: ReplayImageCacheService;
};

/** rebuildTimelineFromRun 的完整返回结果，包含 timeline 和后续事件路由所需的映射关系 */
export interface RebuildTimelineResult {
  timeline: WorkflowTimelineMessage;
  /** 子 agent runId 到 所属 stepId 的映射 */
  runToStepMap: Record<string, string>;
  /** 子 agent runId 到 planBindingKey 的映射 */
  runToPlanWorkflowMap: Record<string, string>;
  /** planBindingKey 到 stepId 的映射 */
  planWorkflowToStepMap: Record<string, string>;
  /** stepId 到 sessionId 的映射 */
  stepToSessionMap: Record<string, string>;
  /** planBinding 查找映射（stepId::planId 到 planBindingKey） */
  planBindingLookupMap: Record<string, string>;
  /** 可续跑内部状态：回放下一片只 apply 新事件时原样传回 */
  resumeState: TimelineRebuildResumeState;
}

type PendingLoopExecuteBuffer = {
  startStepId: string;
  startArgs: { stepName: string; stepIndex: number; title: string; icon: string; eventAt: number };
  completionArgs?: { content: unknown; eventAt: number };
  flushed: boolean;
};

/** rebuildTimelineFromRun 的可变累加器；跨 replay 片复用，避免每帧重扫已处理事件 */
export interface TimelineRebuildResumeState {
  stepMap: Map<string, WorkflowStepViewModel>;
  runToStepMap: Map<string, string>;
  runToPlanBindingMap: Map<string, string>;
  stepPlanNodeToBindingMap: Map<string, string>;
  planBindingLookupMap: Record<string, string>;
  pendingLoopExecute: Map<string, PendingLoopExecuteBuffer>;
  status: WorkflowStatus;
  updatedAt: number;
  finalContent: string;
  hitlItems: WorkflowHitlItem[];
  checkpointItems: WorkflowCheckpointItem[];
  prePlanSteps: import('@domain/workflow').PrePlanStepEntry[];
  hasPlanUpdated: boolean;
  intermediateContentAccum: string;
  intermediateContentByRunId: Map<string, string>;
  mainAgentReplySegments: WorkflowMainAgentReplySegment[];
  pendingMainAgentToolCalls: WorkflowToolCallItem[];
  pendingPlanToolCalls: Record<string, WorkflowToolCallItem[]>;
  subWorkflowStepsByRunId: Map<string, import('@domain/workflow').SubWorkflowStepNode[]>;
  carryEventAt: number;
}

function normalizeUnix(input: unknown): number {
  if (typeof input === 'number' && Number.isFinite(input)) {
    return Math.floor(input);
  }

  if (typeof input === 'string' && input.trim() !== '') {
    const asNumber = Number(input);
    if (Number.isFinite(asNumber)) {
      return Math.floor(asNumber);
    }

    const ms = Date.parse(input);
    if (!Number.isNaN(ms)) {
      return Math.floor(ms / 1000);
    }
  }

  return Math.floor(Date.now() / 1000);
}

function toRunId(run: WorkflowHistoryRun): string {
  const runId = run.runId ?? run.run_id;
  return typeof runId === 'string' ? runId : '';
}

/** CustomEvent + SessionRunTriggered + trigger_source=mailbox：异步任务拉起的一轮 */
export function isMailboxSessionRunTriggeredEvent(event: unknown): boolean {
  if (!event || typeof event !== 'object') return false;
  const raw = event as Record<string, unknown>;
  const eventName = raw['event'];
  const customEventName = raw['custom_event'] ?? raw['customEvent'];
  const triggerSource = raw['trigger_source'] ?? raw['triggerSource'];
  return eventName === 'CustomEvent' && customEventName === 'SessionRunTriggered' && triggerSource === 'mailbox';
}

/** 历史 run：只看 events 第一条，避免和 run_input 再渲染一遍 */
function isAsyncTaskMailboxRun(run: WorkflowHistoryRun): boolean {
  const events = Array.isArray(run.events) ? run.events : [];
  return isMailboxSessionRunTriggeredEvent(events[0]);
}

function toSessionId(run: WorkflowHistoryRun, fallbackSessionId?: string): string {
  const direct = run.sessionId ?? run.session_id;
  if (typeof direct === 'string' && direct) return direct;

  const events = Array.isArray(run.events) ? run.events : [];
  for (const event of events) {
    const evtSession = event.sessionId ?? event.session_id;
    if (typeof evtSession === 'string' && evtSession) return evtSession;
  }

  return fallbackSessionId ?? '';
}

function resolveWorkflowStatus(status: unknown): WorkflowStatus {
  if (status === 'COMPLETED') return 'completed';
  if (status === 'ERROR' || status === 'FAILED') return 'error';
  if (status === 'CANCELLED') return 'cancelled';
  return 'running';
}

function toText(content: unknown): string {
  return toPlainDisplayText(content, { preserveWhitespace: true }) ?? '';
}

function toWorkflowFinalContent(content: unknown): string {
  return toMarkdownDisplayText(content, { preserveWhitespace: true }) ?? '';
}

function truncate(text: string, max = 120): string {
  if (text.length <= max) return text;
  return `${text.slice(0, max)}...`;
}

/** loop_execute 和 execute_plan 是同一语义的步骤，统一归一为 execute_plan */
const STEP_NAME_ALIASES: Record<string, string> = {
  loop_execute: 'execute_plan',
};

function normalizeStepName(stepName: unknown): string {
  if (typeof stepName === 'string' && stepName.trim()) {
    const name = stepName.trim();
    return STEP_NAME_ALIASES[name] ?? name;
  }
  return 'unknown_step';
}

const VALID_PLAN_STEP_STATUSES = new Set(['pending', 'retry', 'succeeded', 'error']);

function normalizePlanStepStatus(raw: string | undefined | null): 'pending' | 'retry' | 'succeeded' | 'error' | null {
  if (!raw) return null;
  const lower = raw.trim().toLowerCase();
  return VALID_PLAN_STEP_STATUSES.has(lower) ? (lower as any) : null;
}

function normalizeStepIndex(stepIndex: unknown): number {
  if (typeof stepIndex === 'number' && Number.isFinite(stepIndex)) {
    return Math.floor(stepIndex);
  }

  if (typeof stepIndex === 'string' && stepIndex.trim() !== '') {
    const parsed = Number(stepIndex);
    if (Number.isFinite(parsed)) {
      return Math.floor(parsed);
    }
  }

  return Number.MAX_SAFE_INTEGER;
}

function resolveStepNameForTaskEvent(existingStepName: string, incomingStepName: unknown): string {
  const normalizedIncoming = normalizeStepName(incomingStepName);
  if (normalizedIncoming === 'unknown_step') {
    return existingStepName;
  }

  if (DISPLAY_STEP_NAMES.has(existingStepName) && !DISPLAY_STEP_NAMES.has(normalizedIncoming)) {
    return existingStepName;
  }

  return normalizedIncoming;
}

function toRecord(content: unknown): Record<string, unknown> {
  if (content && typeof content === 'object' && !Array.isArray(content)) {
    return content as Record<string, unknown>;
  }

  if (typeof content === 'string') {
    const trimmed = content.trim();
    if (!trimmed) return {};

    const couldBeJson = (trimmed.startsWith('{') && trimmed.endsWith('}')) || (trimmed.startsWith('[') && trimmed.endsWith(']'));

    if (couldBeJson) {
      try {
        const parsed = JSON.parse(trimmed);
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          return parsed as Record<string, unknown>;
        }
      } catch {
        return {};
      }
    }
  }

  return {};
}

function readObjectValue(input: Record<string, unknown>, ...keys: string[]): unknown {
  for (const key of keys) {
    if (key in input) {
      return input[key];
    }
  }
  return undefined;
}

/**
 * 从 StepCompleted(step_name==="calculate_token_cost") 的 content 中提取 metrics。
 * content 结构：{ total: { model_id, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, reasoning_tokens, total_tokens, cost }, details: [...] }
 */
export function extractRunMetricsFromCalculateToken(content: unknown): WorkflowRunMetrics | undefined {
  if (!content || typeof content !== 'object') return undefined;
  const total = readObjectValue(content as Record<string, unknown>, 'total') as Record<string, unknown> | undefined;
  if (!total || typeof total !== 'object') return undefined;

  const toNum = (v: unknown): number => {
    const n = typeof v === 'number' && Number.isFinite(v) ? v : 0;
    return n;
  };

  return {
    inputTokens: toNum(readObjectValue(total, 'input_tokens', 'inputTokens')),
    outputTokens: toNum(readObjectValue(total, 'output_tokens', 'outputTokens')),
    cacheReadTokens: toNum(readObjectValue(total, 'cache_read_tokens', 'cacheReadTokens')),
    cacheWriteTokens: toNum(readObjectValue(total, 'cache_write_tokens', 'cacheWriteTokens')),
    reasoningTokens: toNum(readObjectValue(total, 'reasoning_tokens', 'reasoningTokens')),
    totalTokens: toNum(readObjectValue(total, 'total_tokens', 'totalTokens')),
    cost: toNum(readObjectValue(total, 'cost')),
  };
}

/**
 * 从 WorkflowCompleted 的 stepResults 中找到 step_name === 'calculate_token_cost' 的条目，
 * 调用 extractRunMetricsFromCalculateToken(content) 返回 metrics。
 * 兼容 snake_case / camelCase 键名。
 */
export function extractRunMetricsFromStepResultsForTokenCost(stepResults: Array<Record<string, unknown>> | undefined): WorkflowRunMetrics | undefined {
  if (!Array.isArray(stepResults) || stepResults.length === 0) return undefined;
  for (const item of stepResults) {
    if (!item) continue;
    const name = normalizeStepName((item.step_name as string | undefined) ?? (item.stepName as string | undefined));
    if (name !== 'calculate_token_cost') continue;
    // 从 content 中提取 token cost
    const content = (item.content ?? item['content']) as unknown;
    if (typeof content === 'string' && content.trim()) {
      try {
        return extractRunMetricsFromCalculateToken(JSON.parse(content));
      } catch {
        return undefined;
      }
    }
    return extractRunMetricsFromCalculateToken(content);
  }
  return undefined;
}

function buildStepRenderContent(stepName: string, content: unknown): WorkflowStepRenderContent {
  const name = normalizeStepName(stepName);
  const contentObj = toRecord(content);

  if (name === 'orchestrate') {
    const rawGoal = readObjectValue(contentObj, 'goal');
    const goal = typeof rawGoal === 'string' ? rawGoal : '';
    return { type: 'orchestrate', goal };
  }

  if (name === 'flatten_plan') {
    const rawSteps = readObjectValue(contentObj, 'steps', 'planSteps', 'plan_steps');
    const normalizedSteps = Array.isArray(rawSteps)
      ? rawSteps
      : typeof rawSteps === 'string'
        ? (() => {
            try {
              const parsed = JSON.parse(rawSteps);
              return Array.isArray(parsed) ? parsed : [];
            } catch {
              return [];
            }
          })()
        : [];

    const steps =
      normalizedSteps.length > 0
        ? normalizedSteps
            .map((item) => {
              const row = toRecord(item);
              const rawStepNumber = readObjectValue(row, 'step_number', 'stepNumber', 'index', 'order');
              const stepNumber = typeof rawStepNumber === 'number' ? rawStepNumber : 0;

              const rawTaskDescription = readObjectValue(row, 'task_description', 'taskDescription', 'description', 'task');
              const taskDescription = typeof rawTaskDescription === 'string' ? rawTaskDescription : '';

              const rawStatus = readObjectValue(row, 'status');
              const status = typeof rawStatus === 'string' ? normalizePlanStepStatus(rawStatus) : null;

              return {
                step_number: stepNumber,
                task_description: taskDescription,
                status,
              };
            })
            .filter((item) => item.task_description !== '')
        : [];

    return { type: 'flatten_plan', steps };
  }

  if (name === 'execute_plan') {
    const finalPayload = readObjectValue(contentObj, 'final_payload', 'finalPayload') as Record<string, unknown> | undefined;
    const merged = toRecord(finalPayload ? readObjectValue(finalPayload, 'merged') : undefined);
    const mergedText = readObjectValue(merged, 'text');
    const fallbackText = readObjectValue(contentObj, 'text');

    const text =
      (typeof mergedText === 'string' ? mergedText : undefined) ??
      (typeof fallbackText === 'string' ? fallbackText : undefined) ??
      ((content as { final_payload?: { merged?: { text?: unknown } } })?.final_payload?.merged?.text as string | undefined) ??
      ((content as { finalPayload?: { merged?: { text?: unknown } } })?.finalPayload?.merged?.text as string | undefined) ??
      toText(content);

    return { type: 'execute_plan', text: typeof text === 'string' ? text : '' };
  }

  if (name === 'format_result') {
    const clarification = formatNeedUserInputClarificationDisplay(content);
    if (clarification) {
      return { type: 'format_result', text: clarification };
    }

    const resultText =
      (typeof readObjectValue(contentObj, 'text', 'result', 'content') === 'string'
        ? (readObjectValue(contentObj, 'text', 'result', 'content') as string)
        : undefined) ?? toText(content);

    return { type: 'format_result', text: resultText };
  }

  return { type: 'raw', content };
}

function ensureTaskBundle(stepId: string): WorkflowStepTaskBundle {
  return {
    stepId,
    totalCount: 0,
    runningCount: 0,
    completedCount: 0,
    failedCount: 0,
    cancelledCount: 0,
    latestActiveAt: 0,
    summaryText: '',
    tabs: [],
  };
}

function toPlanBindingKey(stepId: string, planWorkflowId: string): string {
  return `${stepId}::${planWorkflowId}`;
}

function resolvePlanWorkflowIdFromEvent(event: WorkflowHistoryRunEvent): string | undefined {
  const raw = event as Record<string, unknown>;
  const planId = raw['plan_id'] ?? raw['planId'];
  if (typeof planId === 'string' && planId.trim() !== '') {
    return planId.trim();
  }

  const workflowId = event.workflowId ?? event.workflow_id;
  if (typeof workflowId === 'string' && workflowId.trim() !== '') {
    return workflowId.trim();
  }

  return undefined;
}

function resolvePlanDescriptionFromEvent(event: WorkflowHistoryRunEvent): string | undefined {
  const direct = event.planDescription ?? event.plan_description;
  if (typeof direct === 'string' && direct.trim() !== '') {
    return direct.trim();
  }

  const raw = event as Record<string, unknown>;
  const contentObj = toRecord(raw['content']);
  const nested = readObjectValue(contentObj, 'plan_description', 'planDescription');
  if (typeof nested === 'string' && nested.trim() !== '') {
    return nested.trim();
  }

  return undefined;
}

function ensurePlanTaskCard(
  step: WorkflowStepViewModel,
  payload: {
    planBindingKey: string;
    planWorkflowId: string;
    planDescription?: string;
    createdAt: number;
    updatedAt: number;
  }
): WorkflowPlanTaskCard | null {
  const cards = step.planTaskCards ?? [];
  const cardIndex = cards.findIndex((item) => item.planBindingKey === payload.planBindingKey);
  const description = typeof payload.planDescription === 'string' ? payload.planDescription.trim() : '';

  if (cardIndex >= 0) {
    const existing = cards[cardIndex];
    const next: WorkflowPlanTaskCard = {
      ...existing,
      planDescription: description || existing.planDescription,
      updatedAt: Math.max(existing.updatedAt, payload.updatedAt),
    };
    cards[cardIndex] = next;
    step.planTaskCards = cards;
    step.updatedAt = Math.max(step.updatedAt, next.updatedAt);
    return next;
  }

  if (!description) {
    return null;
  }

  const created: WorkflowPlanTaskCard = {
    planBindingKey: payload.planBindingKey,
    planWorkflowId: payload.planWorkflowId,
    planDescription: description,
    createdAt: payload.createdAt,
    updatedAt: payload.updatedAt,
    taskBundle: ensureTaskBundle(payload.planBindingKey),
  };

  cards.push(created);
  cards.sort((a, b) => a.createdAt - b.createdAt);
  step.planTaskCards = cards;
  step.updatedAt = Math.max(step.updatedAt, payload.updatedAt);
  return created;
}

function upsertPlanTaskTab(
  step: WorkflowStepViewModel,
  payload: {
    planBindingKey?: string;
    runId: string;
    runType: 'run' | 'team';
    title?: string;
    subtitle?: string;
    status: WorkflowTaskStatus;
    createdAt: number;
    updatedAt: number;
    contentDelta?: string;
    reasoningDelta?: string;
    finalContent?: string;
  }
): void {
  if (!payload.planBindingKey) {
    return;
  }

  const cards = step.planTaskCards ?? [];
  const cardIndex = cards.findIndex((item) => item.planBindingKey === payload.planBindingKey);
  if (cardIndex < 0) {
    return;
  }

  const card = cards[cardIndex];
  const shadowStep: WorkflowStepViewModel = {
    ...step,
    stepId: payload.planBindingKey,
    taskBundle: card.taskBundle,
  };

  upsertTaskTab(shadowStep, {
    runId: payload.runId,
    runType: payload.runType,
    title: payload.title,
    subtitle: payload.subtitle,
    status: payload.status,
    createdAt: payload.createdAt,
    updatedAt: payload.updatedAt,
    contentDelta: payload.contentDelta,
    reasoningDelta: payload.reasoningDelta,
    finalContent: payload.finalContent,
  });

  cards[cardIndex] = {
    ...card,
    taskBundle: shadowStep.taskBundle ?? card.taskBundle,
    updatedAt: Math.max(card.updatedAt, payload.updatedAt),
  };
  step.planTaskCards = cards;
  step.updatedAt = Math.max(step.updatedAt, payload.updatedAt);
}

function ensureStep(
  stepMap: Map<string, WorkflowStepViewModel>,
  stepId: string,
  seed: Partial<WorkflowStepViewModel>
): WorkflowStepViewModel {
  // 与 store 侧一致：loop_execute → execute_plan，避免 planTaskCards 挂在非 DISPLAY step 上被最终过滤掉
  const rawName = typeof seed.stepName === 'string' ? seed.stepName.trim() : '';
  const normalizedSeedName =
    seed.stepName !== undefined ? normalizeStepName(seed.stepName) : undefined;
  const wasAliased =
    !!rawName && !!normalizedSeedName && normalizedSeedName !== rawName && normalizedSeedName !== 'unknown_step';

  const existing = stepMap.get(stepId);
  if (existing) {
    const nextStepName =
      normalizedSeedName && normalizedSeedName !== 'unknown_step'
        ? normalizedSeedName
        : existing.stepName;
    const merged: WorkflowStepViewModel = {
      ...existing,
      ...seed,
      stepId,
      stepName: nextStepName,
      displayName: wasAliased
        ? (STEP_TITLE_MAP[nextStepName] ?? seed.displayName ?? existing.displayName)
        : (seed.displayName ?? STEP_TITLE_MAP[nextStepName] ?? existing.displayName),
      iconKey: wasAliased
        ? (STEP_ICON_MAP[nextStepName] ?? seed.iconKey ?? existing.iconKey)
        : (seed.iconKey ?? STEP_ICON_MAP[nextStepName] ?? existing.iconKey),
      createdAt: seed.createdAt ?? existing.createdAt,
      updatedAt: Math.max(existing.updatedAt, seed.updatedAt ?? existing.updatedAt),
      taskBundle: existing.taskBundle ?? seed.taskBundle,
    };
    stepMap.set(stepId, merged);
    return merged;
  }

  const stepName =
    normalizedSeedName && normalizedSeedName !== 'unknown_step'
      ? normalizedSeedName
      : 'unknown_step';
  const createdAt = seed.createdAt ?? Math.floor(Date.now() / 1000);
  const step: WorkflowStepViewModel = {
    stepId,
    stepName,
    stepIndex: seed.stepIndex ?? Number.MAX_SAFE_INTEGER,
    displayName: wasAliased
      ? (STEP_TITLE_MAP[stepName] ?? seed.displayName ?? stepName)
      : (seed.displayName ?? STEP_TITLE_MAP[stepName] ?? stepName),
    iconKey: wasAliased
      ? (STEP_ICON_MAP[stepName] ?? seed.iconKey ?? 'default')
      : (seed.iconKey ?? STEP_ICON_MAP[stepName] ?? 'default'),
    status: seed.status ?? 'running',
    createdAt,
    updatedAt: seed.updatedAt ?? createdAt,
    rawContent: seed.rawContent,
    renderContent: seed.renderContent,
    taskBundle: seed.taskBundle,
  };
  stepMap.set(stepId, step);
  return step;
}

function findExistingStep(
  stepMap: Map<string, WorkflowStepViewModel>,
  seed: {
    stepId?: string;
    fallbackStepId?: string;
    stepName?: string;
    stepIndex?: unknown;
  }
): WorkflowStepViewModel | null {
  const explicitStepId = typeof seed.stepId === 'string' && seed.stepId.trim() !== '' ? seed.stepId.trim() : '';
  const fallbackStepId = typeof seed.fallbackStepId === 'string' && seed.fallbackStepId.trim() !== '' ? seed.fallbackStepId.trim() : '';
  const normalizedName = normalizeStepName(seed.stepName);
  const normalizedIndex = normalizeStepIndex(seed.stepIndex);
  const derivedStepId = `${normalizedName}-${normalizedIndex}`;

  for (const candidateId of [explicitStepId, fallbackStepId, derivedStepId]) {
    if (!candidateId) continue;

    const existing = stepMap.get(candidateId);
    if (existing) {
      return existing;
    }
  }

  if (normalizedName !== 'unknown_step') {
    for (const step of stepMap.values()) {
      if (step.stepName === normalizedName) {
        return step;
      }
    }
  }

  return null;
}

function resolveRunType(eventName: string): 'run' | 'team' {
  return eventName.startsWith('Team') ? 'team' : 'run';
}

/** 解析任务 title（agentName 优先）和 subtitle（stepName） */
function resolveTaskTitleFromEvent(event: WorkflowHistoryRunEvent): { title?: string; subtitle?: string } {
  const raw = event as Record<string, unknown>;
  const agentName = raw['agent_name'] ?? raw['agentName'] ?? raw['team_name'] ?? raw['teamName'];
  const stepNameRaw = raw['step_name'] ?? raw['stepName'];
  const title = typeof agentName === 'string' && agentName.trim() !== '' ? agentName.trim() : undefined;
  const subtitle = typeof stepNameRaw === 'string' && stepNameRaw.trim() !== '' ? stepNameRaw.trim() : undefined;
  return { title, subtitle };
}

function mapEventToTaskStatus(eventName: string): WorkflowTaskStatus {
  if (eventName === STEP_TASK_RUN_EVENTS.RunCompleted || eventName === STEP_TASK_RUN_EVENTS.TeamRunCompleted) {
    return 'completed';
  }

  if (eventName === STEP_TASK_RUN_EVENTS.RunError || eventName === STEP_TASK_RUN_EVENTS.TeamRunError) {
    return 'error';
  }

  if (eventName === STEP_TASK_RUN_EVENTS.RunCancelled || eventName === STEP_TASK_RUN_EVENTS.TeamRunCancelled) {
    return 'cancelled';
  }

  return 'running';
}

function mapWorkflowStatusToTaskStatus(status: WorkflowStatus): WorkflowTaskStatus {
  if (status === 'completed') return 'completed';
  if (status === 'error') return 'error';
  if (status === 'cancelled') return 'cancelled';
  return 'running';
}

function mapExecutorStatus(row: Record<string, unknown>): WorkflowTaskStatus {
  const raw = row.status;
  if (raw === 'COMPLETED' || raw === 'SUCCESS') return 'completed';
  if (raw === 'ERROR' || raw === 'FAILED') return 'error';
  if (raw === 'CANCELLED') return 'cancelled';

  if (typeof row.success === 'boolean') {
    return row.success ? 'completed' : 'error';
  }

  return 'running';
}

function resolveToolPayloadFromHistoryEvent(event: WorkflowHistoryRunEvent): {
  toolCallId?: string;
  toolName?: string;
  toolArgs?: unknown;
  metricsDuration?: unknown;
  result?: unknown;
  images?: {
    id: string;
    content?: string;
    mimeType: string;
    url?: string;
    filepath?: string;
    source?: 'workspace' | 'url';
    altText?: string;
    contentOmitted?: boolean;
    contentBytes?: number;
  }[];
} {
  const raw = event as Record<string, unknown>;
  const nested = raw['tool'];
  const tool = nested && typeof nested === 'object' && !Array.isArray(nested) ? (nested as Record<string, unknown>) : {};
  const metrics = tool['metrics'] && typeof tool['metrics'] === 'object' ? (tool['metrics'] as Record<string, unknown>) : {};

  const toolCallId = tool['tool_call_id'] ?? tool['toolCallId'] ?? raw['tool_call_id'] ?? raw['toolCallId'];
  const toolName = tool['tool_name'] ?? tool['toolName'] ?? raw['tool_name'] ?? raw['toolName'];

  // 解析 images 字段（兼容老格式 content 和新格式 url/filepath+altText）
  const rawImages = tool['images'] ?? raw['images'];
  let images: import('@domain/workflow').WorkflowToolCallImage[] | undefined;
  if (Array.isArray(rawImages) && rawImages.length > 0) {
    images = (rawImages as Record<string, unknown>[])
      .filter((img) => img && typeof img === 'object')
      .map((img) => {
        const id = typeof img['id'] === 'string' ? img['id'] : '';
        const content = typeof img['content'] === 'string' ? img['content'] : undefined;
        const contentOmitted = img['contentOmitted'] === true
          || (img['content'] != null && typeof img['content'] === 'object' && (img['content'] as Record<string, unknown>)['omitted'] === true);
        const contentBytes = typeof img['contentBytes'] === 'number'
          ? img['contentBytes']
          : (img['content'] != null && typeof img['content'] === 'object'
            ? Number((img['content'] as Record<string, unknown>)['bytes']) || 0
            : 0);
        const mimeType =
          typeof img['mimeType'] === 'string'
            ? img['mimeType']
            : typeof img['mime_type'] === 'string'
              ? (img['mime_type'] as string)
              : 'image/png';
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
    String(raw['run_id'] ?? raw['runId'] ?? raw['workflow_run_id'] ?? raw['workflowRunId'] ?? ''),
    typeof toolCallId === 'string' ? toolCallId : '',
    images,
  );

  return {
    toolCallId: typeof toolCallId === 'string' ? toolCallId : undefined,
    toolName: typeof toolName === 'string' ? toolName : undefined,
    toolArgs: tool['tool_args'] ?? tool['toolArgs'] ?? raw['tool_args'] ?? raw['toolArgs'],
    metricsDuration: metrics['duration'] ?? raw['duration'],
    result: tool['result'] ?? raw['result'],
    images,
  };
}

function toToolText(input: unknown): string {
  if (input == null) return '';
  if (typeof input === 'string') return input;
  try {
    return JSON.stringify(input, null, 2);
  } catch {
    return String(input);
  }
}

function upsertHistoryToolCall(
  step: WorkflowStepViewModel,
  payload: {
    toolCallId: string;
    taskRunId: string;
    toolName?: string;
    toolArgs?: unknown;
    metricsDuration?: unknown;
    result?: unknown;
    images?: import('@domain/workflow').WorkflowToolCallImage[];
    status: 'running' | 'completed';
    eventAt: number;
  }
): void {
  const list = step.toolCalls ?? [];
  const idx = list.findIndex((item) => item.toolCallId === payload.toolCallId && item.taskRunId === payload.taskRunId);
  const existing = idx >= 0 ? list[idx] : null;
  const next: WorkflowToolCallItem = {
    toolCallId: payload.toolCallId,
    taskRunId: payload.taskRunId,
    toolName: payload.toolName?.trim() || existing?.toolName || '',
    toolArgs: toToolText(payload.toolArgs ?? existing?.toolArgs),
    metricsDuration: toToolText(payload.metricsDuration ?? existing?.metricsDuration),
    result: toToolText(payload.result ?? existing?.result),
    images: payload.images ?? existing?.images,
    status: payload.status,
    createdAt: existing?.createdAt ?? payload.eventAt,
    updatedAt: payload.eventAt,
  };

  if (idx >= 0) {
    list[idx] = next;
  } else {
    list.push(next);
  }

  step.toolCalls = list.sort((a, b) => a.createdAt - b.createdAt);
  step.updatedAt = Math.max(step.updatedAt, payload.eventAt);
}

function completeRunningToolCall(toolCall: WorkflowToolCallItem): WorkflowToolCallItem {
  return toolCall.status === 'running' ? { ...toolCall, status: 'completed' } : toolCall;
}

/** 后端把已结束的 run 误标成 running 时，按完结收口，避免步骤和子任务一直转圈。 */
function settleStaleRunningTimeline(timeline: WorkflowTimelineMessage): void {
  timeline.status = 'completed';
  if (timeline.prePlanSteps) {
    timeline.prePlanSteps = timeline.prePlanSteps.map((entry) =>
      entry.status === 'running' ? { ...entry, status: 'completed' } : entry
    );
  }
  if (timeline.pendingMainAgentToolCalls) {
    timeline.pendingMainAgentToolCalls = timeline.pendingMainAgentToolCalls.map(completeRunningToolCall);
  }
  timeline.steps = timeline.steps.map((step) => {
    const next: WorkflowStepViewModel = {
      ...step,
      status: step.status === 'running' ? 'completed' : step.status,
      toolCalls: step.toolCalls?.map(completeRunningToolCall),
    };
    if (step.taskBundle) {
      next.taskBundle = updateTaskBundleStats({
        ...step.taskBundle,
        tabs: step.taskBundle.tabs.map((tab) => (tab.status === 'running' ? { ...tab, status: 'completed' } : tab)),
      });
    }
    if (step.planTaskCards) {
      next.planTaskCards = step.planTaskCards.map((card) => ({
        ...card,
        mainAgentToolCalls: card.mainAgentToolCalls?.map(completeRunningToolCall),
        subWorkflowSteps: card.subWorkflowSteps?.map((node) =>
          node.status === 'running' ? { ...node, status: 'completed' } : node
        ),
        taskBundle: updateTaskBundleStats({
          ...card.taskBundle,
          tabs: card.taskBundle.tabs.map((tab) => (tab.status === 'running' ? { ...tab, status: 'completed' } : tab)),
        }),
      }));
    }
    return next;
  });
}

function updateTaskBundleStats(bundle: WorkflowStepTaskBundle): WorkflowStepTaskBundle {
  const runningCount = bundle.tabs.filter((item) => item.status === 'running').length;
  const completedCount = bundle.tabs.filter((item) => item.status === 'completed').length;
  const failedCount = bundle.tabs.filter((item) => item.status === 'error').length;
  const cancelledCount = bundle.tabs.filter((item) => item.status === 'cancelled').length;

  const latest = bundle.tabs.slice().sort((a, b) => b.updatedAt - a.updatedAt)[0];
  const latestPrimary = resolveTaskTabPrimaryContent(latest?.replySegments);

  return {
    ...bundle,
    totalCount: bundle.tabs.length,
    runningCount,
    completedCount,
    failedCount,
    cancelledCount,
    latestActiveAt: latest?.updatedAt ?? bundle.latestActiveAt,
    summaryText: latest?.summaryText || latestPrimary
      ? truncate(latestPrimary || latest.summaryText)
      : '暂无子任务详情',
  };
}

function upsertTaskTab(
  step: WorkflowStepViewModel,
  payload: {
    runId: string;
    runType: 'run' | 'team';
    title?: string;
    subtitle?: string;
    status: WorkflowTaskStatus;
    createdAt: number;
    updatedAt: number;
    contentDelta?: string;
    reasoningDelta?: string;
    finalContent?: string;
  }
): void {
  const bundle = step.taskBundle ?? ensureTaskBundle(step.stepId);
  const tabIndex = bundle.tabs.findIndex((tab) => tab.runId === payload.runId);

  const previous = tabIndex >= 0 ? bundle.tabs[tabIndex] : null;
  let segments = migrateTaskTabSegments(
    previous ?? {
      tabId: `${step.stepId}-${payload.runId}`,
      runId: payload.runId,
      runType: payload.runType,
      title: payload.title ?? `任务 ${bundle.tabs.length + 1}`,
      status: payload.status,
      createdAt: payload.createdAt,
      updatedAt: payload.updatedAt,
      summaryText: '',
      stepId: step.stepId,
      stepName: step.stepName,
    }
  );
  if (payload.contentDelta) {
    segments = appendTaskTabRunContent(segments, payload.contentDelta);
  } else if (payload.reasoningDelta) {
    segments = appendTaskTabReasoning(segments, payload.reasoningDelta);
  }
  if (typeof payload.finalContent === 'string') {
    segments = applyTaskTabTerminalContent(segments, payload.status, payload.finalContent);
  }
  const primaryContent = resolveTaskTabPrimaryContent(segments);

  const next: WorkflowTaskTabItem = {
    tabId: previous?.tabId ?? `${step.stepId}-${payload.runId}`,
    runId: payload.runId,
    runType: payload.runType,
    title:
      previous?.title ??
      payload.title ??
      `任务 ${bundle.tabs.length + (tabIndex >= 0 ? 0 : 1)} (${payload.runType === 'team' ? 'Team' : 'Run'})`,
    subtitle: previous?.subtitle ?? payload.subtitle,
    status: payload.status,
    createdAt: previous?.createdAt ?? payload.createdAt,
    updatedAt: payload.updatedAt,
    summaryText: truncate(primaryContent || previous?.summaryText || ''),
    replySegments: segments.length > 0 ? segments : undefined,
    stepId: step.stepId,
    stepName: step.stepName,
  };

  if (tabIndex >= 0) {
    bundle.tabs[tabIndex] = next;
  } else {
    bundle.tabs.push(next);
  }

  step.taskBundle = updateTaskBundleStats(bundle);
  step.updatedAt = Math.max(step.updatedAt, payload.updatedAt);
}

function extractRuns(res: unknown): WorkflowHistoryRun[] {
  const runs = Array.isArray(res)
    ? res
    : ((res as { runs?: unknown[] })?.runs ??
      (res as { memory?: { runs?: unknown[] } })?.memory?.runs ??
      (res as { data?: { runs?: unknown[] } })?.data?.runs ??
      (res != null && typeof res === 'object' ? [res] : []));

  if (!Array.isArray(runs)) return [];
  return runs as WorkflowHistoryRun[];
}

/** 可选的初始映射 seed，用于 replay_events 连续调用时复用前次建立的映射关系 */
export interface RebuildTimelineSeedMaps {
  runToStepMap?: Record<string, string>;
  runToPlanWorkflowMap?: Record<string, string>;
  planBindingLookupMap?: Record<string, string>;
  /** 已有 timeline 的 steps，用于后续 replay 中子 agent 事件归属到已有 step */
  existingSteps?: WorkflowStepViewModel[];
  /** 上一片 flush 返回的续跑状态；有则只处理 run.events 里的新片 */
  resumeState?: TimelineRebuildResumeState;
}

export function rebuildTimelineFromRun(run: WorkflowHistoryRun, fallbackSessionId?: string, seedMaps?: RebuildTimelineSeedMaps): RebuildTimelineResult | null {
  const runId = toRunId(run);
  if (!runId) return null;

  const sessionId = toSessionId(run, fallbackSessionId);
  const createdAt = normalizeUnix(run.createdAt ?? run.created_at);
  const workflowId = (run.workflowId ?? run.workflow_id) || 'workflow';
  const workflowName = (run.workflowName ?? run.workflow_name) || 'Workflow';

  const resume = seedMaps?.resumeState;
  const stepMap = resume?.stepMap ?? new Map<string, WorkflowStepViewModel>();
  // 仅首片注入 baseline steps；续跑时 stepMap 已含已处理节点（含跨片 ToolCallStarted）
  if (!resume && seedMaps?.existingSteps) {
    for (const step of seedMaps.existingSteps) {
      stepMap.set(step.stepId, { ...step });
    }
  }
  const runToStepMap = resume?.runToStepMap ?? new Map<string, string>(Object.entries(seedMaps?.runToStepMap ?? {}));
  const runToPlanBindingMap = resume?.runToPlanBindingMap ?? new Map<string, string>(Object.entries(seedMaps?.runToPlanWorkflowMap ?? {}));
  const stepPlanNodeToBindingMap = resume?.stepPlanNodeToBindingMap ?? new Map<string, string>();
  /**
   * Plan 归属查找映射表，同时存两种格式的 key，都指向同一个卡片的 planBindingKey：
   * - `${stepId}::${planId}` 到 planBindingKey（供 runId 含 ":" 时使用）
   * - `${stepId}::${workflowId}` 到 planBindingKey（供 runId 不含 ":" 时使用）
   */
  const planBindingLookupMap: Record<string, string> = resume?.planBindingLookupMap ?? { ...(seedMaps?.planBindingLookupMap ?? {}) };
  /**
   * loop_execute StepStarted/StepCompleted 的延迟 buffer，keyed by stepId。
   * 等到首个 PlanExecutorNodeStarted 到来时先 flush，保证 execute_plan 在 UI 中位于任务卡片之前。
   */
  const pendingLoopExecute = resume?.pendingLoopExecute ?? new Map<string, PendingLoopExecuteBuffer>();

  let status: WorkflowStatus = resume?.status ?? resolveWorkflowStatus(run.status);
  let updatedAt = resume?.updatedAt ?? createdAt;
  let finalContent = resume?.finalContent ?? toWorkflowFinalContent(run.content);

  /** 历史 HITL 条目收集（UserResponseRecorded 事件） */
  const hitlItems: WorkflowHitlItem[] = resume?.hitlItems ?? [];

  /** 历史 Checkpoint 条目收集（WorkflowCheckpointCreated 事件） */
  const checkpointItems: WorkflowCheckpointItem[] = resume?.checkpointItems ?? [];

  /** Loop 模式：PlanUpdated 之前的顶级 step 事件（用于任务理解 thinking panel） */
  const prePlanSteps: import('@domain/workflow').PrePlanStepEntry[] = resume?.prePlanSteps ?? [];
  let hasPlanUpdated = resume?.hasPlanUpdated ?? false;

  /** 编排 agent thinking 内容累加（stepName=loop_execute, agentId=main-agent 的 ToolCallStarted） */

  /** RunIntermediateContent 累加（主 agent） */
  let intermediateContentAccum = resume?.intermediateContentAccum ?? '';

  /** RunIntermediateContent 累加（子 run，按 runId 分组） */
  const intermediateContentByRunId = resume?.intermediateContentByRunId ?? new Map<string, string>();

  /** main-agent 结果区有序片段（RunContent + UserSteerMessage） */
  let mainAgentReplySegments: WorkflowMainAgentReplySegment[] = resume?.mainAgentReplySegments ?? [];

  /** execute_plan step 建立前的 main-agent toolCall 暂存（!runId.includes(':')） */
  const pendingMainAgentToolCalls: WorkflowToolCallItem[] = resume?.pendingMainAgentToolCalls ?? [];
  /** task_execute_tool 在 plan 卡片建立前的暂存，key 为 planId */
  const pendingPlanToolCalls: Record<string, WorkflowToolCallItem[]> = resume?.pendingPlanToolCalls ?? {};

  /** 子 workflow 内部 step 节点收集，keyed by 子 workflow 的 runId（含 ":"） */
  const subWorkflowStepsByRunId = resume?.subWorkflowStepsByRunId ?? new Map<string, import('@domain/workflow').SubWorkflowStepNode[]>();

  const events = Array.isArray(run.events) ? run.events : [];
  let carryEventAt = resume?.carryEventAt ?? createdAt;

  for (const rawEvent of events) {
    try {
    const event = rawEvent as WorkflowHistoryRunEvent;
    const eventName = event.event;
    if (!eventName) continue;

    const parsedAt = parseEventCreatedAtUnix(event.createdAt ?? event.created_at);
    const eventAt = parsedAt ?? carryEventAt;
    if (parsedAt != null) {
      carryEventAt = parsedAt;
    }
    const streamToMainChat = isStreamToMainChat(event.metadata);

    if (eventName === WORKFLOW_EVENTS.WorkflowCompleted) {
      status = 'completed';
      const content = toWorkflowFinalContent(event.content);
      if (content && !flattenMainAgentReplySegments(mainAgentReplySegments).trim()) {
        finalContent = content;
      }
      continue;
    }

    if (eventName === WORKFLOW_EVENTS.WorkflowError || eventName === ERROR_EVENTS.HILError) {
      status = 'error';
      const content = toWorkflowFinalContent(event.content);
      if (content) {
        if (flattenMainAgentReplySegments(mainAgentReplySegments).trim()) {
          mainAgentReplySegments = appendRunContentToSegments(mainAgentReplySegments, content);
        } else {
          finalContent = content;
        }
      }
      continue;
    }

    if (eventName === WORKFLOW_EVENTS.WorkflowCancelled) {
      status = 'cancelled';
      const content = toWorkflowFinalContent(event.content);
      if (content && !/^Run\s+[\w-]+\s+was cancelled\.?$/i.test(content.trim())) {
        if (flattenMainAgentReplySegments(mainAgentReplySegments).trim()) {
          mainAgentReplySegments = appendRunContentToSegments(mainAgentReplySegments, content);
        } else {
          finalContent = content;
        }
      }
      continue;
    }

    const stepId = (event.stepId ?? event.step_id) || '';
    const stepName = normalizeStepName(event.stepName ?? event.step_name);
    const stepIndex =
      typeof (event.stepIndex ?? event.step_index) === 'number' ? Number(event.stepIndex ?? event.step_index) : Number.MAX_SAFE_INTEGER;

    // 子 workflow 内部 step 事件收集（runId 含 ":" 且为 StepStarted/StepCompleted/Error/Cancelled）
    const eventRunId = (event.runId ?? event.run_id) || '';
    if (eventRunId.includes(':') && !streamToMainChat && (eventName === WORKFLOW_EVENTS.StepStarted || eventName === WORKFLOW_EVENTS.StepCompleted)) {
      const nodes = subWorkflowStepsByRunId.get(eventRunId) ?? [];
      const effectiveStepId = stepId || `${stepName}-${stepIndex}`;
      const existing = nodes.find(n => n.stepId === effectiveStepId);
      if (eventName === WORKFLOW_EVENTS.StepStarted) {
        if (!existing) {
          nodes.push({ stepId: effectiveStepId, stepName, status: 'running', createdAt: eventAt });
        }
      } else {
        // StepCompleted
        if (existing) {
          existing.status = 'completed';
        } else {
          nodes.push({ stepId: effectiveStepId, stepName, status: 'completed', createdAt: eventAt });
        }
      }
      subWorkflowStepsByRunId.set(eventRunId, nodes);
      // 不 continue，仍然让后续逻辑处理（非 DISPLAY 步骤会被跳过）
    }

    if (eventName === WORKFLOW_EVENTS.StepStarted) {
      const title = STEP_TITLE_MAP[stepName] ?? stepName;
      const icon = STEP_ICON_MAP[stepName] ?? 'default';
      const effectiveStepId = stepId || `${stepName}-${stepIndex}`;
      // loop_execute 需要等到首个 PlanExecutorNodeStarted 后再插入，保证 UI 顺序正确
      if ((event.stepName ?? event.step_name) === 'loop_execute' && effectiveStepId) {
        pendingLoopExecute.set(effectiveStepId, {
          startStepId: effectiveStepId,
          startArgs: { stepName, stepIndex, title, icon, eventAt },
          flushed: false,
        });
        continue;
      }
      ensureStep(stepMap, effectiveStepId, {
        stepName,
        stepIndex,
        displayName: title,
        iconKey: icon,
        status: 'running',
        createdAt: eventAt,
        updatedAt: eventAt,
        taskBundle: ensureTaskBundle(effectiveStepId),
      });
      // 收集 PlanUpdated 之前的顶级 step 到 prePlanSteps
      if (!hasPlanUpdated && stepName) {
        const existing = prePlanSteps.find(e => e.stepName === stepName);
        if (!existing) {
          prePlanSteps.push({ stepName, status: 'running', createdAt: eventAt });
        }
      }
      continue;
    }

    if (eventName === WORKFLOW_EVENTS.StepCompleted) {
      // loop_execute StepCompleted：若 buffer 存在且未 flush，暂存 completion 信息
      if ((event.stepName ?? event.step_name) === 'loop_execute' && stepId) {
        const pending = pendingLoopExecute.get(stepId);
        if (pending && !pending.flushed) {
          pending.completionArgs = { content: event.content, eventAt };
          continue;
        }
      }

      const existingStep = findExistingStep(stepMap, {
        stepId,
        stepName,
        stepIndex,
      });
      if (!existingStep) {
        continue;
      }

      // 保护已有的 display step name（如 execute_plan）不被 loop_execute 等覆盖
      const resolvedStepName = resolveStepNameForTaskEvent(existingStep.stepName, stepName);
      const step = ensureStep(stepMap, existingStep.stepId, {
        stepName: resolvedStepName,
        stepIndex: stepIndex === Number.MAX_SAFE_INTEGER ? existingStep.stepIndex : stepIndex,
        displayName: STEP_TITLE_MAP[resolvedStepName] ?? resolvedStepName,
        iconKey: STEP_ICON_MAP[resolvedStepName] ?? 'default',
        status: 'completed',
        createdAt: existingStep.createdAt,
        updatedAt: eventAt,
      });

      step.rawContent = event.content;
      step.renderContent = buildStepRenderContent(resolvedStepName, event.content);
      step.status = 'completed';
      step.updatedAt = Math.max(step.updatedAt, eventAt);
      // 收集 PlanUpdated 之前的顶级 step 完成状态
      if (!hasPlanUpdated && resolvedStepName) {
        const existing = prePlanSteps.find(e => e.stepName === resolvedStepName);
        if (existing) {
          existing.status = 'completed';
        } else {
          prePlanSteps.push({ stepName: resolvedStepName, status: 'completed', createdAt: eventAt });
        }
      }
      continue;
    }

    if (eventName === 'CustomEvent') {
      const customEventName = event.customEvent ?? event.custom_event;

      // PlanUpdated：goal 为 orchestrate step，steps 为 flatten_plan step，记录 plan_id→agent_id 映射
      if (customEventName === 'PlanUpdated') {
        hasPlanUpdated = true;
        const rawEvent = event as Record<string, unknown>;
        const goal = rawEvent['goal'] as string | undefined;
        const rawSteps = rawEvent['steps'] as Array<Record<string, unknown>> | undefined;
        // 后端常用 step_id 对齐 PlanExecutor.plan_id；兼容 plan_id
        const planItems: Array<{ plan_id: string; description: string; status?: string }> = Array.isArray(rawSteps)
          ? rawSteps.map((s) => ({
              plan_id: String(s['plan_id'] ?? s['planId'] ?? s['step_id'] ?? s['stepId'] ?? ''),
              description: String(s['description'] ?? ''),
              status: typeof s['status'] === 'string' ? s['status'] : undefined,
            }))
          : [];

        // 若 PlanExecutor 已先建卡（空 description 占位），用 PlanUpdated 描述回填标题
        if (planItems.length > 0) {
          for (const step of stepMap.values()) {
            if (step.stepName !== 'execute_plan' && step.stepName !== 'loop_execute') continue;
            const cards = step.planTaskCards ?? [];
            if (cards.length === 0) continue;
            let changed = false;
            const nextCards = cards.map((card) => {
              for (const item of planItems) {
                if (!item.plan_id || !item.description.trim()) continue;
                if (!card.planBindingKey.endsWith(`::${item.plan_id}`)) continue;
                if (card.planDescription === item.description.trim()) return card;
                changed = true;
                return { ...card, planDescription: item.description.trim(), updatedAt: eventAt };
              }
              return card;
            });
            if (changed) {
              step.planTaskCards = nextCards;
              step.updatedAt = Math.max(step.updatedAt, eventAt);
            }
          }
        }

        // 创建/更新 orchestrate 步骤
        if (goal) {
          const orchestrateId = `orchestrate-${runId}`;
          const orchestrateStep = ensureStep(stepMap, orchestrateId, {
            stepName: 'orchestrate',
            stepIndex: 0,
            displayName: STEP_TITLE_MAP['orchestrate'] ?? 'orchestrate',
            iconKey: STEP_ICON_MAP['orchestrate'] ?? 'default',
            status: 'completed',
            createdAt: eventAt,
            updatedAt: eventAt,
            taskBundle: ensureTaskBundle(orchestrateId),
          });
          orchestrateStep.renderContent = buildStepRenderContent('orchestrate', { goal });
          orchestrateStep.status = 'completed';
          orchestrateStep.updatedAt = eventAt;
        }

        // 创建/更新 flatten_plan 步骤
        if (planItems.length > 0) {
          const flattenId = `flatten-plan-${runId}`;
          const flattenStep = ensureStep(stepMap, flattenId, {
            stepName: 'flatten_plan',
            stepIndex: 1,
            displayName: STEP_TITLE_MAP['flatten_plan'] ?? 'flatten_plan',
            iconKey: STEP_ICON_MAP['flatten_plan'] ?? 'default',
            status: 'completed',
            createdAt: eventAt,
            updatedAt: eventAt,
            taskBundle: ensureTaskBundle(flattenId),
          });
          const prevVersion = flattenStep.planVersion ?? 0;
          const isOverwrite = !!flattenStep.renderContent;
          flattenStep.renderContent = buildStepRenderContent('flatten_plan', {
            steps: planItems.map((item, i) => ({
              step_number: i + 1,
              task_description: item.description,
              status: normalizePlanStepStatus(item.status),
            })),
          });
          flattenStep.planVersion = isOverwrite ? prevVersion + 1 : prevVersion;
          flattenStep.status = 'completed';
          flattenStep.updatedAt = eventAt;
        }

        continue;
      }

      // file_download：将下载文件附加到 execute_plan / loop_execute 步骤
      // 后端用 event_name 字段标识 file_download，custom_event 可能为空
      const eventNameField = (event as Record<string, unknown>)['event_name'] ?? (event as Record<string, unknown>)['eventName'];
      if (customEventName === 'file_download' || eventNameField === 'file_download') {
        const payload = (event as Record<string, unknown>)['payload'] as Record<string, unknown> | undefined;
        const rawFiles = payload?.['files'] ?? (event as Record<string, unknown>)['files'];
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
          // 优先找 stepId 对应的步骤；子 agent 事件（runId 含 ":"）stepId 对不上主 step，跳过 stepId 查找
          const runEventId = (event.runId ?? event.run_id) || '';
          const isChildAgent = runEventId.includes(':');
          let targetStep: ReturnType<typeof stepMap.get> | undefined;
          if (stepId && !isChildAgent) targetStep = stepMap.get(stepId);
          if (!targetStep) {
            for (const [, s] of stepMap) {
              if (s.stepName === 'execute_plan' || s.stepName === 'loop_execute') {
                targetStep = s;
                break;
              }
            }
          }
          if (targetStep) {
            const existing = targetStep.downloadFiles ?? [];
            const existingUrls = new Set(existing.map((f) => f.url));
            const newFiles = files.filter((f) => !existingUrls.has(f.url));
            if (newFiles.length > 0) {
              targetStep.downloadFiles = [...existing, ...newFiles];
            }
          }
        }
        continue;
      }

      // UserSteerMessage：动态上下文
      if (customEventName === 'UserSteerMessage') {
        const steerRunId = (event.runId ?? event.run_id) || '';
        const steerMessages = extractSteerMessagesFromPayload(
          (event as Record<string, unknown>)['payload'] ?? event.payload
        );
        if (steerRunId && steerMessages.length > 0) {
          if (steerRunId.includes(':') && !streamToMainChat) {
            const planIdFromRunId = steerRunId.substring(0, steerRunId.indexOf(':'));
            const suffix = `::${planIdFromRunId}`;
            let ownerStepId: string | undefined;
            let planBindingKey: string | undefined;
            for (const bindingKey of Object.keys(planBindingLookupMap)) {
              if (bindingKey.endsWith(suffix)) {
                const sepIdx = bindingKey.indexOf('::');
                if (sepIdx > 0) ownerStepId = bindingKey.substring(0, sepIdx);
                planBindingKey = planBindingLookupMap[bindingKey];
                break;
              }
            }
            const ownerStep = ownerStepId ? stepMap.get(ownerStepId) : undefined;
            if (ownerStep) {
              const step = ensureStep(stepMap, ownerStep.stepId, {
                stepName: ownerStep.stepName,
                stepIndex: ownerStep.stepIndex,
                displayName: ownerStep.displayName,
                iconKey: ownerStep.iconKey,
                status: ownerStep.status,
                createdAt: ownerStep.createdAt,
                updatedAt: eventAt,
                taskBundle: ownerStep.taskBundle ?? ensureTaskBundle(ownerStep.stepId),
              });
              mutateTaskTabSegmentsInPlace(step, steerRunId, planBindingKey, (segments) =>
                appendTaskTabSteer(segments, steerMessages, eventAt)
              );
            }
          } else {
            const evAgentId = (event.agentId ?? event.agent_id) || '';
            const evAgentName = (event.agentName ?? event.agent_name) || '';
            if (isMainAgentRun(evAgentId, evAgentName, steerRunId, event.metadata)) {
              mainAgentReplySegments = appendSteerToSegments(mainAgentReplySegments, steerMessages, eventAt);
            }
          }
        }
        continue;
      }

      // WorkflowCheckpointCreated：主 agent 内容流插入 checkpoint 卡片（按到达顺序）
      if (customEventName === 'WorkflowCheckpointCreated') {
        const rawEvent = event as Record<string, unknown>;
        const nested =
          rawEvent['content'] && typeof rawEvent['content'] === 'object' && !Array.isArray(rawEvent['content'])
            ? (rawEvent['content'] as Record<string, unknown>)
            : rawEvent['payload'] && typeof rawEvent['payload'] === 'object' && !Array.isArray(rawEvent['payload'])
              ? (rawEvent['payload'] as Record<string, unknown>)
              : undefined;
        const checkpointKey = String(
          rawEvent['checkpoint_key'] ??
            rawEvent['checkpointKey'] ??
            nested?.['checkpoint_key'] ??
            nested?.['checkpointKey'] ??
            ''
        );
        if (checkpointKey && !checkpointItems.some((it) => it.checkpointKey === checkpointKey)) {
          const sourceAgentRunId = String(
            rawEvent['source_agent_run_id'] ??
              rawEvent['sourceAgentRunId'] ??
              nested?.['source_agent_run_id'] ??
              nested?.['sourceAgentRunId'] ??
              ''
          );
          checkpointItems.push({
            checkpointKey,
            index: checkpointItems.length + 1,
            createdAt: eventAt,
            messageIndex:
              Number(
                rawEvent['message_index'] ??
                  rawEvent['messageIndex'] ??
                  nested?.['message_index'] ??
                  nested?.['messageIndex'] ??
                  0
              ) || 0,
            continueFrom:
              Number(
                rawEvent['continue_from'] ??
                  rawEvent['continueFrom'] ??
                  nested?.['continue_from'] ??
                  nested?.['continueFrom'] ??
                  0
              ) || 0,
            status: String(
              rawEvent['checkpoint_status'] ??
                rawEvent['checkpointStatus'] ??
                nested?.['checkpoint_status'] ??
                nested?.['checkpointStatus'] ??
                ''
            ),
            sourceAgentRunId: sourceAgentRunId || undefined,
            stepId: event.stepId ?? event.step_id,
          });
          mainAgentReplySegments = appendCheckpointToSegments(mainAgentReplySegments, checkpointKey);
        }
        continue;
      }

      // UserResponseRecorded：历史 HITL 回显（已提交状态）
      if (customEventName === 'UserResponseRecorded') {
        const rawEvent = event as Record<string, unknown>;
        const userResponses = (rawEvent['user_responses'] ?? rawEvent['userResponses']) as Record<string, unknown>[] | undefined;
        if (Array.isArray(userResponses) && userResponses.length > 0) {
          // 收集已有的 executorId，用于去重（前面的 UserResponseRecorded 可能已创建过）
          const existingExecutorIds = new Set<string>();
          for (const item of hitlItems) {
            for (const req of item.state.requirements) {
              if (req.executorId) existingExecutorIds.add(req.executorId);
            }
          }

          // 每个 user_responses item 对应一个独立的 HITL requirement
          const requirements: WorkflowHitlRequirement[] = [];
          for (let idx = 0; idx < userResponses.length; idx++) {
            const resp = userResponses[idx];
            const respId = String(resp['id'] ?? `hist-${runId}-${idx}`);

            // 选择题：user_selections
            const rawSelections = (resp['user_selections'] ?? resp['userSelections']) as Record<string, unknown>[] | undefined;
            const feedbackSchemas: WorkflowHitlFeedbackSchema[] = Array.isArray(rawSelections)
              ? rawSelections.map((sel) => ({
                  question: String(sel['question'] ?? ''),
                  header: '',
                  multiSelect: false,
                  selectedOptions: Array.isArray(sel['selected_options'] ?? sel['selectedOptions'])
                    ? ((sel['selected_options'] ?? sel['selectedOptions']) as string[])
                    : null,
                  allowFreeText: false,
                  options: [], // 历史事件无完整选项列表，仅回显已选
                }))
              : [];

            // 填空题：user_inputs
            const rawInputs = (resp['user_inputs'] ?? resp['userInputs']) as Record<string, unknown>[] | undefined;
            const inputSchemas: WorkflowHitlInputSchema[] = Array.isArray(rawInputs)
              ? rawInputs.map((inp) => ({
                  name: String(inp['fieldName'] ?? inp['field_name'] ?? inp['name'] ?? ''),
                  fieldType: 'str',
                  description: String(inp['description'] ?? ''),
                  value: inp['value'] != null ? String(inp['value']) : null,
                }))
              : [];

            // 如果该 executorId 已存在（由 StepExecutorPaused 创建），更新为已提交状态
            if (existingExecutorIds.has(respId)) {
              for (let i = 0; i < hitlItems.length; i++) {
                const item = hitlItems[i];
                const reqIdx = item.state.requirements.findIndex((r) => r.executorId === respId);
                if (reqIdx < 0) continue;

                const oldReq2 = item.state.requirements[reqIdx];
                const oldFbMap2 = new Map<string, string>();
                for (const fb of oldReq2.feedbackSchemas) {
                  if (fb.sourceToolName) oldFbMap2.set(fb.question, fb.sourceToolName);
                }
                const oldInMap2 = new Map<string, string>();
                for (const inp of oldReq2.inputSchemas) {
                  if (inp.sourceToolName) oldInMap2.set(inp.name, inp.sourceToolName);
                }

                const updatedReq: WorkflowHitlRequirement = {
                  ...oldReq2,
                  answered: true,
                  feedbackSchemas: feedbackSchemas.map((fb) => ({
                    ...fb,
                    sourceToolName: oldFbMap2.get(fb.question) || fb.sourceToolName,
                  })),
                  inputSchemas: inputSchemas.map((inp) => ({
                    ...inp,
                    sourceToolName: oldInMap2.get(inp.name) || inp.sourceToolName,
                  })),
                };
                const updatedRequirements = [
                  ...item.state.requirements.slice(0, reqIdx),
                  updatedReq,
                  ...item.state.requirements.slice(reqIdx + 1),
                ];
                const allAnswered = updatedRequirements.every((r) => r.answered);
                hitlItems[i] = {
                  // 保留原 id：segment 流按 hitlId 引用此 item，id 必须稳定
                  id: item.id,
                  placement: item.placement,
                  createdAt: item.createdAt,
                  state: {
                    ...item.state,
                    requirements: updatedRequirements,
                    submitted: allAnswered,
                  },
                };
                break;
              }
              continue;
            }

            requirements.push({
              executorId: respId,
              raw: resp,
              feedbackSchemas,
              inputSchemas,
              answered: true,
              originalIndex: idx,
            });
          }

          // 只有存在新的（未去重掉的）requirements 时才创建 HITL item
          if (requirements.length > 0) {
            // 根据当前 steps 判断 placement
            const hasExecutePlan = Array.from(stepMap.values()).some((s) => s.stepName === 'execute_plan' || s.stepName === 'loop_execute');
            const hasPlanStep = Array.from(stepMap.values()).some((s) => s.stepName === 'flatten_plan');
            let placement: WorkflowHitlPlacement;
            if (hasExecutePlan) {
              placement = 'in_execute_plan';
            } else if (!hasPlanStep) {
              placement = 'before_steps';
            } else {
              placement = 'after_steps';
            }

            const hitlItemId1 = buildStableHitlItemId({
              executorIds: requirements.map((r) => r.executorId),
              fallbackKey: `${runId}-${hitlItems.length}`,
            });
            if (hitlItems.some((item) => item.id === hitlItemId1)) continue;
            hitlItems.push({
              id: hitlItemId1,
              placement,
              createdAt: eventAt,
              state: {
                sessionId,
                runId,
                hitlType: 'main',
                requirements,
                rawStepRequirements: [],
                submitted: true,
              },
            });
            mainAgentReplySegments = appendHitlToSegments(mainAgentReplySegments, hitlItemId1);
          }
        }
        continue;
      }

      // RemoteAgentHITLRequest：子 agent HITL 未提交（paused 状态）
      if (customEventName === 'RemoteAgentHITLRequest') {
        const rawEvent = event as Record<string, unknown>;
        const hitlId = String(rawEvent['hitl_id'] ?? rawEvent['hitlId'] ?? '');
        if (!hitlId) continue;

        // external_execution=true：服务端外部审核，前端仅展示等待提示
        const externalExecution = rawEvent['external_execution'] === true || rawEvent['externalExecution'] === true;

        // 解析选择题
        const rawFeedback = (rawEvent['user_feedback_schema'] ?? rawEvent['userFeedbackSchema']) as Record<string, unknown>[] | undefined;
        const feedbackSchemas: WorkflowHitlFeedbackSchema[] = Array.isArray(rawFeedback)
          ? rawFeedback.map((sel) => ({
              question: String(sel['question'] ?? ''),
              header: String(sel['header'] ?? ''),
              multiSelect: !!(sel['multi_select'] ?? sel['multiSelect']),
              selectedOptions: null,
              allowFreeText: !!(sel['allow_free_text'] ?? sel['allowFreeText']),
              options: Array.isArray(sel['options'])
                ? (sel['options'] as Record<string, unknown>[]).map((opt) => ({
                    ...resolveHitlOptionLabel(opt['label'], opt['description']),
                    selected: false,
                  }))
                : [],
              id: sel['id'] != null ? String(sel['id']) : undefined,
            }))
          : [];

        // 解析填空题
        const rawInputs = (
          rawEvent['user_input_schema'] ?? rawEvent['userInputSchema']
          ?? rawEvent['user_input_fields'] ?? rawEvent['userInputFields']
        ) as Record<string, unknown>[] | undefined;
        const inputSchemas: WorkflowHitlInputSchema[] = Array.isArray(rawInputs)
          ? rawInputs.map((inp) => ({
              name: String(inp['fieldName'] ?? inp['field_name'] ?? inp['name'] ?? ''),
              fieldType: String(inp['field_type'] ?? inp['fieldType'] ?? 'str'),
              description: String(inp['fieldDescription'] ?? inp['field_description'] ?? inp['description'] ?? ''),
              value: null,
              id: inp['id'] != null ? String(inp['id']) : undefined,
            }))
          : [];

        // 解析二次确认
        const rawConfirmations = (rawEvent['confirmation_requests'] ?? rawEvent['confirmationRequests']) as Record<string, unknown>[] | undefined;
        const confirmationRequests = Array.isArray(rawConfirmations)
          ? rawConfirmations.map((c) => ({
              id: String(c['id'] ?? ''),
              toolName: String(c['tool_name'] ?? c['toolName'] ?? ''),
              message: c['message'] != null ? String(c['message']) : null,
              note: c['note'] != null ? String(c['note']) : null,
              confirmed: null,
              rejectNote: '',
            }))
          : [];


        // 解析输出审核
        const rawOutputReviews = (rawEvent['output_review_requests'] ?? rawEvent['outputReviewRequests']) as Record<string, unknown>[] | undefined;
        const outputReviewRequests = Array.isArray(rawOutputReviews)
          ? rawOutputReviews.map((r) => ({
              id: String(r['id'] ?? ''),
              message: String(r['message'] ?? ''),
              isPostExecution: !!(r['is_post_execution'] ?? r['isPostExecution']),
              approved: (r['approved'] === true ? true : r['approved'] === false ? false : null) as boolean | null,
            }))
          : [];
        console.log('[rebuildTimeline] RemoteAgentHITLRequest', { hitlId, externalExecution, feedbackCount: feedbackSchemas.length, inputCount: inputSchemas.length, confirmationCount: confirmationRequests.length, outputReviewCount: outputReviewRequests.length });

        // 解析 tools 数组，注入 sourceToolName + toolArgs（Resumed 无此信息，需在 Request 时记录）
        const rawTools = rawEvent['tools'];
        if (Array.isArray(rawTools)) {
          const toolsMap = new Map<string, { name: string; args?: unknown }>();
          for (const t of rawTools as Record<string, unknown>[]) {
            const tid = String(t['tool_call_id'] ?? t['toolCallId'] ?? '');
            const tname = String(t['tool_name'] ?? t['toolName'] ?? '');
            if (tid) toolsMap.set(tid, { name: tname, args: t['tool_args'] ?? t['toolArgs'] });
          }
          const setSource = (arr: Array<{ id?: string; sourceToolName?: string }>) => {
            for (const item of arr) {
              if (item.id && toolsMap.has(item.id)) {
                item.sourceToolName = toolsMap.get(item.id)!.name;
              }
            }
          };
          setSource(feedbackSchemas as Array<{ id?: string; sourceToolName?: string }>);
          setSource(inputSchemas as Array<{ id?: string; sourceToolName?: string }>);
          // confirmation 同样注入 toolArgs
          for (const c of confirmationRequests as Array<{ id: string; sourceToolName?: string; toolArgs?: unknown }>) {
            const info = toolsMap.get(c.id);
            if (info) {
              c.sourceToolName = info.name;
              c.toolArgs = info.args;
            }
          }
        }

        // 收集已有 executorId 去重
        const existingExecutorIds = new Set<string>();
        for (const item of hitlItems) {
          for (const req of item.state.requirements) {
            if (req.executorId) existingExecutorIds.add(req.executorId);
          }
        }
        if (existingExecutorIds.has(hitlId)) continue;

        if (!externalExecution && feedbackSchemas.length === 0 && inputSchemas.length === 0 && confirmationRequests.length === 0 && outputReviewRequests.length === 0) continue;

        const hasExecutePlan = Array.from(stepMap.values()).some((s) => s.stepName === 'execute_plan' || s.stepName === 'loop_execute');
        const hasPlanStep = Array.from(stepMap.values()).some((s) => s.stepName === 'flatten_plan');
        let placement: WorkflowHitlPlacement;
        if (hasExecutePlan) {
          placement = 'in_execute_plan';
        } else if (!hasPlanStep) {
          placement = 'before_steps';
        } else {
          placement = 'after_steps';
        }

        const hitlItemId2 = buildStableHitlItemId({
          remoteHitlId: hitlId,
          fallbackKey: `${runId}-remote-req`,
        });
        if (hitlItems.some((item) => item.id === hitlItemId2)) continue;
        hitlItems.push({
          id: hitlItemId2,
          placement,
          createdAt: eventAt,
          state: {
            sessionId,
            runId,
            hitlType: 'remote',
            remoteHitlId: hitlId,
            requirements: externalExecution ? [] : [
              {
                executorId: hitlId,
                raw: rawEvent,
                feedbackSchemas,
                inputSchemas,
                confirmationRequests: confirmationRequests.length > 0 ? confirmationRequests : undefined,
                outputReviewRequests: outputReviewRequests.length > 0 ? outputReviewRequests : undefined,

                answered: false,
                originalIndex: 0,
              },
            ],
            rawStepRequirements: [],
            submitted: false,
            externalExecution: externalExecution || undefined,
          },
        });
        mainAgentReplySegments = appendHitlToSegments(mainAgentReplySegments, hitlItemId2);
        continue;
      }

      // RemoteAgentHITLResumed：子 agent HITL 回显（已提交状态）
      // 和 UserResponseRecorded 类似，用 hitl_id 匹配或创建 HITL 组件
      if (customEventName === 'RemoteAgentHITLResumed') {
        const rawEvent = event as Record<string, unknown>;
        const hitlId = String(rawEvent['hitl_id'] ?? rawEvent['hitlId'] ?? '');
        if (!hitlId) continue;

        // 优先匹配 externalExecution 类型（通过 remoteHitlId，因为 requirements 为空）
        let handledExternal = false;
        for (let i = 0; i < hitlItems.length; i++) {
          if (hitlItems[i].state.remoteHitlId === hitlId && hitlItems[i].state.externalExecution) {
            const removedId = hitlItems[i].id;
            hitlItems.splice(i, 1);
            mainAgentReplySegments = removeHitlSegment(mainAgentReplySegments, removedId);
            handledExternal = true;
            break;
          }
        }
        if (handledExternal) continue;

        // 收集已有 executorId 去重
        const existingExecutorIds = new Set<string>();
        for (const item of hitlItems) {
          for (const req of item.state.requirements) {
            if (req.executorId) existingExecutorIds.add(req.executorId);
          }
        }
        if (existingExecutorIds.has(hitlId)) {
          // 已存在：找到对应 item，替换 requirement 为已回答状态（和 applyRemoteHitlResumed 一致）
          const rawSelections = (rawEvent['user_selections'] ?? rawEvent['userSelections']) as Record<string, unknown>[] | undefined;
          const resumedFeedback: WorkflowHitlFeedbackSchema[] = Array.isArray(rawSelections)
            ? rawSelections.map((sel) => ({
                question: String(sel['question'] ?? ''),
                header: String(sel['header'] ?? ''),
                multiSelect: !!(sel['multi_select'] ?? sel['multiSelect']),
                selectedOptions: Array.isArray(sel['selected_options'] ?? sel['selectedOptions'])
                  ? ((sel['selected_options'] ?? sel['selectedOptions']) as string[])
                  : null,
                allowFreeText: false,
                options: [], // 仅回显，无需完整选项（和实时流 applyRemoteHitlResumed 一致）
              }))
            : [];
          const rawInputs = (rawEvent['user_inputs'] ?? rawEvent['userInputs']) as Record<string, unknown>[] | undefined;
          const resumedInputs: WorkflowHitlInputSchema[] = Array.isArray(rawInputs)
            ? rawInputs.map((inp) => ({
                name: String(inp['fieldName'] ?? inp['field_name'] ?? inp['name'] ?? ''),
                fieldType: 'str',
                description: String(inp['description'] ?? ''),
                value: inp['value'] != null ? String(inp['value']) : null,
              }))
            : [];

          for (let i = 0; i < hitlItems.length; i++) {
            const item = hitlItems[i];

            // externalExecution 类型通过 remoteHitlId 匹配（requirements 为空）
            if (item.state.remoteHitlId === hitlId && item.state.externalExecution) {
              const removedId = item.id;
              hitlItems.splice(i, 1);
              mainAgentReplySegments = removeHitlSegment(mainAgentReplySegments, removedId);
              break;
            }

            const reqIdx = item.state.requirements.findIndex((r) => r.executorId === hitlId);
            if (reqIdx < 0) continue;

            // 从 requirement 继承 sourceToolName（Resumed 带 tools 信息）
            const oldReq = item.state.requirements[reqIdx];
            const oldFbMap = new Map<string, string>();
            for (const fb of oldReq.feedbackSchemas) {
              if (fb.sourceToolName) oldFbMap.set(fb.question, fb.sourceToolName);
            }
            const oldInMap = new Map<string, string>();
            for (const inp of oldReq.inputSchemas) {
              if (inp.sourceToolName) oldInMap.set(inp.name, inp.sourceToolName);
            }

            const updatedReq: WorkflowHitlRequirement = {
              ...oldReq,
              answered: true,
              feedbackSchemas: resumedFeedback.map((fb) => ({
                ...fb,
                sourceToolName: oldFbMap.get(fb.question) || fb.sourceToolName,
              })),
              inputSchemas: resumedInputs.map((inp) => ({
                ...inp,
                sourceToolName: oldInMap.get(inp.name) || inp.sourceToolName,
              })),
              // 将 Resumed 中的 confirmations 合并回原有 confirmationRequests
              confirmationRequests: (() => {
                const rawConfirmations = (rawEvent['confirmations']) as Record<string, unknown>[] | undefined;
                const answerMap = new Map<string, { confirmed: boolean; note: string | null }>();
                if (Array.isArray(rawConfirmations)) {
                  for (const c of rawConfirmations as Record<string, unknown>[]) {
                    const cid = String(c['id'] ?? '');
                    if (cid) answerMap.set(cid, { confirmed: c['confirmed'] === true, note: c['note'] != null ? String(c['note']) : null });
                  }
                }
                const list = (oldReq.confirmationRequests ?? []).map((c) => {
                  const ans = answerMap.get(c.id);
                  if (!ans) return c;
                  return { ...c, confirmed: ans.confirmed, rejectNote: ans.note ?? '' };
                });
                return list.length > 0 ? list : undefined;
              })(),
              outputReviewRequests: (() => {
                const rawOutputReviews = (rawEvent['output_reviews'] ?? rawEvent['outputReviews']) as Record<string, unknown>[] | undefined;
                const reviewMap = new Map<string, boolean>();
                if (Array.isArray(rawOutputReviews)) {
                  for (const r of rawOutputReviews as Record<string, unknown>[]) {
                    const rid = String(r['id'] ?? '');
                    if (rid) reviewMap.set(rid, r['approved'] === true);
                  }
                }
                const list = (oldReq.outputReviewRequests ?? []).map((r) => {
                  const approved = reviewMap.get(r.id);
                  if (approved === undefined) return r;
                  return { ...r, approved };
                });
                return list.length > 0 ? list : undefined;
              })(),
            };
            const updatedRequirements = [
              ...item.state.requirements.slice(0, reqIdx),
              updatedReq,
              ...item.state.requirements.slice(reqIdx + 1),
            ];
            const allAnswered = updatedRequirements.every((r) => r.answered);
            hitlItems[i] = {
              // 保留原 id：segment 流按 hitlId 引用此 item，id 必须稳定
              id: item.id,
              placement: item.placement,
              createdAt: item.createdAt,
              state: {
                ...item.state,
                requirements: updatedRequirements,
                submitted: allAnswered,
              },
            };
            break;
          }
          continue;
        }

        // 解析选择题
        const rawSelections = (rawEvent['user_selections'] ?? rawEvent['userSelections']) as Record<string, unknown>[] | undefined;
        const feedbackSchemas: WorkflowHitlFeedbackSchema[] = Array.isArray(rawSelections)
          ? rawSelections.map((sel) => ({
              question: String(sel['question'] ?? ''),
              header: String(sel['header'] ?? ''),
              multiSelect: !!(sel['multi_select'] ?? sel['multiSelect']),
              selectedOptions: Array.isArray(sel['selected_options'] ?? sel['selectedOptions'])
                ? ((sel['selected_options'] ?? sel['selectedOptions']) as string[])
                : null,
              allowFreeText: false,
              options: [],
            }))
          : [];

        // 解析填空题
        const rawInputs = (rawEvent['user_inputs'] ?? rawEvent['userInputs']) as Record<string, unknown>[] | undefined;
        const inputSchemas: WorkflowHitlInputSchema[] = Array.isArray(rawInputs)
          ? rawInputs.map((inp) => ({
              name: String(inp['fieldName'] ?? inp['field_name'] ?? inp['name'] ?? ''),
              fieldType: 'str',
              description: '',
              value: inp['value'] != null ? String(inp['value']) : null,
            }))
          : [];

        // 补全 confirmation 状态：在 Request 记录时若 Resumed 已触发
        const rawConfirmationAnswers = rawEvent['confirmations'] as Record<string, unknown>[] | undefined;
        const confirmationReqs = Array.isArray(rawConfirmationAnswers)
          ? rawConfirmationAnswers.map((c) => ({
              id: String(c['id'] ?? ''),
              toolName: '',
              message: null as null,
              note: null as null,
              confirmed: c['confirmed'] === true,
              rejectNote: c['note'] != null ? String(c['note']) : '',
            }))
          : [];

        const rawOutputReviewAnswers = rawEvent['output_reviews'] as Record<string, unknown>[] | undefined;
        const outputReviewReqs = Array.isArray(rawOutputReviewAnswers)
          ? rawOutputReviewAnswers.map((r) => ({
              id: String(r['id'] ?? ''),
              message: '',
              isPostExecution: false,
              approved: r['approved'] === true,
            }))
          : [];

        if (feedbackSchemas.length === 0 && inputSchemas.length === 0 && confirmationReqs.length === 0 && outputReviewReqs.length === 0) continue;

        const hasExecutePlan = Array.from(stepMap.values()).some((s) => s.stepName === 'execute_plan' || s.stepName === 'loop_execute');
        const hasPlanStep = Array.from(stepMap.values()).some((s) => s.stepName === 'flatten_plan');
        let placement: WorkflowHitlPlacement;
        if (hasExecutePlan) {
          placement = 'in_execute_plan';
        } else if (!hasPlanStep) {
          placement = 'before_steps';
        } else {
          placement = 'after_steps';
        }

        const hitlItemId3 = buildStableHitlItemId({
          remoteHitlId: hitlId,
          fallbackKey: `${runId}-remote-resumed`,
        });
        if (hitlItems.some((item) => item.id === hitlItemId3)) continue;
        hitlItems.push({
          id: hitlItemId3,
          placement,
          state: {
            sessionId,
            runId,
            hitlType: 'remote',
            remoteHitlId: hitlId,
            requirements: [
              {
                executorId: hitlId,
                raw: rawEvent,
                feedbackSchemas,
                inputSchemas,
                confirmationRequests: confirmationReqs.length > 0 ? confirmationReqs : undefined,
                outputReviewRequests: outputReviewReqs.length > 0 ? outputReviewReqs : undefined,
                answered: true,
                originalIndex: 0,
              },
            ],
            rawStepRequirements: [],
            submitted: true,
          },
        });
        mainAgentReplySegments = appendHitlToSegments(mainAgentReplySegments, hitlItemId3);
        continue;
      }

      if (customEventName !== 'PlanExecutorNodeStarted' && customEventName !== 'PlanExecutorNodeCompleted') {
        continue;
      }

      // PlanExecutorNodeCompleted(failed) -> 根据 planId + remoteRunId 找到对应子任务 tab 标记为失败
      if (customEventName === 'PlanExecutorNodeCompleted') {
        const raw = event as Record<string, unknown>;
        const nodeStatus = raw['nodeStatus'] ?? raw['node_status'];
        if (nodeStatus !== 'failed') continue;

        const rawPlanId = raw['plan_id'] ?? raw['planId'];
        const planIdStr = typeof rawPlanId === 'string' ? rawPlanId.trim() : undefined;
        const rawRemoteRunId = raw['remoteRunId'] ?? raw['remote_run_id'];
        const remoteRunId = typeof rawRemoteRunId === 'string' ? rawRemoteRunId.trim() : undefined;
        if (!planIdStr || !remoteRunId) continue;

        // 通过 planId 查找 planBindingKey
        const completedSuffix = `::${planIdStr}`;
        let matchedPlanBindingKey: string | undefined;
        let matchedOwnerStepId: string | undefined;
        for (const [bindingKey, mappedValue] of Object.entries(planBindingLookupMap)) {
          if (bindingKey.endsWith(completedSuffix)) {
            matchedPlanBindingKey = mappedValue;
            const sepIdx = bindingKey.indexOf('::');
            if (sepIdx > 0) matchedOwnerStepId = bindingKey.substring(0, sepIdx);
            break;
          }
        }
        if (!matchedPlanBindingKey || !matchedOwnerStepId) continue;

        const ownerStep = stepMap.get(matchedOwnerStepId);
        if (!ownerStep) continue;

        // 在 plan card 的 tabs 中找到 remoteRunId 匹配的 tab
        const cards = ownerStep.planTaskCards ?? [];
        const cardIndex = cards.findIndex((c) => c.planBindingKey === matchedPlanBindingKey);
        if (cardIndex < 0) continue;

        const card = cards[cardIndex];
        const tabIndex = card.taskBundle.tabs.findIndex((tab) => {
          const parts = tab.runId.split(':');
          return parts.length >= 2 ? parts[1] === remoteRunId : tab.runId === remoteRunId;
        });
        if (tabIndex < 0) continue; // 找不到则静默忽略

        // 标记 tab 为 error 并重新 bundle 计数
        const updatedTabs = [...card.taskBundle.tabs];
        updatedTabs[tabIndex] = { ...updatedTabs[tabIndex], status: 'error', updatedAt: eventAt };
        const updatedBundle: WorkflowStepTaskBundle = {
          ...card.taskBundle,
          tabs: updatedTabs,
          totalCount: updatedTabs.length,
          runningCount: updatedTabs.filter((t) => t.status === 'running').length,
          completedCount: updatedTabs.filter((t) => t.status === 'completed').length,
          failedCount: updatedTabs.filter((t) => t.status === 'error').length,
          cancelledCount: updatedTabs.filter((t) => t.status === 'cancelled').length,
          latestActiveAt: eventAt,
        };
        const updatedCards = [...cards];
        updatedCards[cardIndex] = { ...card, taskBundle: updatedBundle, updatedAt: eventAt };
        ownerStep.planTaskCards = updatedCards;
        ownerStep.updatedAt = Math.max(ownerStep.updatedAt, eventAt);

        continue;
      }

      // 首个 PlanExecutorNodeStarted：先 flush 掉 buffer 的 loop_execute StepStarted/StepCompleted
      // HITL 流程中 stepId 可能改变，精确匹配失败时回退到未 flush 的条目
      if (stepId) {
        let pending = pendingLoopExecute.get(stepId);
        if (!pending || pending.flushed) {
          for (const [, entry] of pendingLoopExecute) {
            if (!entry.flushed) {
              pending = entry;
              break;
            }
          }
        }
        if (pending && !pending.flushed) {
          pending.flushed = true;
          const { startStepId, startArgs, completionArgs } = pending;
          // 插入 StepStarted
          ensureStep(stepMap, startStepId, {
            stepName: startArgs.stepName,
            stepIndex: startArgs.stepIndex,
            displayName: startArgs.title,
            iconKey: startArgs.icon,
            status: completionArgs ? 'completed' : 'running',
            createdAt: startArgs.eventAt,
            updatedAt: completionArgs ? completionArgs.eventAt : startArgs.eventAt,
            taskBundle: ensureTaskBundle(startStepId),
          });
          // 插入 StepCompleted（如已缓存）
          if (completionArgs) {
            const flushedStep = stepMap.get(startStepId);
            if (flushedStep) {
              const resolvedName = resolveStepNameForTaskEvent(flushedStep.stepName, startArgs.stepName);
              flushedStep.rawContent = completionArgs.content;
              flushedStep.renderContent = buildStepRenderContent(resolvedName, completionArgs.content);
              flushedStep.status = 'completed';
              flushedStep.updatedAt = completionArgs.eventAt;
            }
          }
        }
      }

      let existingStep = findExistingStep(stepMap, {
        stepId,
        stepName: 'execute_plan',
        stepIndex,
      });
      // replay 缺口：前面的 loop_execute / execute_plan StepStarted 可能已丢失。
      // 与实时链路 upsertPlanTaskCardStart(forceCreate) 对齐，用本事件合成任务执行步骤，否则无法建卡。
      if (!existingStep) {
        const syntheticStepId =
          typeof stepId === 'string' && stepId.trim() !== ''
            ? stepId.trim()
            : `execute_plan-${stepIndex === Number.MAX_SAFE_INTEGER ? 'replay' : stepIndex}`;
        existingStep = ensureStep(stepMap, syntheticStepId, {
          stepName: 'execute_plan',
          stepIndex,
          displayName: STEP_TITLE_MAP.execute_plan,
          iconKey: STEP_ICON_MAP.execute_plan ?? 'rocket',
          status: 'running',
          createdAt: eventAt,
          updatedAt: eventAt,
          taskBundle: ensureTaskBundle(syntheticStepId),
        });
      }

      const step = ensureStep(stepMap, existingStep.stepId, {
        stepName: existingStep.stepName,
        stepIndex: existingStep.stepIndex,
        displayName: existingStep.displayName,
        iconKey: existingStep.iconKey,
        status: existingStep.status,
        createdAt: existingStep.createdAt,
        updatedAt: eventAt,
        taskBundle: existingStep.taskBundle ?? ensureTaskBundle(existingStep.stepId),
      });

      // 分别获取 workflow_id 和 plan_id
      const raw = event as Record<string, unknown>;
      const rawWorkflowId = (event.workflowId ?? event.workflow_id) as string | undefined;
      const planWorkflowId = typeof rawWorkflowId === 'string' && rawWorkflowId.trim() !== '' ? rawWorkflowId.trim() : undefined;
      const planNodeName = raw['plan_id'] ?? raw['planId'];
      const planIdStr = typeof planNodeName === 'string' && planNodeName.trim() !== '' ? planNodeName.trim() : undefined;

      // 没有 planId 则不创建；plan_description 允许为空（用 planId 占位）
      const planDesc = resolvePlanDescriptionFromEvent(event);
      const hasPlanDesc = typeof planDesc === 'string' && planDesc.trim() !== '';
      if (!planIdStr) {
        continue;
      }
      const effectivePlanDesc = hasPlanDesc ? planDesc!.trim() : planIdStr;

      // planBindingKey 优先用 planId（区分同一 step 下多个 plan），兜底用 planWorkflowId
      const planBindingKey = toPlanBindingKey(step.stepId, planIdStr ?? planWorkflowId!);

      const planCard = ensurePlanTaskCard(step, {
        planBindingKey,
        planWorkflowId: planWorkflowId ?? '',
        planDescription: effectivePlanDesc,
        createdAt: eventAt,
        updatedAt: eventAt,
      });

      if (!planCard) {
        continue;
      }

      // 迁移 pendingPlanToolCalls 到新建卡片
      const cardPlanId = planIdStr ?? planWorkflowId;
      if (cardPlanId && pendingPlanToolCalls[cardPlanId]?.length) {
        const planIdSuffix = `::${cardPlanId}`;
        const cardIdx = (step.planTaskCards ?? []).findIndex((c) => c.planBindingKey.endsWith(planIdSuffix));
        if (cardIdx >= 0) {
          const card = step.planTaskCards![cardIdx];
          const existingIds = new Set((card.mainAgentToolCalls ?? []).map((t) => t.toolCallId));
          const toMigrate = pendingPlanToolCalls[cardPlanId].filter((t) => !existingIds.has(t.toolCallId));
          if (toMigrate.length > 0) {
            step.planTaskCards![cardIdx] = {
              ...card,
              mainAgentToolCalls: [...(card.mainAgentToolCalls ?? []), ...toMigrate].sort((a, b) => a.createdAt - b.createdAt)
            };
          }
        }
        delete pendingPlanToolCalls[cardPlanId];
      }

      // 同时注册两种 lookup key：stepId::planId 和 stepId::workflowId
      if (planIdStr) {
        const lookupByPlanId = toPlanBindingKey(step.stepId, planIdStr);
        if (lookupByPlanId) {
          planBindingLookupMap[lookupByPlanId] = planBindingKey;
        }
        stepPlanNodeToBindingMap.set(`${step.stepId}::${planIdStr}`, planBindingKey);
      }
      if (planWorkflowId) {
        const lookupByWorkflowId = toPlanBindingKey(step.stepId, planWorkflowId);
        if (lookupByWorkflowId) {
          planBindingLookupMap[lookupByWorkflowId] = planBindingKey;
        }
      }

      continue;
    }

    // StepExecutorPaused：主 agent HITL（历史 rundetail 与 replay_events 都走这里）
    if (eventName === 'StepExecutorPaused') {
      const rawEvent = event as Record<string, unknown>;
      const rawRequirements = (rawEvent['executor_requirements'] ?? rawEvent['executorRequirements']) as Record<string, unknown>[] | undefined;
      const requirements = Array.isArray(rawRequirements) ? rawRequirements : [];
      const rawStepRequirementsField = (rawEvent['step_requirements'] ?? rawEvent['stepRequirements']) as unknown[] | undefined;
      const rawStepRequirements = Array.isArray(rawStepRequirementsField) ? rawStepRequirementsField : [rawEvent];

      // 收集已有 executorId 去重
      const existingExecutorIds = new Set<string>();
      for (const item of hitlItems) {
        for (const req of item.state.requirements) {
          if (req.executorId) existingExecutorIds.add(req.executorId);
        }
      }

      const parsedReqs: WorkflowHitlRequirement[] = [];
      for (let idx = 0; idx < requirements.length; idx++) {
        const reqItem = requirements[idx];
        const parsed = parseExecutorHitlRequirement(reqItem, idx);
        if (existingExecutorIds.has(parsed.executorId)) continue;
        parsedReqs.push(parsed);
      }

      if (parsedReqs.length > 0) {
        const unanswered = parsedReqs.filter((r) => !r.answered);
        const answeredReqs = parsedReqs.filter((r) => r.answered);

        const hasExecutePlan = Array.from(stepMap.values()).some((s) => s.stepName === 'execute_plan' || s.stepName === 'loop_execute');
        const hasPlanStep = Array.from(stepMap.values()).some((s) => s.stepName === 'flatten_plan');
        let placement: WorkflowHitlPlacement;
        if (hasExecutePlan) {
          placement = 'in_execute_plan';
        } else if (!hasPlanStep) {
          placement = 'before_steps';
        } else {
          placement = 'after_steps';
        }

        if (unanswered.length > 0) {
          const hitlItemId4a = buildStableHitlItemId({
            executorIds: unanswered.map((r) => r.executorId),
            fallbackKey: `${runId}-paused-${hitlItems.length}`,
          });
          if (!hitlItems.some((item) => item.id === hitlItemId4a)) {
            hitlItems.push({
              id: hitlItemId4a,
              placement,
              createdAt: eventAt,
              state: {
                sessionId,
                runId,
                hitlType: 'main',
                requirements: unanswered,
                rawStepRequirements,
                submitted: false,
              },
            });
            mainAgentReplySegments = appendHitlToSegments(mainAgentReplySegments, hitlItemId4a);
          }
        }
        if (answeredReqs.length > 0) {
          const hitlItemId4b = buildStableHitlItemId({
            executorIds: answeredReqs.map((r) => r.executorId),
            fallbackKey: `${runId}-answered-${hitlItems.length}`,
          });
          if (!hitlItems.some((item) => item.id === hitlItemId4b)) {
            hitlItems.push({
              id: hitlItemId4b,
              placement,
              createdAt: eventAt,
              state: {
                sessionId,
                runId,
                hitlType: 'main',
                requirements: answeredReqs,
                rawStepRequirements,
                submitted: true,
              },
            });
            mainAgentReplySegments = appendHitlToSegments(mainAgentReplySegments, hitlItemId4b);
          }
        }
      }
      continue;
    }

    // RunIntermediateContent / TeamRunIntermediateContent 累加（需在 isRunEvent 过滤前处理）
    if (eventName === 'RunIntermediateContent' || eventName === 'TeamRunIntermediateContent') {
      const content = toText(event.content);
      if (content) {
        const eventRunId = (event.runId ?? event.run_id) || '';
        if (eventRunId.includes(':') && !streamToMainChat) {
          // 子 run → 按 runId 分组累加
          const prev = intermediateContentByRunId.get(eventRunId) ?? '';
          intermediateContentByRunId.set(eventRunId, prev + content);
        } else {
          // 主 agent → timeline 级累加
          intermediateContentAccum += content;
        }
      }
      continue;
    }

    const isRunEvent = Object.values(STEP_TASK_RUN_EVENTS).includes(eventName as never);
    if (
      eventName === 'ToolCallStarted' ||
      eventName === 'ToolCallCompleted' ||
      eventName === 'TeamToolCallStarted' ||
      eventName === 'TeamToolCallCompleted'
    ) {
      const runEventId = (event.runId ?? event.run_id) || '';
      const tool = resolveToolPayloadFromHistoryEvent(event);
      if (!tool.toolCallId || !runEventId) continue;
      if (streamToMainChat) continue;

      // 子 agent 事件：runId 包含 ":"，通过 planId 后缀匹配找到所属主 step
      if (runEventId.includes(':')) {
        const planIdFromRunId = runEventId.substring(0, runEventId.indexOf(':'));
        const suffix = `::${planIdFromRunId}`;
        let ownerStepId: string | undefined;
        for (const bindingKey of Object.keys(planBindingLookupMap)) {
          if (bindingKey.endsWith(suffix)) {
            const sepIdx = bindingKey.indexOf('::');
            if (sepIdx > 0) ownerStepId = bindingKey.substring(0, sepIdx);
            break;
          }
        }
        const ownerStep = ownerStepId ? stepMap.get(ownerStepId) : undefined;
        if (ownerStep) {
          const step = ensureStep(stepMap, ownerStep.stepId, {
            stepName: ownerStep.stepName,
            stepIndex: ownerStep.stepIndex,
            displayName: ownerStep.displayName,
            iconKey: ownerStep.iconKey,
            status: ownerStep.status,
            createdAt: ownerStep.createdAt,
            updatedAt: eventAt,
            taskBundle: ownerStep.taskBundle ?? ensureTaskBundle(ownerStep.stepId),
          });
          let planBindingKey: string | undefined;
          for (const bindingKey of Object.keys(planBindingLookupMap)) {
            if (bindingKey.endsWith(suffix)) {
              planBindingKey = planBindingLookupMap[bindingKey];
              break;
            }
          }
          upsertHistoryToolCall(step, {
            toolCallId: tool.toolCallId,
            taskRunId: runEventId,
            toolName: tool.toolName,
            toolArgs: tool.toolArgs,
            metricsDuration: tool.metricsDuration,
            result: tool.result,
            images: tool.images,
            status: eventName === 'ToolCallCompleted' || eventName === 'TeamToolCallCompleted' ? 'completed' : 'running',
            eventAt,
          });
          if (eventName === 'ToolCallStarted' || eventName === 'TeamToolCallStarted') {
            mutateTaskTabSegmentsInPlace(step, runEventId, planBindingKey, (segments) =>
              appendTaskTabToolCall(segments, tool.toolCallId!)
            );
          }
        }
        continue;
      }

      // 主 workflow 事件：走常规 step 查找
      const mappedStepId = runToStepMap.get(runEventId);
      const existingStep = findExistingStep(stepMap, {
        stepId: stepId || mappedStepId,
        fallbackStepId: mappedStepId,
        stepName: stepName === 'unknown_step' ? 'execute_plan' : stepName,
        stepIndex,
      });

      // 主 agent toolCall：UI 只从 execute_plan / pending 展示；挂到 orchestrate/loop_execute 会导致刷新后丢失
      const isMainAgentTool = !runEventId.includes(':');
      let resolvedStep = existingStep;
      if (isMainAgentTool && (!resolvedStep || resolvedStep.stepName !== 'execute_plan')) {
        let execStep: WorkflowStepViewModel | null = null;
        for (const s of stepMap.values()) {
          if (s.stepName === 'execute_plan') {
            execStep = s;
            break;
          }
        }
        if (execStep) {
          resolvedStep = execStep;
        } else {
          const toolStatus: 'running' | 'completed' =
            eventName === 'ToolCallCompleted' || eventName === 'TeamToolCallCompleted' ? 'completed' : 'running';
          const dummy: WorkflowStepViewModel = {
            stepId: '__pending__',
            stepName: 'execute_plan',
            stepIndex: 0,
            displayName: '',
            iconKey: 'default',
            status: 'running',
            createdAt: eventAt,
            updatedAt: eventAt,
            taskBundle: ensureTaskBundle('__pending__'),
            toolCalls: pendingMainAgentToolCalls as WorkflowToolCallItem[],
          };
          upsertHistoryToolCall(dummy, {
            toolCallId: tool.toolCallId!,
            taskRunId: runEventId,
            toolName: tool.toolName,
            toolArgs: tool.toolArgs,
            metricsDuration: tool.metricsDuration,
            result: tool.result,
            images: tool.images,
            status: toolStatus,
            eventAt,
          });
          continue;
        }
      }

      if (!resolvedStep) {
        continue;
      }

      const step = ensureStep(stepMap, resolvedStep.stepId, {
        stepName: resolvedStep.stepName,
        stepIndex: resolvedStep.stepIndex,
        displayName: resolvedStep.displayName,
        iconKey: resolvedStep.iconKey,
        status: resolvedStep.status,
        createdAt: resolvedStep.createdAt,
        updatedAt: eventAt,
        taskBundle: resolvedStep.taskBundle ?? ensureTaskBundle(resolvedStep.stepId),
      });

      // 仅迁入 execute_plan（UI 从 step.toolCalls 展示）；无 execute_plan 时保留 pending 供简单问答历史渲染
      if (pendingMainAgentToolCalls.length > 0 && step.stepName === 'execute_plan') {
        const existingIds = new Set((step.toolCalls ?? []).map((t) => t.toolCallId));
        for (const pending of pendingMainAgentToolCalls) {
          if (!existingIds.has(pending.toolCallId)) {
            upsertHistoryToolCall(step, {
              toolCallId: pending.toolCallId,
              taskRunId: pending.taskRunId,
              toolName: pending.toolName,
              toolArgs: pending.toolArgs,
              metricsDuration: pending.metricsDuration,
              result: pending.result,
              images: pending.images,
              status: pending.status,
              eventAt: pending.createdAt,
            });
            existingIds.add(pending.toolCallId);
          }
        }
        pendingMainAgentToolCalls.length = 0;
      }

      upsertHistoryToolCall(step, {
        toolCallId: tool.toolCallId,
        taskRunId: runEventId,
        toolName: tool.toolName,
        toolArgs: tool.toolArgs,
        metricsDuration: tool.metricsDuration,
        result: tool.result,
        images: tool.images,
        status: eventName === 'ToolCallCompleted' || eventName === 'TeamToolCallCompleted' ? 'completed' : 'running',
        eventAt,
      });
      if (
        runEventId.includes(':') &&
        (eventName === 'ToolCallStarted' || eventName === 'TeamToolCallStarted')
      ) {
        const planBindingKey = runToPlanBindingMap.get(runEventId);
        mutateTaskTabSegmentsInPlace(step, runEventId, planBindingKey, (segments) =>
          appendTaskTabToolCall(segments, tool.toolCallId!)
        );
      }

      // task_execute_tool: 同时归属到对应 plan 卡片
      if (tool.toolName === 'task_execute_tool' && tool.toolCallId) {
        const rawArgs = tool.toolArgs && typeof tool.toolArgs === 'object' ? (tool.toolArgs as Record<string, unknown>) : {};
        const planIdFromArgs = rawArgs['step_id'] ?? rawArgs['stepId'];
        const planId = typeof planIdFromArgs === 'string' && planIdFromArgs.trim() ? planIdFromArgs.trim() : null;
        if (planId) {
          const tc: WorkflowToolCallItem = {
            toolCallId: tool.toolCallId,
            taskRunId: runEventId,
            toolName: tool.toolName ?? '',
            toolArgs: typeof tool.toolArgs === 'string' ? tool.toolArgs : (tool.toolArgs != null ? JSON.stringify(tool.toolArgs, null, 2) : ''),
            metricsDuration: typeof tool.metricsDuration === 'string' ? tool.metricsDuration : '',
            result: typeof tool.result === 'string' ? tool.result : '',
            status: eventName === 'ToolCallCompleted' || eventName === 'TeamToolCallCompleted' ? 'completed' : 'running',
            createdAt: eventAt,
            updatedAt: eventAt,
          };
          // 找到 planBindingKey 后缀为 ::planId 的卡片
          let hit = false;
          const planIdSuffix = `::${planId}`;
          outer: for (const s of stepMap.values()) {
            for (let ci = 0; ci < (s.planTaskCards ?? []).length; ci++) {
              const card = s.planTaskCards![ci];
              if (card.planBindingKey.endsWith(planIdSuffix)) {
                const existingIds = new Set((card.mainAgentToolCalls ?? []).map((t) => t.toolCallId));
                if (!existingIds.has(tc.toolCallId)) {
                  const nextTcs = [...(card.mainAgentToolCalls ?? []), tc].sort((a, b) => a.createdAt - b.createdAt);
                  s.planTaskCards![ci] = { ...card, mainAgentToolCalls: nextTcs };
                } else {
                  const idx2 = (card.mainAgentToolCalls ?? []).findIndex((t) => t.toolCallId === tc.toolCallId);
                  if (idx2 >= 0) s.planTaskCards![ci].mainAgentToolCalls![idx2] = tc;
                }
                hit = true;
                break outer;
              }
            }
          }
          if (!hit) {
            pendingPlanToolCalls[planId] = pendingPlanToolCalls[planId] ?? [];
            const pi = pendingPlanToolCalls[planId].findIndex((t) => t.toolCallId === tc.toolCallId);
            if (pi >= 0) pendingPlanToolCalls[planId][pi] = tc;
            else pendingPlanToolCalls[planId].push(tc);
          }
        }
      }

      continue;
    }

    if (!isRunEvent) continue;

    const runEventId = (event.runId ?? event.run_id) || '';
    if (!runEventId) continue;

    const eventContent = toText(event.content);
    const eventReasoning = toText(event.reasoning_content ?? event.reasoningContent);
    const useReasoning = isStrictEmptyRunContent(event.content) && !!eventReasoning;
    const { title: taskTitle, subtitle: taskSubtitle } = resolveTaskTitleFromEvent(event);
    const statusFromEvent = mapEventToTaskStatus(eventName);
    const isCompletedLike = statusFromEvent === 'completed' || statusFromEvent === 'error' || statusFromEvent === 'cancelled';

    const evAgentId = (event.agentId ?? event.agent_id) || '';
    const evAgentName = (event.agentName ?? event.agent_name) || '';

    if (
      isMainAgentRun(evAgentId, evAgentName, runEventId, event.metadata) &&
      (eventName === 'RunContent' || eventName === 'TeamRunContent')
    ) {
      if (eventContent) {
        mainAgentReplySegments = appendRunContentToSegments(mainAgentReplySegments, eventContent);
      } else if (useReasoning) {
        mainAgentReplySegments = appendReasoningToSegments(mainAgentReplySegments, eventReasoning);
      }
    }

    if (streamToMainChat) {
      continue;
    }

    // 子 agent 事件：runId 包含 ":"（格式为 planId:selfRunId），直接通过 planId 绑定到主 step 的 plan card
    const runIdColonIdx = runEventId.indexOf(':');
    if (runIdColonIdx > 0) {
      const planIdFromRunId = runEventId.substring(0, runIdColonIdx);
      // 通过 planId 后缀匹配在 planBindingLookupMap 中查找
      const suffix = `::${planIdFromRunId}`;
      let planBindingKey: string | undefined;
      let ownerStepId: string | undefined;
      for (const [bindingKey, mappedValue] of Object.entries(planBindingLookupMap)) {
        if (bindingKey.endsWith(suffix)) {
          planBindingKey = mappedValue;
          // 从 bindingKey 中提取 stepId（格式 stepId::planId）
          const sepIdx = bindingKey.indexOf('::');
          if (sepIdx > 0) ownerStepId = bindingKey.substring(0, sepIdx);
          break;
        }
      }
      // 兜底：从已缓存的 runToPlanBindingMap 找
      if (!planBindingKey) {
        planBindingKey = runToPlanBindingMap.get(runEventId);
        if (planBindingKey) {
          const sepIdx = planBindingKey.indexOf('::');
          if (sepIdx > 0) ownerStepId = planBindingKey.substring(0, sepIdx);
        }
      }
      if (planBindingKey) {
        runToPlanBindingMap.set(runEventId, planBindingKey);
      }
      // 用 ownerStepId 定位主流程步骤
      const ownerStep = ownerStepId ? stepMap.get(ownerStepId) : undefined;
      if (ownerStep && planBindingKey) {
        const step = ensureStep(stepMap, ownerStep.stepId, {
          stepName: ownerStep.stepName,
          stepIndex: ownerStep.stepIndex,
          displayName: ownerStep.displayName,
          iconKey: ownerStep.iconKey,
          status: ownerStep.status,
          createdAt: ownerStep.createdAt,
          updatedAt: eventAt,
          taskBundle: ownerStep.taskBundle ?? ensureTaskBundle(ownerStep.stepId),
        });
        upsertPlanTaskTab(step, {
          planBindingKey,
          runId: runEventId,
          runType: resolveRunType(eventName),
          title: taskTitle,
          subtitle: taskSubtitle,
          status: statusFromEvent,
          createdAt: eventAt,
          updatedAt: eventAt,
          contentDelta: isCompletedLike ? undefined : (eventContent || undefined),
          // reasoning 不走 terminal 通道，终态事件仍写入片段
          reasoningDelta: useReasoning ? eventReasoning : undefined,
          finalContent: isCompletedLike && eventContent ? eventContent : undefined,
        });
      }
      continue;
    }

    // 主 workflow 事件：走常规 step 查找
    const existingStep = findExistingStep(stepMap, {
      stepId,
      fallbackStepId: runToStepMap.get(runEventId),
      stepName,
      stepIndex,
    });
    if (!existingStep) continue;

    runToStepMap.set(runEventId, existingStep.stepId);

    // main-agent 是主 agent 输出，不参与 plan 归属
    const eventAgentId = event.agentId ?? event.agent_id;
    const isMainAgent = eventAgentId === 'main-agent' || streamToMainChat;

    // plan 归属查找：通过 planBindingLookupMap 统一查找
    let planBindingKey: string | undefined;
    if (!isMainAgent) {
      const runWorkflowId = event.workflowId ?? event.workflow_id;
      const lookupKey = runWorkflowId ? toPlanBindingKey(existingStep.stepId, runWorkflowId) : undefined;
      planBindingKey = lookupKey ? planBindingLookupMap[lookupKey] : undefined;
      // 兜底：从已缓存的 runToPlanBindingMap 找
      if (!planBindingKey) {
        planBindingKey = runToPlanBindingMap.get(runEventId);
      }
      // 最终兜底：stepPlanNodeToBindingMap
      if (!planBindingKey) {
        planBindingKey = stepPlanNodeToBindingMap.get(`${existingStep.stepId}::${stepName}`);
      }
    }
    if (planBindingKey) {
      runToPlanBindingMap.set(runEventId, planBindingKey);
    }

    const step = ensureStep(stepMap, existingStep.stepId, {
      stepName: resolveStepNameForTaskEvent(existingStep.stepName, stepName),
      stepIndex: stepIndex === Number.MAX_SAFE_INTEGER ? existingStep.stepIndex : stepIndex,
      displayName: STEP_TITLE_MAP[stepName] ?? stepName,
      iconKey: STEP_ICON_MAP[stepName] ?? 'default',
      status: existingStep.status,
      createdAt: existingStep.createdAt,
      updatedAt: eventAt,
      taskBundle: existingStep.taskBundle ?? ensureTaskBundle(existingStep.stepId),
    });

    upsertTaskTab(step, {
      runId: runEventId,
      runType: resolveRunType(eventName),
      title: taskTitle,
      subtitle: taskSubtitle,
      status: statusFromEvent,
      createdAt: eventAt,
      updatedAt: eventAt,
      contentDelta: isCompletedLike ? undefined : (eventContent || undefined),
      reasoningDelta: useReasoning ? eventReasoning : undefined,
      finalContent: isCompletedLike && eventContent ? eventContent : undefined,
    });

    upsertPlanTaskTab(step, {
      planBindingKey,
      runId: runEventId,
      runType: resolveRunType(eventName),
      title: taskTitle,
      subtitle: taskSubtitle,
      status: statusFromEvent,
      createdAt: eventAt,
      updatedAt: eventAt,
      contentDelta: isCompletedLike ? undefined : (eventContent || undefined),
      reasoningDelta: useReasoning ? eventReasoning : undefined,
      finalContent: isCompletedLike && eventContent ? eventContent : undefined,
    });
    } catch (err) {
      const failed = rawEvent as Record<string, unknown>;
      console.warn('[rebuildTimelineFromRun] skip event', {
        runId,
        event: failed?.['event'],
        err,
      });
    }
  }

  const stepResults = (run.stepResults ?? run.step_results) as Array<Record<string, unknown>> | undefined;
  if (Array.isArray(stepResults)) {
    for (let idx = 0; idx < stepResults.length; idx++) {
      const result = stepResults[idx] ?? {};
      const existingStep = findExistingStep(stepMap, {
        stepId: result.step_id as string | undefined,
        stepName: result.step_name as string | undefined,
        stepIndex: idx,
      });
      if (!existingStep) continue;

      const incomingStepName = normalizeStepName(result.step_name ?? existingStep.stepName);
      const resolvedStepName = resolveStepNameForTaskEvent(existingStep.stepName, incomingStepName);
      const step = ensureStep(stepMap, existingStep.stepId, {
        stepName: resolvedStepName,
        stepIndex: idx,
        displayName: STEP_TITLE_MAP[resolvedStepName] ?? resolvedStepName,
        iconKey: STEP_ICON_MAP[resolvedStepName] ?? 'default',
        status: 'completed',
        createdAt: existingStep.createdAt,
        updatedAt,
        taskBundle: existingStep.taskBundle ?? ensureTaskBundle(existingStep.stepId),
      });
      step.rawContent = result.content;
      step.renderContent = buildStepRenderContent(resolvedStepName, result.content);
    }
  }

  const runMetrics = extractRunMetricsFromStepResultsForTokenCost(stepResults);

  const stepExecutorRuns = (run.step_executor_runs ?? run.stepExecutorRuns) as Array<Record<string, unknown>> | undefined;
  if (Array.isArray(stepExecutorRuns)) {
    stepExecutorRuns.forEach((row, index) => {
      const stepId =
        (row.step_id as string | undefined) ??
        (row.stepId as string | undefined) ??
        (row.step_run_id as string | undefined) ??
        `executor-step-${index}`;
      const stepName = normalizeStepName((row.step_name as string | undefined) ?? row.stepName);
      const stepIndex = typeof row.step_index === 'number' ? row.step_index : Number.MAX_SAFE_INTEGER;
      const tabRunId =
        (row.run_id as string | undefined) ??
        (row.runId as string | undefined) ??
        (row.step_run_id as string | undefined) ??
        `executor-run-${index}`;

      const createdAtFromRow = normalizeUnix(row.created_at ?? row.createdAt ?? updatedAt);
      const existingStep = findExistingStep(stepMap, {
        stepId,
        stepName,
        stepIndex,
      });
      if (!existingStep) return;

      const resolvedStepName = resolveStepNameForTaskEvent(existingStep.stepName, stepName);
      const step = ensureStep(stepMap, existingStep.stepId, {
        stepName: resolvedStepName,
        stepIndex: stepIndex === Number.MAX_SAFE_INTEGER ? existingStep.stepIndex : stepIndex,
        displayName: STEP_TITLE_MAP[resolvedStepName] ?? resolvedStepName,
        iconKey: STEP_ICON_MAP[resolvedStepName] ?? 'default',
        status: existingStep.status,
        createdAt: existingStep.createdAt,
        updatedAt: createdAtFromRow,
        taskBundle: existingStep.taskBundle ?? ensureTaskBundle(existingStep.stepId),
      });

      const runType = String(row.executor_type ?? '')
        .toLowerCase()
        .includes('team')
        ? 'team'
        : 'run';
      const taskTitleRaw = row.agent_name ?? row.agentName ?? row.team_name ?? row.teamName;
      const taskTitle = typeof taskTitleRaw === 'string' && taskTitleRaw.trim() !== '' ? taskTitleRaw.trim() : undefined;
      const content = toText(
        row.content ?? row.output ?? row.result ?? (row.step_response as Record<string, unknown> | undefined)?.content
      );

      upsertTaskTab(step, {
        runId: tabRunId,
        runType,
        title: taskTitle,
        status: mapExecutorStatus(row),
        createdAt: createdAtFromRow,
        updatedAt: createdAtFromRow,
        finalContent: content || undefined,
      });
    });
  }

  const steps = Array.from(stepMap.values())
    .map((step) => {
      const nextStep: WorkflowStepViewModel = {
        ...step,
        updatedAt: status === 'running' ? step.updatedAt : Math.max(step.updatedAt, updatedAt),
      };

      if (status !== 'running' && nextStep.status === 'running') {
        nextStep.status = status;
      }

      if (nextStep.taskBundle && status !== 'running') {
        const terminalTaskStatus = mapWorkflowStatusToTaskStatus(status);
        const tabs = nextStep.taskBundle.tabs.map((tab) => {
          if (tab.status !== 'running') {
            return tab;
          }

          return {
            ...tab,
            status: terminalTaskStatus,
            updatedAt: Math.max(tab.updatedAt, updatedAt),
          };
        });

        nextStep.taskBundle = updateTaskBundleStats({
          ...nextStep.taskBundle,
          tabs,
          latestActiveAt: Math.max(nextStep.taskBundle.latestActiveAt, updatedAt),
        });
      }

      // workflow 结束时，将 flatten_plan 步骤中所有 plan item 的 status 置为 null（隐藏状态图标）
      if (
        status !== 'running' &&
        nextStep.renderContent &&
        nextStep.renderContent.type === 'flatten_plan' &&
        nextStep.renderContent.steps.length > 0
      ) {
        nextStep.renderContent = {
          ...nextStep.renderContent,
          steps: nextStep.renderContent.steps.map((item) => ({
            ...item,
            status: null,
          })),
        };
      }

      if (nextStep.planTaskCards && nextStep.planTaskCards.length > 0 && status !== 'running') {
        const terminalTaskStatus = mapWorkflowStatusToTaskStatus(status);
        nextStep.planTaskCards = nextStep.planTaskCards.map((card) => {
          const tabs = card.taskBundle.tabs.map((tab) => {
            if (tab.status !== 'running') {
              return tab;
            }

            return {
              ...tab,
              status: terminalTaskStatus,
              updatedAt: Math.max(tab.updatedAt, updatedAt),
            };
          });

          return {
            ...card,
            updatedAt: Math.max(card.updatedAt, updatedAt),
            taskBundle: updateTaskBundleStats({
              ...card.taskBundle,
              tabs,
              latestActiveAt: Math.max(card.taskBundle.latestActiveAt, updatedAt),
            }),
          };
        });
      }

      return nextStep;
    })
    .map((step) => {
      const bundle = step.taskBundle ? updateTaskBundleStats(step.taskBundle) : undefined;
      const filteredBundle = bundle && bundle.totalCount > 0 ? bundle : undefined;
      const normalizedPlanTaskCards =
        step.planTaskCards && step.planTaskCards.length > 0
          ? step.planTaskCards.map((card) => ({
              ...card,
              taskBundle: updateTaskBundleStats(card.taskBundle),
            }))
          : undefined;

      return {
        ...step,
        taskBundle: filteredBundle,
        planTaskCards: normalizedPlanTaskCards,
      };
    });

  // Keep only configured display steps.
  // 兜底：历史里若仍残留 loop_execute，归一后再过滤，避免 planTaskCards 被整步丢掉
  for (const step of steps) {
    if (step.stepName === 'loop_execute') {
      step.stepName = 'execute_plan';
      step.displayName = STEP_TITLE_MAP.execute_plan ?? step.displayName;
      step.iconKey = STEP_ICON_MAP.execute_plan ?? step.iconKey;
    }
  }
  const displaySteps = steps
    .filter((step) => DISPLAY_STEP_NAMES.has(step.stepName))
    .sort((a, b) => {
      const rankA = DISPLAY_STEP_ORDER[a.stepName] ?? 1000 + a.stepIndex;
      const rankB = DISPLAY_STEP_ORDER[b.stepName] ?? 1000 + b.stepIndex;
      if (rankA !== rankB) return rankA - rankB;
      if (a.createdAt !== b.createdAt) return a.createdAt - b.createdAt;
      return a.stepId.localeCompare(b.stepId);
    });

  // 将子 workflow 内部 step 节点关联到对应的 planCard（通过 runId 中的 planId 匹配）
  if (subWorkflowStepsByRunId.size > 0) {
    for (const step of displaySteps) {
      const cards = step.planTaskCards ?? [];
      for (const card of cards) {
        // 检查该 card 的 tabs 中是否有 runId 匹配的子 workflow 事件
        for (const tab of card.taskBundle.tabs) {
          // tab.runId 格式为 planId:selfRunId，子 workflow step 事件的 runId 也含相同前缀
          const nodes = subWorkflowStepsByRunId.get(tab.runId);
          if (nodes && nodes.length > 0) {
            const existing = card.subWorkflowSteps ?? [];
            card.subWorkflowSteps = [...existing, ...nodes].sort((a, b) => a.createdAt - b.createdAt);
          }
        }
        // 也通过 planBindingKey 中的 planId 匹配
        if (!card.subWorkflowSteps) {
          for (const [subRunId, nodes] of subWorkflowStepsByRunId) {
            const planIdFromSubRun = subRunId.substring(0, subRunId.indexOf(':'));
            if (card.planBindingKey.includes(planIdFromSubRun)) {
              card.subWorkflowSteps = nodes.sort((a, b) => a.createdAt - b.createdAt);
              break;
            }
          }
        }
      }
      // 如果 card 的所有 tab 都已结束，将 subWorkflowSteps 为 running 的节点自动置为 completed
      for (const card of cards) {
        if (!card.subWorkflowSteps?.length) continue;
        const allTabsDone = card.taskBundle.tabs.every(
          t => t.status === 'completed' || t.status === 'error' || t.status === 'cancelled'
        );
        if (allTabsDone) {
          card.subWorkflowSteps = card.subWorkflowSteps.map(node =>
            node.status === 'running' ? { ...node, status: 'completed' } : node
          );
        }
      }
    }
  }

  // 事件循环结束后：有 execute_plan 则迁入 step；否则保留到 timeline.pendingMainAgentToolCalls
  // （简单问答无 execute_plan，实时流走 pending 区；历史回放也必须写出该字段，否则刷新后 toolcall 丢失）
  if (pendingMainAgentToolCalls.length > 0) {
    let execStep: WorkflowStepViewModel | null = null;
    for (const s of stepMap.values()) {
      if (s.stepName === 'execute_plan') {
        execStep = s;
        break;
      }
    }
    if (execStep) {
      const existingIds = new Set((execStep.toolCalls ?? []).map((t) => t.toolCallId));
      for (const pending of pendingMainAgentToolCalls) {
        if (!existingIds.has(pending.toolCallId)) {
          upsertHistoryToolCall(execStep, {
            toolCallId: pending.toolCallId,
            taskRunId: pending.taskRunId,
            toolName: pending.toolName,
            toolArgs: pending.toolArgs,
            metricsDuration: pending.metricsDuration,
            result: pending.result,
            images: pending.images,
            status: pending.status,
            eventAt: pending.createdAt,
          });
          existingIds.add(pending.toolCallId);
        }
      }
      pendingMainAgentToolCalls.length = 0;
    }
  }

  // 循环结束后迁移剩余 pendingPlanToolCalls 到对应 plan 卡片
  for (const [planId, pendingTcs] of Object.entries(pendingPlanToolCalls)) {
    if (!pendingTcs.length) continue;
    const planIdSuffix = `::${planId}`;
    outer: for (const s of stepMap.values()) {
      for (let ci = 0; ci < (s.planTaskCards ?? []).length; ci++) {
        const card = s.planTaskCards![ci];
        if (card.planBindingKey.endsWith(planIdSuffix)) {
          const existingIds = new Set((card.mainAgentToolCalls ?? []).map((t) => t.toolCallId));
          const toMigrate = pendingTcs.filter((t) => !existingIds.has(t.toolCallId));
          if (toMigrate.length > 0) {
            s.planTaskCards![ci] = {
              ...card,
              mainAgentToolCalls: [...(card.mainAgentToolCalls ?? []), ...toMigrate].sort((a, b) => a.createdAt - b.createdAt)
            };
          }
          break outer;
        }
      }
    }
  }

  updatedAt = resolveRunUpdatedAtFromHistoryEvents(events, createdAt);

  const timeline: WorkflowTimelineMessage = {
    sessionId,
    runId,
    workflowId,
    workflowName,
    status,
    platformStatus: (run.platformStatus ?? run.platform_status) || undefined,
    createdAt,
    updatedAt,
    finalContent,
    mainAgentReplySegments: mainAgentReplySegments.length > 0 ? mainAgentReplySegments : undefined,
    pendingMainAgentToolCalls:
      pendingMainAgentToolCalls.length > 0 ? pendingMainAgentToolCalls.slice() : undefined,
    steps: displaySteps,
    hitlItems: hitlItems.length > 0 ? hitlItems : undefined,
    checkpointItems: checkpointItems.length > 0 ? checkpointItems : undefined,
    prePlanSteps: prePlanSteps.length > 0 ? prePlanSteps : undefined,
    hasPlanUpdated,
    thinking: undefined,
    intermediateContent: intermediateContentAccum || undefined,
    runMetrics,
  };

  // 将子 run 的 intermediateContent 注入到对应 task tab
  if (intermediateContentByRunId.size > 0) {
    for (const step of timeline.steps) {
      for (const tab of step.taskBundle?.tabs ?? []) {
        const ic = intermediateContentByRunId.get(tab.runId);
        if (ic) tab.intermediateContent = ic;
      }
      for (const card of step.planTaskCards ?? []) {
        for (const tab of card.taskBundle?.tabs ?? []) {
          const ic = intermediateContentByRunId.get(tab.runId);
          if (ic) tab.intermediateContent = ic;
        }
      }
    }
  }

  // 构建 store 路由所需的映射关系
  const outRunToStepMap: Record<string, string> = {};
  const outRunToPlanWorkflowMap: Record<string, string> = {};
  const outPlanWorkflowToStepMap: Record<string, string> = {};
  const outStepToSessionMap: Record<string, string> = {};

  for (const [childRunId, stepIdVal] of runToStepMap.entries()) {
    outRunToStepMap[childRunId] = stepIdVal;
  }
  for (const [childRunId, planBinding] of runToPlanBindingMap.entries()) {
    outRunToPlanWorkflowMap[childRunId] = planBinding;
  }
  for (const [planNode, planBinding] of stepPlanNodeToBindingMap.entries()) {
    outPlanWorkflowToStepMap[planBinding] = planNode;
  }
  for (const step of displaySteps) {
    outStepToSessionMap[step.stepId] = sessionId;
  }

  return {
    timeline,
    runToStepMap: outRunToStepMap,
    runToPlanWorkflowMap: outRunToPlanWorkflowMap,
    planWorkflowToStepMap: outPlanWorkflowToStepMap,
    stepToSessionMap: outStepToSessionMap,
    planBindingLookupMap,
    resumeState: {
      stepMap,
      runToStepMap,
      runToPlanBindingMap,
      stepPlanNodeToBindingMap,
      planBindingLookupMap,
      pendingLoopExecute,
      status,
      updatedAt,
      finalContent,
      hitlItems,
      checkpointItems,
      prePlanSteps,
      hasPlanUpdated,
      intermediateContentAccum,
      intermediateContentByRunId,
      mainAgentReplySegments,
      pendingMainAgentToolCalls,
      pendingPlanToolCalls,
      subWorkflowStepsByRunId,
      carryEventAt,
    },
  };
}

/** 判断 run 是否为知识库审核类型 */
function isKnowledgeReviewRun(run: WorkflowHistoryRun): boolean {
  const contentType = run.content_type ?? run.contentType;
  return run.status === 'REVIEW' && contentType === 'knowledge-review';
}

/** 将知识库审核 run 转换为 ChatMessage */
function buildKnowledgeReviewMessage(run: WorkflowHistoryRun, fallbackSessionId?: string): ChatMessage | null {
  const runId = toRunId(run);
  const sessionId = toSessionId(run, fallbackSessionId);
  const createdAt = normalizeUnix(run.createdAt ?? run.created_at);
  const runInput = typeof (run.runInput ?? run.run_input) === 'string' ? String(run.runInput ?? run.run_input) : '';

  const content = run.content as any;
  if (!content || typeof content !== 'object') return null;

  const adminsRaw = Array.isArray(content.admins_snapshot ?? content.adminsSnapshot)
    ? (content.admins_snapshot ?? content.adminsSnapshot)
    : [];

  const statsRaw = content.stats ?? {};

  const reviewData: KnowledgeReviewData = {
    sessionId: content.session_id ?? content.sessionId ?? sessionId,
    title: content.directory_path ?? content.directoryPath ?? content.title ?? '',
    sessionStatus: content.session_status ?? content.sessionStatus,
    adminsSnapshot: adminsRaw.map((a: any) => ({
      email: a.email ?? '',
      username: a.username ?? '',
      lastName: a.last_name ?? a.lastName ?? '',
    })),
    stats: {
      added: Number(statsRaw.added) || 0,
      modified: Number(statsRaw.modified) || 0,
      deleted: Number(statsRaw.deleted) || 0,
      approved: Number(statsRaw.approved) || 0,
      rejected: Number(statsRaw.rejected) || 0,
      pending: Number(statsRaw.pending) || 0,
      total: Number(statsRaw.total) || 0,
    },
    createdAt,
    kbTrigger: content.kb_trigger ?? content.kbTrigger ?? '',
    kbTriggerBy: content.kb_trigger_by ?? content.kbTriggerBy ?? '',
    groupName: (run as any).group_name ?? (run as any).groupName ?? content.group_name ?? content.groupName ?? '',
    sharedUsernames: Array.isArray((run as any).shared_usernames ?? (run as any).sharedUsernames)
      ? ((run as any).shared_usernames ?? (run as any).sharedUsernames)
      : [],
    active: (run as any).active !== false,
    reviews: Array.isArray(content.reviews) ? content.reviews : [],
  };

  return {
    role: 'agent',
    content: runInput,
    createdAt,
    sessionId,
    runId,
    streamingCompleted: true,
    knowledgeReview: reviewData,
  };
}

export function workflowRunsToMessages(res: unknown, fallbackSessionId?: string, options?: WorkflowRunsToMessagesOptions): ChatMessage[] {
  const runs = extractRuns(res);
  const out: ChatMessage[] = [];
  let latestRunning: { sessionId: string; runId: string; updatedAt: number } | null = null;

  // 同一 session 里后端可能把已结束的 run 仍标成 running。只把创建时间最新的一条留给 WS 重连；
  // 更早的 running 保留 events，从历史渲染，并在回放后仍是 running 时按完结收口。
  let latestRunningIndex = -1;
  let latestRunningCreatedAt = -1;
  for (let i = 0; i < runs.length; i++) {
    const candidate = runs[i];
    if (isKnowledgeReviewRun(candidate) || resolveWorkflowStatus(candidate.status) !== 'running') continue;
    const createdAt = normalizeUnix(candidate.createdAt ?? candidate.created_at);
    if (latestRunningIndex < 0 || createdAt >= latestRunningCreatedAt) {
      latestRunningIndex = i;
      latestRunningCreatedAt = createdAt;
    }
  }

  for (let index = 0; index < runs.length; index++) {
    const run = runs[index];
    // 知识库审核 run：status=REVIEW, content_type=knowledge-review
    if (isKnowledgeReviewRun(run)) {
      const reviewMessage = buildKnowledgeReviewMessage(run, fallbackSessionId);
      if (reviewMessage) {
        out.push(reviewMessage);
      }
      // REVIEW run 单独触发回调，不影响 latestRunning 逻辑
      const reviewRunId = toRunId(run);
      const reviewSessionId = toSessionId(run, fallbackSessionId);
      if (reviewRunId && reviewSessionId) {
        options?.onReviewRun?.(reviewSessionId, reviewRunId);
      }
      continue;
    }

    const runStatus = resolveWorkflowStatus(run.status);
    const staleRunning = runStatus === 'running' && index !== latestRunningIndex;
    // 最新 running 会清空 events 交给 WS。异步任务标记必须在清空前看第一条事件。
    const asyncTaskTriggered = isAsyncTaskMailboxRun(run);
    if (runStatus === 'running' && !staleRunning) {
      run.events = [];
    }
    const historyEvents = Array.isArray(run.events) ? run.events : [];
    const imageCache = options?.imageCache ?? ReplayImageCacheService.peek();
    for (const event of historyEvents) {
      stripReplayEventPayload(event, imageCache);
    }
    const result = rebuildTimelineFromRun(run, fallbackSessionId);
    if (!result) continue;
    const timeline = result.timeline;
    if (staleRunning && timeline.status === 'running') {
      settleStaleRunningTimeline(timeline);
    }

    const userInput = typeof (run.runInput ?? run.run_input) === 'string' ? String(run.runInput ?? run.run_input) : '';

    if (userInput.trim() !== '') {
      out.push({
        role: 'user',
        content: userInput,
        createdAt: timeline.createdAt,
        sessionId: timeline.sessionId,
        runId: timeline.runId,
        asyncTaskTriggered: asyncTaskTriggered || undefined,
      });
    }

    out.push({
      role: 'agent',
      content: resolveWorkflowReplyContent(timeline),
      messageType: 'workflow',
      workflowTimeline: timeline,
      // 排序时间戳紧跟对应的 user 消息（createdAt + 1），保证 user→agent 配对不被打乱。
      // 使用 updatedAt 会导致同 session 多轮 workflow 在相近时间完成/取消时 agent 回复错位。
      createdAt: timeline.createdAt + 1,
      sessionId: timeline.sessionId,
      runId: timeline.runId,
      streamingCompleted: timeline.status === 'completed',
      streamingError: timeline.status === 'error',
      streamingCancelled: timeline.status === 'cancelled',
    });

    // 已取消的 run：扫描 events 找 RunCancelled CustomEvent，回显“该会话已被 X 取消”系统提示。
    // 每个 runId 只追加一条（按 runId 去重）；createdAt = timeline.createdAt + 2，紧随 agent 气泡之后。
    if (timeline.status === 'cancelled' && Array.isArray(run.events)) {
      for (const event of run.events) {
        const eventName = event?.event ?? '';
        const customEventName = event?.custom_event ?? event?.customEvent;
        if (eventName !== 'CustomEvent' || customEventName !== 'RunCancelled') continue;
        const rawDisplayName = event.user_display_name ?? event.userDisplayName ?? '';
        const displayName = typeof rawDisplayName === 'string' ? rawDisplayName.trim() : '';
        if (!displayName) break;
        out.push({
          role: 'system',
          content: `该会话已被 ${displayName} 取消`,
          createdAt: timeline.createdAt + 2,
          sessionId: timeline.sessionId,
          runId: timeline.runId,
        });
        break;
      }
    }

    if (timeline.status === 'running' && timeline.sessionId && timeline.runId) {
      if (!latestRunning || timeline.updatedAt >= latestRunning.updatedAt) {
        latestRunning = {
          sessionId: timeline.sessionId,
          runId: timeline.runId,
          updatedAt: timeline.updatedAt,
        };
      }
    }
  }

  if (latestRunning) {
    options?.onLatestRunningRun?.(latestRunning.sessionId, latestRunning.runId);
  }

  // 按接口返回的 run 顺序排列，不再按 createdAt 排序
  // 同一 run 内 user→agent 已在循环中成对 push，天然保持配对
  return out;
}