import { computed } from '@angular/core';
import { patchState, signalStore, withComputed, withMethods, withState } from '@ngrx/signals';
import {
  DISPLAY_STEP_NAMES,
  DISPLAY_STEP_ORDER,
  STEP_ICON_MAP,
  STEP_TASK_RUN_EVENTS,
  STEP_TITLE_MAP
} from '@domain/workflow';
import {
  PrePlanStepEntry,
  WorkflowDownloadFile,
  WorkflowHitlFeedbackSchema,
  WorkflowHitlInputSchema,
  WorkflowHitlItem,
  WorkflowHitlRequirement,
  WorkflowHitlState,
  WorkflowCheckpointItem,
  WorkflowPlanTaskCard,
  WorkflowRunMetrics,
  WorkflowStatus,
  WorkflowStepRenderContent,
  WorkflowStepTaskBundle,
  WorkflowToolCallItem,
  WorkflowStepViewModel,
  WorkflowStreamState,
  WorkflowTaskStatus,
  WorkflowTaskTabItem,
  WorkflowTaskTabReplySegment,
  WorkflowThinking,
  WorkflowTimelineMessage,
  WorkflowMainAgentReplySegment,
} from '@domain/workflow';
import { formatNeedUserInputClarificationDisplay, toPlainDisplayText } from '../utils/workflow-content.util';
import {
  appendTaskTabRunContent,
  appendTaskTabReasoning,
  appendTaskTabSteer,
  appendTaskTabToolCall,
  applyTaskTabTerminalContent,
  migrateTaskTabSegments,
  mutateTaskTabSegmentsInPlace,
  preferMergedTaskTabReplySegments,
  resolveTaskTabPrimaryContent,
  syncTaskTabFromSegments,
} from '../utils/task-tab-reply.util';
import { extractRunMetricsFromCalculateToken, extractRunMetricsFromStepResultsForTokenCost } from '../utils/session-workflow-runs-to-messages';
import {
  applyWorkflowTerminalContent,
  appendRunContentToSegments,
  appendReasoningToSegments,
  appendSteerToSegments,
  appendHitlToSegments,
  appendCheckpointToSegments,
  buildStableHitlItemId,
  removeHitlSegment,
  resolveWorkflowReplyContent,
  applyTimelineUpdatedAtFromLatestEvent,
} from '../utils/workflow-timeline.util';

const initialState: WorkflowStreamState = {
  activeSessionId: null,
  workflowBySession: {},
  runToStepMap: {},
  runToPlanWorkflowMap: {},
  planWorkflowToStepMap: {},
  stepToSessionMap: {},
  planBindingLookupMap: {}
};

function toSessionKey(sessionId: string | null | undefined): string {
  return sessionId && sessionId.trim() !== '' ? sessionId : '__NO_SESSION__';
}

function updateRecord<T>(record: Record<string, T>, key: string, value: T): Record<string, T> {
  return {
    ...record,
    [key]: value
  };
}

function removeRecordKey<T>(record: Record<string, T>, key: string): Record<string, T> {
  const { [key]: _omit, ...rest } = record;
  return rest;
}

function normalizeUnix(input: unknown, fallback?: number): number {
  if (typeof input === 'number' && Number.isFinite(input)) {
    return Math.floor(input);
  }

  if (typeof input === 'string' && input.trim() !== '') {
    const asNumber = Number(input);
    if (Number.isFinite(asNumber)) {
      return Math.floor(asNumber);
    }

    const parsed = Date.parse(input);
    if (!Number.isNaN(parsed)) {
      return Math.floor(parsed / 1000);
    }
  }

  return fallback ?? Math.floor(Date.now() / 1000);
}

const VALID_PLAN_STEP_STATUSES = new Set(['pending', 'retry', 'succeeded', 'error']);

/** 将后端返回的 plan step status 归一化，不合法值返回 null（不展示图标） */
function normalizePlanStepStatus(raw: string | undefined | null): 'pending' | 'retry' | 'succeeded' | 'error' | null {
  if (!raw) return null;
  const lower = raw.trim().toLowerCase();
  return VALID_PLAN_STEP_STATUSES.has(lower) ? lower as any : null;
}

/** loop_execute 与 execute_plan 是同一语义的步骤，统一归一为 execute_plan */
const STEP_NAME_ALIASES: Record<string, string> = {
  loop_execute: 'execute_plan'
};

function normalizeStepName(input: unknown): string {
  if (typeof input === 'string' && input.trim() !== '') {
    const name = input.trim();
    return STEP_NAME_ALIASES[name] ?? name;
  }
  return 'unknown_step';
}

function normalizeStepIndex(input: unknown): number {
  if (typeof input === 'number' && Number.isFinite(input)) {
    return Math.floor(input);
  }

  if (typeof input === 'string' && input.trim() !== '') {
    const asNumber = Number(input);
    if (Number.isFinite(asNumber)) {
      return Math.floor(asNumber);
    }
  }

  return Number.MAX_SAFE_INTEGER;
}

function toRecord(content: unknown): Record<string, unknown> {
  if (content && typeof content === 'object' && !Array.isArray(content)) {
    return content as Record<string, unknown>;
  }

  if (typeof content === 'string') {
    const trimmed = content.trim();
    if (!trimmed) return {};

    const couldBeJson =
      (trimmed.startsWith('{') && trimmed.endsWith('}'))
      || (trimmed.startsWith('[') && trimmed.endsWith(']'));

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

function toText(content: unknown): string {
  return toPlainDisplayText(content, { preserveWhitespace: true }) ?? '';
}

function truncate(text: string, max = 120): string {
  if (text.length <= max) return text;
  return `${text.slice(0, max)}...`;
}

function buildStepRenderContent(stepName: string, content: unknown): WorkflowStepRenderContent {
  const name = normalizeStepName(stepName);
  const contentObj = toRecord(content);

  if (name === 'orchestrate') {
    const goal = readObjectValue(contentObj, 'goal');
    return {
      type: 'orchestrate',
      goal: typeof goal === 'string' ? goal : ''
    };
  }

  if (name === 'flatten_plan') {
    const rawSteps = readObjectValue(contentObj, 'steps', 'planSteps', 'plan_steps');
    const parsedSteps =
      Array.isArray(rawSteps)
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

    return {
      type: 'flatten_plan',
      steps: parsedSteps
        .map((item) => {
          const row = toRecord(item);
          const rawStepNumber = readObjectValue(row, 'step_number', 'stepNumber', 'index', 'order');
          const stepNumber = normalizeStepIndex(rawStepNumber);
          const description = readObjectValue(row, 'task_description', 'taskDescription', 'description', 'task');

          return {
            step_number: Number.isFinite(stepNumber) && stepNumber !== Number.MAX_SAFE_INTEGER ? stepNumber : 0,
            task_description: typeof description === 'string' ? description : ''
          };
        })
        .filter((item) => item.task_description !== '')
    };
  }

  if (name === 'execute_plan') {
    const finalPayload = toRecord(readObjectValue(contentObj, 'final_payload', 'finalPayload'));
    const merged = toRecord(readObjectValue(finalPayload, 'merged'));
    const mergedText = readObjectValue(merged, 'text');
    const fallbackText = readObjectValue(contentObj, 'text');

    return {
      type: 'execute_plan',
      text:
        (typeof mergedText === 'string' ? mergedText : undefined)
        ?? (typeof fallbackText === 'string' ? fallbackText : undefined)
        ?? toText(content)
    };
  }

  if (name === 'format_result') {
    const clarification = formatNeedUserInputClarificationDisplay(content);
    if (clarification) {
      return { type: 'format_result', text: clarification };
    }

    const text = readObjectValue(contentObj, 'text', 'result', 'content');
    return {
      type: 'format_result',
      text: typeof text === 'string' ? text : toText(content)
    };
  }

  return {
    type: 'raw',
    content
  };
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
    tabs: []
  };
}

function updateTaskBundleStats(bundle: WorkflowStepTaskBundle): WorkflowStepTaskBundle {
  const runningCount = bundle.tabs.filter((item) => item.status === 'running').length;
  const completedCount = bundle.tabs.filter((item) => item.status === 'completed').length;
  const failedCount = bundle.tabs.filter((item) => item.status === 'error').length;
  const cancelledCount = bundle.tabs.filter((item) => item.status === 'cancelled').length;

  const latest = bundle.tabs
    .slice()
    .sort((a, b) => b.updatedAt - a.updatedAt)[0];
  const latestText = resolveTaskTabPrimaryContent(latest?.replySegments) || latest?.summaryText || '';
  const fallbackSummary = latest
    ? latest.status === 'running'
      ? '处理中...'
      : '暂无子任务详情'
    : '暂无子任务详情';

  return {
    ...bundle,
    totalCount: bundle.tabs.length,
    runningCount,
    completedCount,
    failedCount,
    cancelledCount,
    latestActiveAt: latest?.updatedAt ?? bundle.latestActiveAt,
    summaryText: latestText ? truncate(latestText) : fallbackSummary
  };
}

function cloneTaskTab(tab: WorkflowTaskTabItem): WorkflowTaskTabItem {
  return {
    ...tab,
    replySegments: tab.replySegments?.map((segment) =>
      segment.type === 'steer'
        ? { type: 'steer', steer: { ...segment.steer, messages: [...segment.steer.messages] } }
        : { ...segment }
    ),
  };
}

function cloneTaskBundle(bundle: WorkflowStepTaskBundle): WorkflowStepTaskBundle {
  return {
    ...bundle,
    tabs: bundle.tabs.map(cloneTaskTab)
  };
}

function clonePlanTaskCard(card: WorkflowPlanTaskCard): WorkflowPlanTaskCard {
  return {
    ...card,
    taskBundle: cloneTaskBundle(card.taskBundle),
    mainAgentToolCalls: card.mainAgentToolCalls ? card.mainAgentToolCalls.map(cloneToolCall) : undefined
  };
}

function cloneToolCall(item: WorkflowToolCallItem): WorkflowToolCallItem {
  return { ...item };
}

function cloneStep(step: WorkflowStepViewModel): WorkflowStepViewModel {
  return {
    ...step,
    taskBundle: step.taskBundle ? cloneTaskBundle(step.taskBundle) : undefined,
    planTaskCards: step.planTaskCards ? step.planTaskCards.map(clonePlanTaskCard) : undefined,
    toolCalls: step.toolCalls ? step.toolCalls.map(cloneToolCall) : undefined
  };
}

function normalizeToolText(input: unknown): string {
  if (input == null) return '';
  if (typeof input === 'string') return input;
  try {
    return JSON.stringify(input, null, 2);
  } catch {
    return String(input);
  }
}

function upsertStepToolCall(
  step: WorkflowStepViewModel,
  payload: {
    toolCallId: string;
    taskRunId: string;
    toolName?: string;
    toolArgs?: unknown;
    metricsDuration?: unknown;
    result?: unknown;
    images?: { id: string; content?: string; mimeType: string; url?: string; filepath?: string; source?: 'workspace' | 'url'; altText?: string }[];
    status: 'running' | 'completed';
    createdAt: number;
    updatedAt: number;
  }
): WorkflowStepViewModel {
  const nextStep = cloneStep(step);
  const toolCalls = (nextStep.toolCalls ?? []).map(cloneToolCall);
  const idx = toolCalls.findIndex((item) => item.toolCallId === payload.toolCallId && item.taskRunId === payload.taskRunId);
  const existing = idx >= 0 ? toolCalls[idx] : null;
  const next: WorkflowToolCallItem = {
    toolCallId: payload.toolCallId,
    taskRunId: payload.taskRunId,
    toolName: payload.toolName?.trim() || existing?.toolName || '',
    toolArgs: normalizeToolText(payload.toolArgs ?? existing?.toolArgs),
    metricsDuration: normalizeToolText(payload.metricsDuration ?? existing?.metricsDuration),
    result: normalizeToolText(payload.result ?? existing?.result),
    images: payload.images ?? existing?.images,
    status: payload.status,
    createdAt: existing?.createdAt ?? payload.createdAt,
    updatedAt: payload.updatedAt
  };

  if (idx >= 0) {
    toolCalls[idx] = next;
  } else {
    toolCalls.push(next);
  }

  toolCalls.sort((a, b) => a.createdAt - b.createdAt);
  nextStep.toolCalls = toolCalls;
  nextStep.updatedAt = Math.max(nextStep.updatedAt, payload.updatedAt);
  return nextStep;
}

function cloneTimeline(timeline: WorkflowTimelineMessage): WorkflowTimelineMessage {
  return {
    ...timeline,
    mainAgentReplySegments: timeline.mainAgentReplySegments
      ? timeline.mainAgentReplySegments.map((segment) =>
          segment.type === 'steer'
            ? { type: 'steer', steer: { ...segment.steer, messages: [...segment.steer.messages] } }
            : { ...segment }
        )
      : undefined,
    steps: timeline.steps.map(cloneStep),
    checkpointItems: timeline.checkpointItems
      ? timeline.checkpointItems.map((item) => ({ ...item }))
      : undefined,
    pendingMainAgentToolCalls: timeline.pendingMainAgentToolCalls
      ? timeline.pendingMainAgentToolCalls.map(cloneToolCall)
      : undefined,
    pendingPlanToolCalls: timeline.pendingPlanToolCalls
      ? Object.fromEntries(
          Object.entries(timeline.pendingPlanToolCalls).map(([k, v]) => [k, v.map(cloneToolCall)])
        )
      : undefined
  };
}

function cloneTimelineList(timelines: WorkflowTimelineMessage[]): WorkflowTimelineMessage[] {
  return timelines.map(cloneTimeline);
}

function cloneReplySegments(segments: WorkflowMainAgentReplySegment[]): WorkflowMainAgentReplySegment[] {
  return segments.map((segment) =>
    segment.type === 'steer'
      ? { type: 'steer', steer: { ...segment.steer, messages: [...segment.steer.messages] } }
      : { ...segment }
  );
}

/**
 * 合并 replay 批次产生的 mainAgentReplySegments。
 * 每批 flush 的 partial 只含该帧内事件重建结果（非全量前缀），因此必须按到达顺序累加拼接：
 * existing + partial，hitl/checkpoint 按身份 key 去重且保留首次出现位置，避免“更长覆盖 + 末尾补卡片”打乱时序。
 */
function mergeReplayMainAgentReplySegments(
  existing: WorkflowMainAgentReplySegment[] | undefined,
  partial: WorkflowMainAgentReplySegment[] | undefined
): WorkflowMainAgentReplySegment[] | undefined {
  if (!partial?.length) return existing;
  if (!existing?.length) return cloneReplySegments(partial);

  const merged = cloneReplySegments(existing);
  const seenHitlIds = new Set(
    merged
      .filter((segment): segment is Extract<WorkflowMainAgentReplySegment, { type: 'hitl' }> => segment.type === 'hitl')
      .map((segment) => segment.hitlId)
  );
  const seenCheckpointKeys = new Set(
    merged
      .filter(
        (segment): segment is Extract<WorkflowMainAgentReplySegment, { type: 'checkpoint' }> =>
          segment.type === 'checkpoint'
      )
      .map((segment) => segment.checkpointKey)
  );

  for (const segment of partial) {
    if (segment.type === 'hitl') {
      if (seenHitlIds.has(segment.hitlId)) continue;
      merged.push({ ...segment });
      seenHitlIds.add(segment.hitlId);
      continue;
    }
    if (segment.type === 'checkpoint') {
      if (seenCheckpointKeys.has(segment.checkpointKey)) continue;
      merged.push({ ...segment });
      seenCheckpointKeys.add(segment.checkpointKey);
      continue;
    }
    // run_content / reasoning / steer：本批事件增量，按 replay 到达顺序追加
    merged.push(
      segment.type === 'steer'
        ? { type: 'steer', steer: { ...segment.steer, messages: [...segment.steer.messages] } }
        : { ...segment }
    );
  }

  return merged.length > 0 ? merged : undefined;
}

/** 为 hitlItems 中尚未被 segment 流引用的条目补全 hitl segment（UI 仅通过 segment 渲染 HITL） */
function ensureHitlSegmentsForItems(
  segments: WorkflowMainAgentReplySegment[] | undefined,
  hitlItems: WorkflowHitlItem[] | undefined
): WorkflowMainAgentReplySegment[] | undefined {
  if (!hitlItems?.length) return segments;
  let result = segments ?? [];
  const referencedHitlIds = new Set(
    result
      .filter((segment): segment is Extract<WorkflowMainAgentReplySegment, { type: 'hitl' }> => segment.type === 'hitl')
      .map((segment) => segment.hitlId)
  );
  for (const item of hitlItems) {
    if (!referencedHitlIds.has(item.id)) {
      result = appendHitlToSegments(result, item.id);
      referencedHitlIds.add(item.id);
    }
  }
  return result.length > 0 ? result : undefined;
}

/** 为 checkpointItems 中尚未被 segment 流引用的条目补全 checkpoint segment（UI 仅通过 segment 渲染卡片） */
function ensureCheckpointSegmentsForItems(
  segments: WorkflowMainAgentReplySegment[] | undefined,
  checkpointItems: WorkflowCheckpointItem[] | undefined
): WorkflowMainAgentReplySegment[] | undefined {
  if (!checkpointItems?.length) return segments;
  let result = segments ?? [];
  const referencedKeys = new Set(
    result
      .filter(
        (segment): segment is Extract<WorkflowMainAgentReplySegment, { type: 'checkpoint' }> =>
          segment.type === 'checkpoint'
      )
      .map((segment) => segment.checkpointKey)
  );
  for (const item of checkpointItems) {
    if (!referencedKeys.has(item.checkpointKey)) {
      result = appendCheckpointToSegments(result, item.checkpointKey);
      referencedKeys.add(item.checkpointKey);
    }
  }
  return result.length > 0 ? result : undefined;
}

function mergeReplayCheckpointItems(
  existing: WorkflowCheckpointItem[] | undefined,
  partial: WorkflowCheckpointItem[] | undefined
): WorkflowCheckpointItem[] | undefined {
  if (!partial?.length) return existing;
  const merged = [...(existing ?? [])];
  const seen = new Set(merged.map((item) => item.checkpointKey));
  for (const item of partial) {
    if (seen.has(item.checkpointKey)) continue;
    // write-once：按到达顺序追加，并重算 per-run 序号，避免跨 replay 批次 index 冲突
    merged.push({ ...item, index: merged.length + 1 });
    seen.add(item.checkpointKey);
  }
  return merged.length > 0 ? merged : undefined;
}

/** 同一逻辑 HITL 的去重键：优先 remoteHitlId，其次 requirement.executorId，最后 item.id */
function hitlLogicalKey(item: WorkflowHitlItem): string {
  const remoteId = item.state.remoteHitlId?.trim();
  if (remoteId) return `remote:${remoteId}`;
  const executorIds = item.state.requirements
    .map((r) => r.executorId?.trim())
    .filter((id): id is string => !!id)
    .sort();
  if (executorIds.length > 0) return `exec:${executorIds.join(',')}`;
  return `id:${item.id}`;
}

/** 粗略衡量 HITL 回显完整度（已提交 + 已填答案优先） */
function hitlStateScore(state: WorkflowHitlState): number {
  let score = state.submitted ? 100 : 0;
  for (const req of state.requirements) {
    if (req.answered) score += 10;
    for (const r of req.outputReviewRequests ?? []) {
      if (r.approved !== null && r.approved !== undefined) score += 2;
    }
    for (const c of req.confirmationRequests ?? []) {
      if (c.confirmed !== null && c.confirmed !== undefined) score += 2;
    }
    for (const fb of req.feedbackSchemas) {
      if (fb.selectedOptions?.length) score += 2;
    }
    for (const inp of req.inputSchemas) {
      if (inp.value) score += 2;
    }
  }
  return score;
}

/**
 * 合并 replay / live 的 hitlItems。
 * 直播与历史均使用 buildStableHitlItemId（基于 remoteHitlId / executorId），
 * 但仍按逻辑键兜底去重，并保留先出现条目的 id，避免 segment 引用悬空。
 */
function mergeReplayHitlItems(
  existing: WorkflowHitlItem[] | undefined,
  partial: WorkflowHitlItem[] | undefined
): WorkflowHitlItem[] | undefined {
  if (!partial?.length) return existing;

  const result: WorkflowHitlItem[] = [];
  const keyToIndex = new Map<string, number>();

  const upsert = (item: WorkflowHitlItem): void => {
    const key = hitlLogicalKey(item);
    const idx = keyToIndex.get(key);
    if (idx === undefined) {
      keyToIndex.set(key, result.length);
      result.push(item);
      return;
    }
    const prev = result[idx];
    const useIncoming =
      hitlStateScore(item.state) > hitlStateScore(prev.state) ||
      (hitlStateScore(item.state) === hitlStateScore(prev.state) && item.state.submitted && !prev.state.submitted);
    result[idx] = {
      id: prev.id,
      placement: prev.placement,
      createdAt: item.createdAt ?? prev.createdAt,
      state: useIncoming
        ? {
            ...item.state,
            sessionId: prev.state.sessionId || item.state.sessionId,
            runId: prev.state.runId || item.state.runId,
            remoteHitlId: prev.state.remoteHitlId || item.state.remoteHitlId,
          }
        : prev.state,
    };
  };

  for (const item of existing ?? []) upsert(item);
  for (const item of partial) upsert(item);
  return result.length > 0 ? result : undefined;
}

/** 移除已无对应 hitlItem 的 segment 引用（逻辑去重后清理历史 id 残留） */
function pruneOrphanHitlSegments(
  segments: WorkflowMainAgentReplySegment[] | undefined,
  hitlItems: WorkflowHitlItem[] | undefined
): WorkflowMainAgentReplySegment[] | undefined {
  if (!segments?.length) return segments;
  const validIds = new Set((hitlItems ?? []).map((item) => item.id));
  const pruned = segments.filter((segment) => segment.type !== 'hitl' || validIds.has(segment.hitlId));
  return pruned.length > 0 ? pruned : undefined;
}

/**
 * 把 task_execute_tool toolCall 追加/更新到 timeline 中对应 planId 的 plan 卡片。
 * 返回是否有卡片被更新（false 表示卡片尚不存在，调用方需存入 pending）。
 */
function upsertPlanCardToolCall(
  timeline: WorkflowTimelineMessage,
  planId: string,
  toolCall: WorkflowToolCallItem
): boolean {
  const planIdSuffix = `::${planId}`;
  for (const step of timeline.steps) {
    if (!step.planTaskCards || step.planTaskCards.length === 0) continue;
    for (let ci = 0; ci < step.planTaskCards.length; ci++) {
      const card = step.planTaskCards[ci];
      // planBindingKey 格式为 "stepId::planId"
      if (!card.planBindingKey.endsWith(planIdSuffix)) continue;
      const existing = card.mainAgentToolCalls ?? [];
      const idx = existing.findIndex((t) => t.toolCallId === toolCall.toolCallId);
      const next = idx >= 0
        ? [...existing.slice(0, idx), toolCall, ...existing.slice(idx + 1)]
        : [...existing, toolCall].sort((a, b) => a.createdAt - b.createdAt);
      step.planTaskCards[ci] = { ...card, mainAgentToolCalls: next };
      return true;
    }
  }
  return false;
}

/**
 * 深度合并两个 step：
 * - taskBundle.tabs：同 runId 的 tab 合并 replySegments/summaryText，新 tab 追加
 * - planTaskCards：同 planBindingKey 的 card 合并其 tabs，新 card 追加
 * - renderContent/toolCalls/downloadFiles：incoming 有则覆盖
 * - status/updatedAt：取更新的值
 */
function mergeStep(existing: WorkflowStepViewModel, incoming: WorkflowStepViewModel): WorkflowStepViewModel {
  const merged: WorkflowStepViewModel = {
    ...existing,
    status: incoming.status === 'running' ? existing.status : incoming.status,
    updatedAt: Math.max(existing.updatedAt, incoming.updatedAt),
  };

  // 合并 renderContent（incoming 有值时覆盖）
  if (incoming.renderContent) {
    merged.renderContent = incoming.renderContent;
  }

  // 合并 toolCalls（追加新的）
  if (incoming.toolCalls && incoming.toolCalls.length > 0) {
    const existingToolCalls = existing.toolCalls ?? [];
    const existingIds = new Set(existingToolCalls.map((tc) => tc.toolCallId));
    const newToolCalls = incoming.toolCalls.filter((tc) => !existingIds.has(tc.toolCallId));
    merged.toolCalls = [...existingToolCalls, ...newToolCalls];
  }

  // 合并 downloadFiles（追加新的）
  if (incoming.downloadFiles && incoming.downloadFiles.length > 0) {
    const existingFiles = existing.downloadFiles ?? [];
    const existingUrls = new Set(existingFiles.map((f) => f.url));
    const newFiles = incoming.downloadFiles.filter((f) => !existingUrls.has(f.url));
    merged.downloadFiles = [...existingFiles, ...newFiles];
  }

  // 合并 taskBundle tabs
  if (incoming.taskBundle) {
    const existingBundle = existing.taskBundle;
    if (!existingBundle) {
      merged.taskBundle = incoming.taskBundle;
    } else {
      const mergedTabs = [...existingBundle.tabs];
      for (const incomingTab of incoming.taskBundle.tabs) {
        const existingTabIdx = mergedTabs.findIndex((t) => t.runId === incomingTab.runId);
        if (existingTabIdx >= 0) {
          // 同 runId 的 tab：择优保留更完整的 replySegments（incoming 为 rebuild 完整快照，非增量）
          const existingTab = mergedTabs[existingTabIdx];
          mergedTabs[existingTabIdx] = {
            ...existingTab,
            ...incomingTab,
            replySegments: preferMergedTaskTabReplySegments(existingTab, incomingTab),
            summaryText: incomingTab.summaryText || existingTab.summaryText,
            updatedAt: Math.max(existingTab.updatedAt, incomingTab.updatedAt),
            status: incomingTab.status,
          };
        } else {
          mergedTabs.push(incomingTab);
        }
      }
      merged.taskBundle = {
        ...existingBundle,
        tabs: mergedTabs,
        latestActiveAt: Math.max(existingBundle.latestActiveAt, incoming.taskBundle.latestActiveAt),
        totalCount: mergedTabs.length,
        runningCount: mergedTabs.filter((t) => t.status === 'running').length,
        completedCount: mergedTabs.filter((t) => t.status === 'completed').length,
        failedCount: mergedTabs.filter((t) => t.status === 'error').length,
        cancelledCount: mergedTabs.filter((t) => t.status === 'cancelled').length,
      };
    }
  }

  // 合并 planTaskCards
  if (incoming.planTaskCards && incoming.planTaskCards.length > 0) {
    const existingCards = existing.planTaskCards ?? [];
    const mergedCards = [...existingCards];
    for (const incomingCard of incoming.planTaskCards) {
      const existingCardIdx = mergedCards.findIndex((c) => c.planBindingKey === incomingCard.planBindingKey);
      if (existingCardIdx >= 0) {
        // 合并 card 的 tabs
        const existingCard = mergedCards[existingCardIdx];
        const cardTabs = [...existingCard.taskBundle.tabs];
        for (const incomingTab of incomingCard.taskBundle.tabs) {
          const tabIdx = cardTabs.findIndex((t) => t.runId === incomingTab.runId);
          if (tabIdx >= 0) {
            const eTab = cardTabs[tabIdx];
            cardTabs[tabIdx] = {
              ...eTab,
              ...incomingTab,
              replySegments: preferMergedTaskTabReplySegments(eTab, incomingTab),
              summaryText: incomingTab.summaryText || eTab.summaryText,
              updatedAt: Math.max(eTab.updatedAt, incomingTab.updatedAt),
              status: incomingTab.status,
            };
          } else {
            cardTabs.push(incomingTab);
          }
        }
        mergedCards[existingCardIdx] = {
          ...existingCard,
          updatedAt: Math.max(existingCard.updatedAt, incomingCard.updatedAt),
          taskBundle: {
            ...existingCard.taskBundle,
            tabs: cardTabs,
            latestActiveAt: Math.max(existingCard.taskBundle.latestActiveAt, incomingCard.taskBundle.latestActiveAt),
            totalCount: cardTabs.length,
            runningCount: cardTabs.filter((t) => t.status === 'running').length,
            completedCount: cardTabs.filter((t) => t.status === 'completed').length,
            failedCount: cardTabs.filter((t) => t.status === 'error').length,
            cancelledCount: cardTabs.filter((t) => t.status === 'cancelled').length,
          },
        };
      } else {
        mergedCards.push(incomingCard);
      }
    }
    merged.planTaskCards = mergedCards;
  }

  return merged;
}

function displayStepRank(stepName: string, stepIndex: number): number {
  if (Object.prototype.hasOwnProperty.call(DISPLAY_STEP_ORDER, stepName)) {
    return DISPLAY_STEP_ORDER[stepName];
  }
  return 1000 + (Number.isFinite(stepIndex) ? stepIndex : Number.MAX_SAFE_INTEGER);
}

/** 按规范展示序排序，避免 PlanUpdated 晚于 execute start 时任务执行排在任务理解前 */
function sortTimelineSteps(timeline: WorkflowTimelineMessage): WorkflowTimelineMessage {
  return {
    ...timeline,
    steps: timeline.steps.slice().sort((a, b) => {
      const rankA = displayStepRank(a.stepName, a.stepIndex);
      const rankB = displayStepRank(b.stepName, b.stepIndex);
      if (rankA !== rankB) return rankA - rankB;
      if (a.createdAt !== b.createdAt) return a.createdAt - b.createdAt;
      return a.stepId.localeCompare(b.stepId);
    })
  };
}

function ensureTimeline(
  timelines: WorkflowTimelineMessage[],
  seed: {
    sessionId: string;
    runId: string;
    workflowId?: string;
    workflowName?: string;
    createdAt?: unknown;
  }
): { timeline: WorkflowTimelineMessage; index: number } {
  const idx = timelines.findIndex((item) => item.runId === seed.runId);
  const eventAt = normalizeUnix(seed.createdAt);

  if (idx >= 0) {
    const existing = cloneTimeline(timelines[idx]);
    existing.sessionId = seed.sessionId;
    existing.workflowId = seed.workflowId || existing.workflowId || 'workflow';
    existing.workflowName = seed.workflowName || existing.workflowName || 'Workflow';
    applyTimelineUpdatedAtFromLatestEvent(existing, seed.createdAt);
    timelines[idx] = existing;
    return {
      timeline: existing,
      index: idx
    };
  }

  const timeline: WorkflowTimelineMessage = {
    sessionId: seed.sessionId,
    runId: seed.runId,
    workflowId: seed.workflowId || 'workflow',
    workflowName: seed.workflowName || 'Workflow',
    status: 'running',
    createdAt: eventAt,
    updatedAt: eventAt,
    finalContent: '',
    steps: [],
    lastEventIndex: 0
  };

  timelines.push(timeline);
  return {
    timeline,
    index: timelines.length - 1
  };
}

function findTimelineIndexByStepId(timelines: WorkflowTimelineMessage[], stepId: string): number {
  return timelines.findIndex((timeline) => timeline.steps.some((step) => step.stepId === stepId));
}

function findLatestRunningTimelineIndex(timelines: WorkflowTimelineMessage[]): number {
  let selected = -1;
  let latestAt = -1;

  timelines.forEach((timeline, idx) => {
    if (timeline.status !== 'running') return;
    if (timeline.updatedAt > latestAt) {
      latestAt = timeline.updatedAt;
      selected = idx;
    }
  });

  return selected;
}

function ensureStep(
  timeline: WorkflowTimelineMessage,
  seed: {
    stepId?: string;
    stepName?: string;
    stepIndex?: unknown;
    eventAt?: unknown;
    forceCreate?: boolean;
  }
): WorkflowStepViewModel | null {
  const eventAt = normalizeUnix(seed.eventAt, timeline.updatedAt);
  const normalizedName = normalizeStepName(seed.stepName);
  const normalizedIndex = normalizeStepIndex(seed.stepIndex);
  const resolvedStepId =
    (typeof seed.stepId === 'string' && seed.stepId.trim() !== '' ? seed.stepId.trim() : '')
    || `${normalizedName}-${normalizedIndex}`;
  const existingIdx = timeline.steps.findIndex((step) => step.stepId === resolvedStepId);

  if (existingIdx >= 0) {
    const existing = cloneStep(timeline.steps[existingIdx]);
    const nextStepName = normalizedName === 'unknown_step' ? existing.stepName : normalizedName;
    existing.stepName = nextStepName;
    existing.stepIndex = normalizedIndex === Number.MAX_SAFE_INTEGER ? existing.stepIndex : normalizedIndex;
    existing.displayName = STEP_TITLE_MAP[nextStepName] ?? existing.displayName ?? nextStepName;
    existing.iconKey = STEP_ICON_MAP[nextStepName] ?? existing.iconKey ?? 'default';
    existing.updatedAt = Math.max(existing.updatedAt, eventAt);
    timeline.steps[existingIdx] = existing;
    return existing;
  }

  const shouldDisplay = DISPLAY_STEP_NAMES.has(normalizedName) || !!seed.forceCreate;
  if (!shouldDisplay) return null;

  const displayName = STEP_TITLE_MAP[normalizedName] ?? (normalizedName === 'unknown_step' ? '子任务执行' : normalizedName);
  const iconKey = STEP_ICON_MAP[normalizedName] ?? 'default';
  const createdAt = eventAt;

  const step: WorkflowStepViewModel = {
    stepId: resolvedStepId,
    stepName: normalizedName,
    stepIndex: Number.isFinite(normalizedIndex) ? normalizedIndex : Number.MAX_SAFE_INTEGER,
    displayName,
    iconKey,
    status: 'running',
    createdAt,
    updatedAt: createdAt,
    taskBundle: ensureTaskBundle(resolvedStepId)
  };

  // execute_plan/loop_execute step 建立时，迁移 pending main-agent toolCalls
  if ((normalizedName === 'execute_plan' || normalizedName === 'loop_execute') && 
      timeline.pendingMainAgentToolCalls && 
      timeline.pendingMainAgentToolCalls.length > 0) {
    const existingIds = new Set((step.toolCalls ?? []).map((t) => t.toolCallId));
    const toMigrate = timeline.pendingMainAgentToolCalls.filter((t) => !existingIds.has(t.toolCallId));
    if (toMigrate.length > 0) {
      step.toolCalls = [...(step.toolCalls ?? []), ...toMigrate].sort((a, b) => a.createdAt - b.createdAt);
    }
    timeline.pendingMainAgentToolCalls = [];
  }

  timeline.steps.push(step);
  return step;
}

function findExistingStep(
  timeline: WorkflowTimelineMessage,
  seed: {
    stepId?: string;
    fallbackStepId?: string;
    stepName?: string;
    stepIndex?: unknown;
  }
): WorkflowStepViewModel | null {
  const explicitStepId = typeof seed.stepId === 'string' && seed.stepId.trim() !== '' ? seed.stepId.trim() : '';
  const fallbackStepId =
    typeof seed.fallbackStepId === 'string' && seed.fallbackStepId.trim() !== '' ? seed.fallbackStepId.trim() : '';
  const normalizedName = normalizeStepName(seed.stepName);
  const normalizedIndex = normalizeStepIndex(seed.stepIndex);
  const derivedStepId = `${normalizedName}-${normalizedIndex}`;

  for (const candidateId of [explicitStepId, fallbackStepId, derivedStepId]) {
    if (!candidateId) continue;

    const existing = timeline.steps.find((step) => step.stepId === candidateId);
    if (existing) {
      return existing;
    }
  }

  if (normalizedName !== 'unknown_step') {
    return timeline.steps.find((step) => step.stepName === normalizedName) ?? null;
  }

  return null;
}

function toPlanBindingKey(stepId: string | undefined, planWorkflowId: string | undefined): string | undefined {
  if (!planWorkflowId || planWorkflowId.trim() === '') {
    return undefined;
  }

  if (!stepId || stepId.trim() === '') {
    return undefined;
  }

  const normalizedStepId = stepId.trim();
  return `${normalizedStepId}::${planWorkflowId.trim()}`;
}

function parsePlanBindingKey(bindingKey: string | undefined): { stepId?: string; planWorkflowId?: string } {
  if (!bindingKey || bindingKey.trim() === '') {
    return {};
  }

  const idx = bindingKey.indexOf('::');
  if (idx <= -1) {
    return {
      planWorkflowId: bindingKey.trim()
    };
  }

  const rawStepId = bindingKey.slice(0, idx).trim();
  const planWorkflowId = bindingKey.slice(idx + 2).trim();
  return {
    stepId: rawStepId && rawStepId !== '__NO_STEP__' ? rawStepId : undefined,
    planWorkflowId: planWorkflowId || undefined
  };
}

/**
 * 在指定 timeline 上按 planId 后缀找已有 plan 卡片的 bindingKey。
 * 用于 lookup map 未命中但卡片已在当前 run 上建好的流式场景。
 */
function findPlanBindingOnTimeline(
  timeline: WorkflowTimelineMessage | undefined,
  planId: string,
  preferredStepId?: string
): string | undefined {
  if (!timeline || !planId) return undefined;
  const suffix = `::${planId}`;
  if (preferredStepId) {
    const step = timeline.steps.find((s) => s.stepId === preferredStepId);
    const hit = (step?.planTaskCards ?? []).find((c) => c.planBindingKey.endsWith(suffix));
    if (hit) return hit.planBindingKey;
  }
  for (const step of timeline.steps) {
    const hit = (step.planTaskCards ?? []).find((c) => c.planBindingKey.endsWith(suffix));
    if (hit) return hit.planBindingKey;
  }
  return undefined;
}

/**
 * 子 run 写回 timeline：必须优先用 runId 第三段 workflowRunId，
 * 避免同 session 多轮复用 stepId 时 findTimelineIndexByStepId 命中旧轮，
 * 导致「当前卡片总计仍为 0、replay 重建却正常」。
 */
function findTimelineIndexForChildRun(
  timelines: WorkflowTimelineMessage[],
  ownerStepId: string | undefined,
  workflowRunId?: string
): number {
  if (workflowRunId) {
    const byRun = timelines.findIndex((tl) => tl.runId === workflowRunId);
    if (byRun >= 0) return byRun;
  }
  if (ownerStepId) {
    const byStep = findTimelineIndexByStepId(timelines, ownerStepId);
    if (byStep >= 0) return byStep;
  }
  return findLatestRunningTimelineIndex(timelines);
}

/**
 * 当 runId 格式为 "planId:selfRunId[:workflowRunId]" 时，通过 planId 后缀匹配在 planBindingLookupMap 中查找绑定 key。
 * 用于子 workflow 事件无法通过内部 stepId 直接匹配外层 plan 的场景。
 * sessionId + planId 联合定位，避免多 session 并行时 planId 冲突。
 * 当提供 timelines + workflowRunId 时，额外验证候选 stepId 属于目标 timeline，
 * 避免同 session 多轮 workflow 共享 planId 导致归属错误。
 */
function findPlanBindingByRunIdSuffix(
  taskRunId: string,
  planBindingLookupMap: Record<string, string>,
  stepToSessionMap?: Record<string, string>,
  sessionId?: string,
  timelines?: WorkflowTimelineMessage[],
  workflowRunId?: string,
  eventStepId?: string
): string | undefined {
  const colonIdx = taskRunId.indexOf(':');
  if (colonIdx <= 0) return undefined;
  const planIdFromRunId = taskRunId.substring(0, colonIdx);
  const suffix = `::${planIdFromRunId}`;
  const needSessionFilter = !!sessionId && !!stepToSessionMap;
  // 当提供 workflowRunId 时，用于验证候选 step 属于目标 timeline
  const needTimelineFilter = !!workflowRunId && !!timelines && timelines.length > 0;
  const targetTimeline = needTimelineFilter
    ? timelines!.find((tl) => tl.runId === workflowRunId)
    : undefined;

  // 优先：当前 timeline 上已有卡片（流式 PlanExecutor 已建卡、lookup 偶发未命中时）
  const onTimeline = findPlanBindingOnTimeline(targetTimeline, planIdFromRunId, eventStepId);
  if (onTimeline) return onTimeline;

  // 次优：事件自带 stepId + planId 直查
  if (eventStepId) {
    const direct = toPlanBindingKey(eventStepId, planIdFromRunId);
    if (direct && planBindingLookupMap[direct]) {
      return planBindingLookupMap[direct];
    }
  }

  for (const [bindingKey, mappedValue] of Object.entries(planBindingLookupMap)) {
    if (!bindingKey.endsWith(suffix)) continue;
    const sepIdx = bindingKey.indexOf('::');
    if (sepIdx <= 0) continue;
    const ownerStepId = bindingKey.substring(0, sepIdx);
    // 验证 bindingKey 对应的 step 属于目标 session（缺省映射时不误杀，交给 timeline 过滤）
    if (needSessionFilter) {
      const mappedSession = stepToSessionMap![ownerStepId];
      if (mappedSession != null && mappedSession !== sessionId) continue;
    }
    // 验证 step 属于目标 timeline（同 session 多轮 workflow 场景）
    if (targetTimeline) {
      if (!targetTimeline.steps.some((s) => s.stepId === ownerStepId)) continue;
    }
    return mappedValue;
  }
  return undefined;
}

function resolveStepNameForTaskEvent(existingStepName: string, incomingStepName: unknown): string {
  const normalizedIncoming = normalizeStepName(incomingStepName);
  if (normalizedIncoming === 'unknown_step') {
    return existingStepName;
  }

  if (DISPLAY_STEP_NAMES.has(existingStepName) && !DISPLAY_STEP_NAMES.has(normalizedIncoming)) {
    // Keep the parent display step stable when nested executor nodes emit their own step names.
    return existingStepName;
  }

  return normalizedIncoming;
}

function findStepByPlanWorkflowId(
  timeline: WorkflowTimelineMessage,
  planWorkflowId?: string,
  expectedStepId?: string
): WorkflowStepViewModel | null {
  if (!planWorkflowId) return null;

  if (expectedStepId) {
    const exactStep = timeline.steps.find((step) => step.stepId === expectedStepId);
    if (!exactStep) return null;
    const cards = exactStep.planTaskCards ?? [];
    return cards.some((card) => card.planWorkflowId === planWorkflowId) ? exactStep : null;
  }

  let matched: WorkflowStepViewModel | null = null;

  for (const step of timeline.steps) {
    const cards = step.planTaskCards ?? [];
    if (cards.some((card) => card.planWorkflowId === planWorkflowId)) {
      if (matched) {
        return null;
      }
      matched = step;
    }
  }

  return matched;
}

function upsertPlanTaskCard(
  step: WorkflowStepViewModel,
  payload: {
    planBindingKey: string;
    planWorkflowId: string;
    planDescription?: string;
    createdAt: number;
    updatedAt: number;
  }
): WorkflowStepViewModel {
  const nextStep = cloneStep(step);
  const nextCards = (nextStep.planTaskCards ?? []).map(clonePlanTaskCard);
  const existingIndex = nextCards.findIndex((item) => (
    item.planBindingKey === payload.planBindingKey
    || (!item.planBindingKey && item.planWorkflowId === payload.planWorkflowId)
  ));
  const description =
    typeof payload.planDescription === 'string' && payload.planDescription.trim() !== ''
      ? payload.planDescription.trim()
      : '';

  if (existingIndex >= 0) {
    const existing = nextCards[existingIndex];
    nextCards[existingIndex] = {
      ...existing,
      planBindingKey: payload.planBindingKey,
      planDescription: description || existing.planDescription,
      updatedAt: Math.max(existing.updatedAt, payload.updatedAt)
    };
  } else {
    if (!description) {
      return nextStep;
    }

    nextCards.push({
      planBindingKey: payload.planBindingKey,
      planWorkflowId: payload.planWorkflowId,
      planDescription: description,
      createdAt: payload.createdAt,
      updatedAt: payload.updatedAt,
      taskBundle: ensureTaskBundle(payload.planBindingKey)
    });
  }

  nextStep.planTaskCards = nextCards.sort((a, b) => a.createdAt - b.createdAt);
  nextStep.updatedAt = Math.max(nextStep.updatedAt, payload.updatedAt);
  return nextStep;
}

function upsertPlanTaskTab(
  step: WorkflowStepViewModel,
  payload: {
    planBindingKey?: string;
    planWorkflowId?: string;
    planDescription?: string;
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
): WorkflowStepViewModel {
  if (!payload.planWorkflowId || !payload.planBindingKey) {
    return step;
  }

  const withCard = upsertPlanTaskCard(step, {
    planBindingKey: payload.planBindingKey,
    planWorkflowId: payload.planWorkflowId,
    planDescription: payload.planDescription,
    createdAt: payload.createdAt,
    updatedAt: payload.updatedAt
  });

  const cards = (withCard.planTaskCards ?? []).map(clonePlanTaskCard);
  const cardIndex = cards.findIndex((item) => item.planBindingKey === payload.planBindingKey);
  if (cardIndex < 0) {
    return withCard;
  }

  const card = cards[cardIndex];
  const shadowStep: WorkflowStepViewModel = {
    ...withCard,
    stepId: payload.planBindingKey,
    taskBundle: cloneTaskBundle(card.taskBundle),
    planTaskCards: undefined
  };

  const updatedShadow = upsertTaskTab(shadowStep, {
    runId: payload.runId,
    runType: payload.runType,
    title: payload.title,
    subtitle: payload.subtitle,
    status: payload.status,
    createdAt: payload.createdAt,
    updatedAt: payload.updatedAt,
    contentDelta: payload.contentDelta,
    reasoningDelta: payload.reasoningDelta,
    finalContent: payload.finalContent
  });

  cards[cardIndex] = {
    ...card,
    taskBundle: updatedShadow.taskBundle ?? card.taskBundle,
    updatedAt: Math.max(card.updatedAt, payload.updatedAt)
  };

  return {
    ...withCard,
    updatedAt: Math.max(withCard.updatedAt, payload.updatedAt),
    planTaskCards: cards
  };
}

function mapTaskStatus(eventName: string): WorkflowTaskStatus {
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

function finalizeTimelineForTerminalStatus(
  timeline: WorkflowTimelineMessage,
  status: WorkflowStatus,
  eventAt: number
): WorkflowTimelineMessage {
  const terminalTaskStatus = mapWorkflowStatusToTaskStatus(status);

  const finalizedSteps = timeline.steps.map((step) => {
    const nextStep = cloneStep(step);

    if (nextStep.status === 'running') {
      nextStep.status = status;
    }
    nextStep.updatedAt = Math.max(nextStep.updatedAt, eventAt);

    if (nextStep.taskBundle) {
      const bundle = cloneTaskBundle(nextStep.taskBundle);
      let hasRunningTabs = false;

      bundle.tabs = bundle.tabs.map((tab) => {
        if (tab.status !== 'running') {
          return tab;
        }

        hasRunningTabs = true;
        return {
          ...tab,
          status: terminalTaskStatus,
          updatedAt: Math.max(tab.updatedAt, eventAt)
        };
      });

      if (hasRunningTabs) {
        bundle.latestActiveAt = Math.max(bundle.latestActiveAt, eventAt);
      }

      nextStep.taskBundle = updateTaskBundleStats(bundle);
    }

    // workflow 结束时，将 flatten_plan 步骤中所有 plan item 的 status 置为 null（隐藏状态图标）
    if (
      nextStep.renderContent &&
      nextStep.renderContent.type === 'flatten_plan' &&
      nextStep.renderContent.steps.length > 0
    ) {
      nextStep.renderContent = {
        ...nextStep.renderContent,
        steps: nextStep.renderContent.steps.map((item) => ({
          ...item,
          status: null
        }))
      };
    }

    if (nextStep.planTaskCards && nextStep.planTaskCards.length > 0) {
      nextStep.planTaskCards = nextStep.planTaskCards.map((card) => {
        const bundle = cloneTaskBundle(card.taskBundle);
        let hasRunningTabs = false;

        bundle.tabs = bundle.tabs.map((tab) => {
          if (tab.status !== 'running') {
            return tab;
          }

          hasRunningTabs = true;
          return {
            ...tab,
            status: terminalTaskStatus,
            updatedAt: Math.max(tab.updatedAt, eventAt)
          };
        });

        if (hasRunningTabs) {
          bundle.latestActiveAt = Math.max(bundle.latestActiveAt, eventAt);
        }

        return {
          ...card,
          updatedAt: Math.max(card.updatedAt, eventAt),
          taskBundle: updateTaskBundleStats(bundle)
        };
      });
    }

    return nextStep;
  });

  return {
    ...timeline,
    status,
    steps: finalizedSteps
  };
}

function mutateTaskTabOnStep(
  step: WorkflowStepViewModel,
  taskRunId: string,
  planBindingKey: string | undefined,
  mutate: (segments: WorkflowTaskTabReplySegment[]) => WorkflowTaskTabReplySegment[],
  tabPatch?: Partial<WorkflowTaskTabItem>
): WorkflowStepViewModel {
  const nextStep = cloneStep(step);
  mutateTaskTabSegmentsInPlace(nextStep, taskRunId, planBindingKey, mutate, tabPatch);
  return nextStep;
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
): WorkflowStepViewModel {
  const nextStep = cloneStep(step);
  const bundle = nextStep.taskBundle ? cloneTaskBundle(nextStep.taskBundle) : ensureTaskBundle(nextStep.stepId);
  const tabIndex = bundle.tabs.findIndex((tab) => tab.runId === payload.runId);
  const previous = tabIndex >= 0 ? bundle.tabs[tabIndex] : undefined;

  let segments = migrateTaskTabSegments(
    previous ?? {
      tabId: `${nextStep.stepId}-${payload.runId}`,
      runId: payload.runId,
      runType: payload.runType,
      title: payload.title ?? `任务 ${bundle.tabs.length + 1}`,
      status: payload.status,
      createdAt: payload.createdAt,
      updatedAt: payload.updatedAt,
      summaryText: '',
      stepId: nextStep.stepId,
      stepName: nextStep.stepName,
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

  const tab: WorkflowTaskTabItem = {
    tabId: previous?.tabId ?? `${nextStep.stepId}-${payload.runId}`,
    runId: payload.runId,
    runType: payload.runType,
    title:
      previous?.title
      ?? payload.title
      ?? `任务 ${bundle.tabs.length + (tabIndex >= 0 ? 0 : 1)} (${payload.runType === 'team' ? 'Team' : 'Run'})`,
    subtitle: previous?.subtitle ?? payload.subtitle,
    status: payload.status,
    createdAt: previous?.createdAt ?? payload.createdAt,
    updatedAt: payload.updatedAt,
    summaryText: truncate(primaryContent || previous?.summaryText || ''),
    replySegments: segments.length > 0 ? segments : undefined,
    intermediateContent: previous?.intermediateContent,
    stepId: nextStep.stepId,
    stepName: nextStep.stepName,
  };

  if (tabIndex >= 0) {
    bundle.tabs[tabIndex] = tab;
  } else {
    bundle.tabs.push(tab);
  }

  nextStep.taskBundle = updateTaskBundleStats(bundle);
  nextStep.updatedAt = Math.max(nextStep.updatedAt, payload.updatedAt);
  return nextStep;
}

function collectRunMaps(
  timelineList: WorkflowTimelineMessage[]
): {
  runToStepMap: Record<string, string>;
  runToPlanWorkflowMap: Record<string, string>;
  planWorkflowToStepMap: Record<string, string>;
  stepToSessionMap: Record<string, string>;
} {
  const runToStepMap: Record<string, string> = {};
  const runToPlanWorkflowMap: Record<string, string> = {};
  const planWorkflowToStepMap: Record<string, string> = {};
  const stepToSessionMap: Record<string, string> = {};

  for (const timeline of timelineList) {
    for (const step of timeline.steps) {
      stepToSessionMap[step.stepId] = timeline.sessionId;

      const tabs = step.taskBundle?.tabs ?? [];
      for (const tab of tabs) {
        runToStepMap[tab.runId] = step.stepId;
      }

      const cards = step.planTaskCards ?? [];
      for (const card of cards) {
        const planBindingKey = card.planBindingKey || toPlanBindingKey(step.stepId, card.planWorkflowId);
        if (!planBindingKey) continue;

        planWorkflowToStepMap[planBindingKey] = step.stepId;
        const planTabs = card.taskBundle?.tabs ?? [];
        for (const tab of planTabs) {
          runToStepMap[tab.runId] = step.stepId;
          runToPlanWorkflowMap[tab.runId] = planBindingKey;
        }
      }
    }
  }

  return {
    runToStepMap,
    runToPlanWorkflowMap,
    planWorkflowToStepMap,
    stepToSessionMap
  };
}

function getStepBundles(timelines: WorkflowTimelineMessage[]): WorkflowStepTaskBundle[] {
  const out: WorkflowStepTaskBundle[] = [];
  for (const timeline of timelines) {
    for (const step of timeline.steps) {
      if (step.taskBundle) {
        out.push(step.taskBundle);
      }
    }
  }
  return out;
}

export const WorkflowStreamStore = signalStore(
  { providedIn: 'root' },
  withState(initialState),
  withComputed((store) => ({
    activeSessionKey: computed(() => toSessionKey(store.activeSessionId())),
    activeWorkflowTimeline: computed(() => {
      const key = toSessionKey(store.activeSessionId());
      return store.workflowBySession()[key] ?? [];
    }),
    activeStepTaskBundles: computed(() => {
      const key = toSessionKey(store.activeSessionId());
      const timelines = store.workflowBySession()[key] ?? [];
      return getStepBundles(timelines);
    }),
    activeHasRunningTask: computed(() => {
      const key = toSessionKey(store.activeSessionId());
      const timelines = store.workflowBySession()[key] ?? [];
      return getStepBundles(timelines).some((bundle) => bundle.runningCount > 0);
    })
  })),
  withMethods((store) => ({
    setActiveSession(sessionId: string | null): void {
      patchState(store, { activeSessionId: sessionId });
    },

    setSessionWorkflowHistory(sessionId: string, timelines: WorkflowTimelineMessage[]): void {
      const key = toSessionKey(sessionId);
      const incoming = cloneTimelineList(timelines);
      const incomingRunIds = new Set(incoming.map((item) => item.runId));
      const existing = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const preservedRunning = existing.filter((item) => item.status === 'running' && !incomingRunIds.has(item.runId));
      const mergedTimelines = [...incoming, ...preservedRunning]
        .sort((a, b) => {
          if (a.createdAt !== b.createdAt) return a.createdAt - b.createdAt;
          return a.updatedAt - b.updatedAt;
        });

      const nextWorkflowBySession = updateRecord(store.workflowBySession(), key, mergedTimelines);
      const maps = collectRunMaps(mergedTimelines);

      patchState(store, {
        workflowBySession: nextWorkflowBySession,
        runToStepMap: {
          ...store.runToStepMap(),
          ...maps.runToStepMap
        },
        runToPlanWorkflowMap: {
          ...store.runToPlanWorkflowMap(),
          ...maps.runToPlanWorkflowMap
        },
        planWorkflowToStepMap: {
          ...store.planWorkflowToStepMap(),
          ...maps.planWorkflowToStepMap
        },
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          ...maps.stepToSessionMap
        }
      });
    },

    upsertWorkflowStart(payload: {
      sessionId: string;
      runId: string;
      workflowId?: string;
      workflowName?: string;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.runId) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const ensured = ensureTimeline(timelines, payload);

      ensured.timeline.status = 'running';
      applyTimelineUpdatedAtFromLatestEvent(ensured.timeline, payload.createdAt);

      // Loop 模式：确保 orchestrate step 在 WorkflowStarted 时就存在（用于立即显示任务理解 step）
      const hasOrchestrate = ensured.timeline.steps.some(s => s.stepName === 'orchestrate');
      if (!hasOrchestrate) {
        const orchStep = ensureStep(ensured.timeline, {
          stepId: `orchestrate-${payload.runId}`,
          stepName: 'orchestrate',
          stepIndex: 0,
          eventAt: payload.createdAt
        });
        if (orchStep) {
          orchStep.status = 'running';
        }
      }

      timelines[ensured.index] = sortTimelineSteps(ensured.timeline);

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /** Loop 模式：记录非 DISPLAY_STEP 的 StepStarted/StepCompleted 到 prePlanSteps */
    recordPrePlanStep(payload: {
      sessionId: string;
      runId?: string;
      stepName: string;
      status: 'running' | 'completed';
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.stepName) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      let timelineIndex = payload.runId
        ? timelines.findIndex(t => t.runId === payload.runId)
        : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      if (timeline.hasPlanUpdated) return; // PlanUpdated 后不再记录

      const entries: PrePlanStepEntry[] = timeline.prePlanSteps ? [...timeline.prePlanSteps] : [];
      const existing = entries.find(e => e.stepName === payload.stepName);
      if (existing) {
        // 合并：StepCompleted 覆盖 running 状态
        if (payload.status === 'completed') {
          existing.status = 'completed';
        }
      } else {
        entries.push({ stepName: payload.stepName, status: payload.status, createdAt: normalizeUnix(payload.createdAt, 0) });
      }
      timeline.prePlanSteps = entries;
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = timeline;

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /** 子 workflow 内部 step 事件记录到对应 planCard 的 subWorkflowSteps */
    recordSubWorkflowStep(payload: {
      sessionId: string;
      runId: string;
      stepId?: string;
      stepName: string;
      status: 'running' | 'completed' | 'error' | 'cancelled';
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.runId || !payload.stepName) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const taskRunParts = payload.runId.split(':');
      const workflowRunId = taskRunParts.length >= 3 ? taskRunParts[2] : undefined;
      let timelineIndex = findTimelineIndexForChildRun(timelines, undefined, workflowRunId);
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const planIdFromRunId = payload.runId.substring(0, payload.runId.indexOf(':'));

      // 在所有 step 的 planTaskCards 中找到匹配的 card
      let found = false;
      for (const step of timeline.steps) {
        const cards = step.planTaskCards;
        if (!cards) continue;
        for (let ci = 0; ci < cards.length; ci++) {
          const card = cards[ci];
          if (card.planBindingKey.includes(planIdFromRunId) || card.planWorkflowId === planIdFromRunId) {
            const clonedCard = { ...card, subWorkflowSteps: [...(card.subWorkflowSteps ?? [])] };
            const effectiveStepId = payload.stepId || `${payload.stepName}-${Date.now()}`;
            const existing = clonedCard.subWorkflowSteps.find(n => n.stepName === payload.stepName && n.status === 'running');
            if (payload.status === 'running') {
              if (!existing) {
                clonedCard.subWorkflowSteps.push({
                  stepId: effectiveStepId,
                  stepName: payload.stepName,
                  status: 'running',
                  createdAt: normalizeUnix(payload.createdAt, 0)
                });
              }
            } else {
              // completed/error/cancelled: 更新已有的 running 节点
              if (existing) {
                existing.status = payload.status;
              } else {
                clonedCard.subWorkflowSteps.push({
                  stepId: effectiveStepId,
                  stepName: payload.stepName,
                  status: payload.status,
                  createdAt: normalizeUnix(payload.createdAt, 0)
                });
              }
            }
            cards[ci] = clonedCard;
            found = true;
            break;
          }
        }
        if (found) break;
      }

      if (!found) return;

      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    upsertStepStart(payload: {
      sessionId: string;
      runId?: string;
      workflowId?: string;
      workflowName?: string;
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      let timelineIndex =
        typeof payload.runId === 'string' && payload.runId.trim() !== ''
          ? timelines.findIndex((timeline) => timeline.runId === payload.runId)
          : -1;

      if (timelineIndex < 0 && payload.stepId) {
        timelineIndex = findTimelineIndexByStepId(timelines, payload.stepId);
      }

      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }

      if (timelineIndex < 0) {
        if (!payload.runId) return;
        const ensured = ensureTimeline(timelines, {
          sessionId: payload.sessionId,
          runId: payload.runId,
          workflowId: payload.workflowId,
          workflowName: payload.workflowName,
          createdAt: payload.createdAt
        });
        timelineIndex = ensured.index;
      }

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const step = ensureStep(timeline, {
        stepId: payload.stepId,
        stepName: payload.stepName,
        stepIndex: payload.stepIndex,
        eventAt: payload.createdAt
      });
      if (!step) return;

      step.status = 'running';
      step.updatedAt = Math.max(step.updatedAt, normalizeUnix(payload.createdAt, step.updatedAt));
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);

      timelines[timelineIndex] = sortTimelineSteps(timeline);

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [step.stepId]: payload.sessionId
        }
      });
    },

    upsertStepCompletion(payload: {
      sessionId: string;
      runId?: string;
      workflowId?: string;
      workflowName?: string;
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      content?: unknown;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      let timelineIndex =
        typeof payload.runId === 'string' && payload.runId.trim() !== ''
          ? timelines.findIndex((timeline) => timeline.runId === payload.runId)
          : -1;

      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }

      if (timelineIndex < 0) {
        if (!payload.runId) return;
        const ensured = ensureTimeline(timelines, {
          sessionId: payload.sessionId,
          runId: payload.runId,
          workflowId: payload.workflowId,
          workflowName: payload.workflowName,
          createdAt: payload.createdAt
        });
        timelineIndex = ensured.index;
      }

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const existingStep = findExistingStep(timeline, {
        stepId: payload.stepId,
        stepName: payload.stepName,
        stepIndex: payload.stepIndex
      });
      if (!existingStep) return;

      // resolveStepNameForTaskEvent 保护已有的 display step name（如 execute_plan）不被 loop_execute 等覆盖
      const resolvedStepName = resolveStepNameForTaskEvent(existingStep.stepName, payload.stepName);
      const normalizedStepName = normalizeStepName(resolvedStepName);

      const step = ensureStep(timeline, {
        stepId: existingStep.stepId,
        stepName: resolvedStepName,
        stepIndex: payload.stepIndex ?? existingStep.stepIndex,
        eventAt: payload.createdAt
      });
      if (!step) return;

      step.stepName = normalizedStepName;
      step.displayName = STEP_TITLE_MAP[normalizedStepName] ?? step.displayName;
      step.iconKey = STEP_ICON_MAP[normalizedStepName] ?? step.iconKey;
      step.rawContent = payload.content;
      step.renderContent = buildStepRenderContent(normalizedStepName, payload.content);
      step.status = 'completed';
      step.updatedAt = Math.max(step.updatedAt, normalizeUnix(payload.createdAt, step.updatedAt));

      if (normalizedStepName === 'format_result' && step.renderContent.type === 'format_result') {
        timeline.finalContent = step.renderContent.text;
      }

      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [step.stepId]: payload.sessionId
        }
      });
    },

    /**
     * 通过 lookupKey 反查 planBindingKey（支持 stepId::planId 和 stepId::workflowId 两种格式）
     */
    resolvePlanBindingKey(lookupKey: string | undefined): string | undefined {
      if (!lookupKey) return undefined;
      return store.planBindingLookupMap()[lookupKey];
    },

    /**
     * 处理 CustomEvent: PlanUpdated
     * - goal → 找或创建 orchestrate 步骤，写入 { type: 'orchestrate', goal } renderContent
     * - steps → 找或创建 flatten_plan 步骤，写入 { type: 'flatten_plan', steps } renderContent
     */
    handlePlanUpdatedEvent(payload: {
      sessionId: string;
      runId?: string;
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      goal?: string;
      steps?: import('@domain/workflow').PlanUpdatedStepItem[];
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);

      // 1. 找到或定位 timeline（优先本轮 workflow runId，避免多轮串写）
      let timelineIndex = -1;
      if (typeof payload.runId === 'string' && payload.runId.trim() !== '') {
        timelineIndex = timelines.findIndex((timeline) => timeline.runId === payload.runId);
      }
      if (timelineIndex < 0 && payload.stepId) {
        timelineIndex = findTimelineIndexByStepId(timelines, payload.stepId);
      }
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }

      // 3. 如果仍找不到 timeline，创建一条（确保 PlanUpdated 有地方落地）
      if (timelineIndex < 0) {
        const newTimeline: WorkflowTimelineMessage = {
          sessionId: payload.sessionId,
          runId: payload.runId ?? `plan-updated-${Date.now()}`,
          workflowId: '',
          workflowName: '',
          status: 'running',
          steps: [],
          thinking: { event: '', content: '' },
          createdAt: normalizeUnix(payload.createdAt, Date.now()),
          updatedAt: normalizeUnix(payload.createdAt, Date.now())
        };
        timelines.push(newTimeline);
        timelineIndex = timelines.length - 1;
      }

      const eventAt = normalizeUnix(payload.createdAt, timelines[timelineIndex].updatedAt);
      const timeline = cloneTimeline(timelines[timelineIndex]);
      timeline.hasPlanUpdated = true;
      const updatedStepIds: string[] = [];

      // 4. 创建/更新 orchestrate 步骤（使用 goal）
      if (payload.goal) {
        // 优先匹配已存在的 orchestrate step（可能由 WorkflowStarted 预创建）
        const existingOrch = timeline.steps.find(s => s.stepName === 'orchestrate');
        const orchStepId = existingOrch?.stepId;
        const orchestrateStep = ensureStep(timeline, {
          stepId: orchStepId,
          stepName: 'orchestrate',
          stepIndex: 0,
          eventAt,
          forceCreate: true
        });
        if (orchestrateStep) {
          const idx = timeline.steps.findIndex((s) => s.stepId === orchestrateStep.stepId);
          if (idx >= 0) {
            timeline.steps[idx] = {
              ...cloneStep(orchestrateStep),
              status: 'completed',
              renderContent: { type: 'orchestrate', goal: payload.goal },
              updatedAt: eventAt
            };
            updatedStepIds.push(orchestrateStep.stepId);
          }
        }
      }

      // 5. 创建/更新 flatten_plan 步骤（使用 steps）
      const planItems = payload.steps ?? [];
      if (planItems.length > 0) {
        // 优先匹配已存在的 flatten_plan step（可能由 replay 以 flatten-plan-${runId} 创建）
        const existingFlatten = timeline.steps.find(s => s.stepName === 'flatten_plan');
        const flattenStepId = existingFlatten?.stepId;
        const flattenPlanStep = ensureStep(timeline, {
          stepId: flattenStepId,
          stepName: 'flatten_plan',
          stepIndex: 1,
          eventAt,
          forceCreate: true
        });
        if (flattenPlanStep) {
          const idx = timeline.steps.findIndex((s) => s.stepId === flattenPlanStep.stepId);
          if (idx >= 0) {
            const prevVersion = flattenPlanStep.planVersion ?? 0;
            timeline.steps[idx] = {
              ...cloneStep(flattenPlanStep),
              status: 'completed',
              renderContent: {
                type: 'flatten_plan',
                steps: planItems.map((item, i) => ({
                  step_number: i + 1,
                  task_description: item.description,
                  status: normalizePlanStepStatus(item.status)
                }))
              },
              // 已有 renderContent 时为覆盖更新，递增 planVersion 驱动 UI 动画
              planVersion: flattenPlanStep.renderContent ? prevVersion + 1 : prevVersion,
              updatedAt: eventAt
            };
            updatedStepIds.push(flattenPlanStep.stepId);
          }
        }

        // PlanExecutor 若带空 plan_description 先建了卡，这里用 PlanUpdated 描述回填标题
        const executeStep = timeline.steps.find((s) => s.stepName === 'execute_plan');
        if (executeStep?.planTaskCards?.length) {
          const execIdx = timeline.steps.findIndex((s) => s.stepId === executeStep.stepId);
          if (execIdx >= 0) {
            let cards = executeStep.planTaskCards.map(clonePlanTaskCard);
            let changed = false;
            for (const item of planItems) {
              const rawItem = item as {
                plan_id?: string;
                step_id?: string;
                stepId?: string;
                description?: string;
              };
              const planId =
                (typeof rawItem.plan_id === 'string' ? rawItem.plan_id.trim() : '')
                || (typeof rawItem.step_id === 'string' ? rawItem.step_id.trim() : '')
                || (typeof rawItem.stepId === 'string' ? rawItem.stepId.trim() : '');
              const desc = typeof item.description === 'string' ? item.description.trim() : '';
              if (!planId || !desc) continue;
              const suffix = `::${planId}`;
              cards = cards.map((card) => {
                if (!card.planBindingKey.endsWith(suffix)) return card;
                if (card.planDescription === desc) return card;
                changed = true;
                return { ...card, planDescription: desc, updatedAt: Math.max(card.updatedAt, eventAt) };
              });
            }
            if (changed) {
              timeline.steps[execIdx] = {
                ...cloneStep(executeStep),
                planTaskCards: cards,
                updatedAt: Math.max(executeStep.updatedAt, eventAt)
              };
            }
          }
        }
      }

      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);

      const sessionMapUpdates: Record<string, string> = {};
      for (const sid of updatedStepIds) {
        sessionMapUpdates[sid] = payload.sessionId;
      }

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        ...(updatedStepIds.length > 0
          ? { stepToSessionMap: { ...store.stepToSessionMap(), ...sessionMapUpdates } }
          : {})
      });
    },

    upsertPlanTaskCardStart(payload: {
      sessionId: string;
      runId?: string;
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      planWorkflowId: string;
      planDescription?: string;
      /** PlanExecutorNodeStarted 中的 plan_id，用于建立 planId:stepId → planBindingKey 映射 */
      planId?: string;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.planWorkflowId) return;
      // 必须有 planId；plan_description 允许为空（后端偶发传 ""），用 planId 占位，PlanUpdated 可回填
      const hasPlanId = typeof payload.planId === 'string' && payload.planId.trim() !== '';
      if (!hasPlanId) return;
      const planDescription =
        typeof payload.planDescription === 'string' && payload.planDescription.trim() !== ''
          ? payload.planDescription.trim()
          : payload.planId!.trim();

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      let timelineIndex =
        typeof payload.runId === 'string' && payload.runId.trim() !== ''
          ? timelines.findIndex((timeline) => timeline.runId === payload.runId)
          : -1;

      if (timelineIndex < 0 && payload.stepId) {
        timelineIndex = findTimelineIndexByStepId(timelines, payload.stepId);
      }

      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }

      if (timelineIndex < 0) {
        if (!payload.runId) return;
        const ensured = ensureTimeline(timelines, {
          sessionId: payload.sessionId,
          runId: payload.runId,
          createdAt: payload.createdAt
        });
        timelineIndex = ensured.index;
      }

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const existingStep = findExistingStep(timeline, {
        stepId: payload.stepId,
        stepName: payload.stepName ?? 'execute_plan',
        stepIndex: payload.stepIndex
      }) ?? findStepByPlanWorkflowId(timeline, payload.planWorkflowId, payload.stepId);

      // planBindingKey 优先用 planId（区分同一 step 下多个 plan），兜底用 planWorkflowId
      // 使用最终匹配到的 step 的 stepId，避免 HITL 后 stepId 变化导致归属失败
      const resolvedStepId = existingStep?.stepId ?? payload.stepId;
      const planBindingKey = toPlanBindingKey(resolvedStepId, payload.planId ?? payload.planWorkflowId);

      const step = ensureStep(timeline, {
        stepId: existingStep?.stepId ?? payload.stepId,
        stepName: payload.stepName ?? existingStep?.stepName ?? 'execute_plan',
        stepIndex: payload.stepIndex ?? existingStep?.stepIndex,
        eventAt: payload.createdAt,
        forceCreate: true
      });
      if (!step) return;

      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
      const resolvedPlanBindingKey = planBindingKey ?? toPlanBindingKey(step.stepId, payload.planId ?? payload.planWorkflowId);
      if (!resolvedPlanBindingKey) return;

      const updatedStep = upsertPlanTaskCard(step, {
        planBindingKey: resolvedPlanBindingKey,
        planWorkflowId: payload.planWorkflowId,
        planDescription,
        createdAt: eventAt,
        updatedAt: eventAt
      });

      const hasPlanCard = (updatedStep.planTaskCards ?? []).some((item) => item.planBindingKey === resolvedPlanBindingKey);
      if (!hasPlanCard) {
        return;
      }

      const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
      if (stepIdx >= 0) {
        timeline.steps[stepIdx] = updatedStep;
      }

      // 迁移 pendingPlanToolCalls 到新建卡片（按 planId 匹配）
      const cardPlanId = payload.planId ?? payload.planWorkflowId;
      if (cardPlanId && timeline.pendingPlanToolCalls && timeline.pendingPlanToolCalls[cardPlanId]?.length) {
        const pendingForPlan = timeline.pendingPlanToolCalls[cardPlanId];
        const planIdSuffix = `::${cardPlanId}`;
        const cardIdx = (updatedStep.planTaskCards ?? []).findIndex((c) => c.planBindingKey.endsWith(planIdSuffix));
        if (cardIdx >= 0) {
          const card = updatedStep.planTaskCards![cardIdx];
          const existingIds = new Set((card.mainAgentToolCalls ?? []).map((t) => t.toolCallId));
          const toMigrate = pendingForPlan.filter((t) => !existingIds.has(t.toolCallId));
          if (toMigrate.length > 0) {
            updatedStep.planTaskCards![cardIdx] = {
              ...card,
              mainAgentToolCalls: [...(card.mainAgentToolCalls ?? []), ...toMigrate].sort((a, b) => a.createdAt - b.createdAt)
            };
          }
        }
        const newPending = { ...timeline.pendingPlanToolCalls };
        delete newPending[cardPlanId];
        timeline.pendingPlanToolCalls = Object.keys(newPending).length > 0 ? newPending : undefined;
        if (stepIdx >= 0) timeline.steps[stepIdx] = updatedStep;
      }

      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);

      // 同时注册两种 lookup key，指向同一个卡片的主 planBindingKey
      // key1: ${stepId}::${planId} → 供 runId 含 ":" 时使用
      // key2: ${stepId}::${workflowId} → 供 runId 不含 ":" 时使用
      const lookupByPlanId = payload.planId && updatedStep.stepId
        ? toPlanBindingKey(updatedStep.stepId, payload.planId)
        : undefined;
      const lookupByWorkflowId = toPlanBindingKey(updatedStep.stepId, payload.planWorkflowId);

      const newLookupEntries: Record<string, string> = {};
      if (lookupByPlanId) {
        newLookupEntries[lookupByPlanId] = resolvedPlanBindingKey;
      }
      if (lookupByWorkflowId) {
        newLookupEntries[lookupByWorkflowId] = resolvedPlanBindingKey;
      }

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        planWorkflowToStepMap: {
          ...store.planWorkflowToStepMap(),
          [resolvedPlanBindingKey]: updatedStep.stepId
        },
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [updatedStep.stepId]: payload.sessionId,
          // HITL 后 stepId 可能改变，同时注册新旧 stepId 的 session 映射
          ...(payload.stepId && payload.stepId !== updatedStep.stepId
            ? { [payload.stepId]: payload.sessionId }
            : {}),
        },
        planBindingLookupMap: {
          ...store.planBindingLookupMap(),
          ...newLookupEntries
        }
      });
    },

    /**
     * PlanExecutorNodeCompleted(failed) — 根据 planId + remoteRunId 找到对应子任务 tab 标记为 error
     */
    markPlanTaskTabFailed(payload: {
      sessionId: string;
      planId: string;
      remoteRunId: string;
      workflowRunId?: string;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.planId || !payload.remoteRunId) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);

      // 通过 planId 在 planBindingLookupMap 中查找对应的 planBindingKey
      // 使用 workflowRunId 过滤 timeline，避免同 session 多轮 workflow 的 planId 冲突
      const suffix = `::${payload.planId}`;
      const targetTimeline = payload.workflowRunId
        ? timelines.find((tl) => tl.runId === payload.workflowRunId)
        : undefined;
      let planBindingKey: string | undefined;
      for (const [bindingKey, mappedValue] of Object.entries(store.planBindingLookupMap())) {
        if (!bindingKey.endsWith(suffix)) continue;
        const sepIdx = bindingKey.indexOf('::');
        if (sepIdx <= 0) continue;
        const ownerStepId = bindingKey.substring(0, sepIdx);
        // 验证 step 属于目标 session
        if (store.stepToSessionMap()[ownerStepId] !== payload.sessionId) continue;
        // 验证 step 属于目标 timeline
        if (targetTimeline && !targetTimeline.steps.some((s) => s.stepId === ownerStepId)) continue;
        planBindingKey = mappedValue;
        break;
      }
      if (!planBindingKey) return;

      const ownerStepId = store.planWorkflowToStepMap()[planBindingKey];
      if (!ownerStepId) return;

      let timelineIndex = findTimelineIndexByStepId(timelines, ownerStepId);
      if (timelineIndex < 0 && payload.workflowRunId) {
        timelineIndex = timelines.findIndex((tl) => tl.runId === payload.workflowRunId);
      }
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);

      const stepIdx = timeline.steps.findIndex((s) => s.stepId === ownerStepId);
      if (stepIdx < 0) return;

      const step = cloneStep(timeline.steps[stepIdx]);
      const cards = (step.planTaskCards ?? []).map(clonePlanTaskCard);
      const cardIndex = cards.findIndex((c) => c.planBindingKey === planBindingKey);
      if (cardIndex < 0) return;

      const card = cards[cardIndex];
      const bundle = cloneTaskBundle(card.taskBundle);

      // 根据 remoteRunId 匹配子任务 tab：tab.runId.split(':')[1] === remoteRunId
      const tabIndex = bundle.tabs.findIndex((tab) => {
        const parts = tab.runId.split(':');
        return parts.length >= 2 ? parts[1] === payload.remoteRunId : tab.runId === payload.remoteRunId;
      });
      if (tabIndex < 0) return; // 找不到则静默忽略

      bundle.tabs[tabIndex] = { ...bundle.tabs[tabIndex], status: 'error', updatedAt: eventAt };

      cards[cardIndex] = {
        ...card,
        taskBundle: updateTaskBundleStats(bundle),
        updatedAt: Math.max(card.updatedAt, eventAt)
      };

      step.planTaskCards = cards;
      step.updatedAt = Math.max(step.updatedAt, eventAt);
      timeline.steps[stepIdx] = step;
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = timeline;

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    upsertTaskStart(payload: {
      sessionId: string;
      taskRunId: string;
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      planWorkflowId?: string;
      planDescription?: string;
      runType: 'run' | 'team';
      taskTitle?: string;
      taskSubtitle?: string;
      /** run 的 agent_id，main-agent 不参与 plan 归属 */
      agentId?: string;
      /** presentation.stream_to_main_chat：当作 main-agent，不归属子任务卡片 */
      streamToMainChat?: boolean;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.taskRunId) return;

      const isMainAgent = payload.agentId === 'main-agent';
      const streamToMainChat = !!payload.streamToMainChat;
      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const mappedStepId = store.runToStepMap()[payload.taskRunId];

      // 子 agent 事件：runId 包含 ":"（格式为 planId:selfRunId[:workflowRunId]），直接通过 planId 绑定到主 step 的 plan card
      const runIdColonIdx = payload.taskRunId.indexOf(':');
      if (runIdColonIdx > 0 && !isMainAgent && !streamToMainChat) {
        const taskRunParts = payload.taskRunId.split(':');
        const workflowRunId = taskRunParts.length >= 3 ? taskRunParts[2] : undefined;
        let planBindingKey = findPlanBindingByRunIdSuffix(
          payload.taskRunId,
          store.planBindingLookupMap(),
          store.stepToSessionMap(),
          payload.sessionId,
          timelines,
          workflowRunId,
          payload.stepId
        );
        if (!planBindingKey) {
          planBindingKey = store.runToPlanWorkflowMap()[payload.taskRunId];
        }
        if (!planBindingKey) return;

        const mappedPlanBinding = parsePlanBindingKey(planBindingKey);
        const ownerStepId = mappedPlanBinding.stepId || (planBindingKey ? store.planWorkflowToStepMap()[planBindingKey] : undefined);

        let timelineIndex = findTimelineIndexForChildRun(timelines, ownerStepId, workflowRunId);
        if (timelineIndex < 0) return;

        const timeline = cloneTimeline(timelines[timelineIndex]);
        const existingStep =
          (ownerStepId ? findExistingStep(timeline, { stepId: ownerStepId }) : null)
          ?? timeline.steps.find((s) => (s.planTaskCards ?? []).some((c) => c.planBindingKey === planBindingKey))
          ?? null;
        if (!existingStep) return;

        const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
        const step = ensureStep(timeline, {
          stepId: existingStep.stepId,
          stepName: existingStep.stepName,
          stepIndex: existingStep.stepIndex,
          eventAt: payload.createdAt
        });
        if (!step) return;

        const cardPlanWorkflowId =
          (existingStep.planTaskCards ?? []).find((c) => c.planBindingKey === planBindingKey)?.planWorkflowId
          || mappedPlanBinding.planWorkflowId;

        const updatedStep = upsertPlanTaskTab(step, {
          planBindingKey,
          planWorkflowId: cardPlanWorkflowId,
          planDescription: payload.planDescription,
          runId: payload.taskRunId,
          runType: payload.runType,
          title: payload.taskTitle,
          subtitle: payload.taskSubtitle,
          status: 'running',
          createdAt: eventAt,
          updatedAt: eventAt
        });

        const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
        if (stepIdx >= 0) {
          timeline.steps[stepIdx] = updatedStep;
        }
        applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
        timelines[timelineIndex] = sortTimelineSteps(timeline);

        patchState(store, {
          workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
          runToStepMap: {
            ...store.runToStepMap(),
            [payload.taskRunId]: updatedStep.stepId
          },
          runToPlanWorkflowMap: {
            ...store.runToPlanWorkflowMap(),
            [payload.taskRunId]: planBindingKey
          },
          stepToSessionMap: {
            ...store.stepToSessionMap(),
            [updatedStep.stepId]: payload.sessionId
          }
        });
        return;
      }

      // 主 workflow 事件：走常规逻辑
      // plan 归属查找：通过 planBindingLookupMap 统一查找
      // main-agent / stream_to_main_chat 不创建子任务 tab
      if (isMainAgent || streamToMainChat) return;

      let planBindingKey: string | undefined;
      if (!isMainAgent) {
        const resolvedStepId = payload.stepId || mappedStepId;
        const lookupKey = resolvedStepId && payload.planWorkflowId
          ? toPlanBindingKey(resolvedStepId, payload.planWorkflowId)
          : undefined;
        planBindingKey = lookupKey ? store.planBindingLookupMap()[lookupKey] : undefined;
        if (!planBindingKey) {
          planBindingKey = store.runToPlanWorkflowMap()[payload.taskRunId];
        }
      }

      const mappedPlanBinding = parsePlanBindingKey(planBindingKey);
      const resolvedPlanWorkflowId = payload.planWorkflowId || mappedPlanBinding.planWorkflowId;
      const planMappedStepId = planBindingKey ? store.planWorkflowToStepMap()[planBindingKey] : undefined;
      const resolvedStepId = payload.stepId || mappedStepId || planMappedStepId || mappedPlanBinding.stepId;

      let timelineIndex = resolvedStepId ? findTimelineIndexByStepId(timelines, resolvedStepId) : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const existingStep = (resolvedPlanWorkflowId
        ? findStepByPlanWorkflowId(
          timeline,
          resolvedPlanWorkflowId,
          payload.stepId || planMappedStepId || mappedPlanBinding.stepId
        )
        : null) ?? findExistingStep(timeline, {
        stepId: payload.stepId,
        fallbackStepId: mappedStepId,
        stepName: payload.stepName,
        stepIndex: payload.stepIndex
      });
      if (!existingStep) return;

      const step = ensureStep(timeline, {
        stepId: existingStep.stepId,
        stepName: resolveStepNameForTaskEvent(existingStep.stepName, payload.stepName),
        stepIndex: payload.stepIndex ?? existingStep.stepIndex,
        eventAt: payload.createdAt
      });
      if (!step) return;

      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);

      let updatedStep = upsertTaskTab(step, {
        runId: payload.taskRunId,
        runType: payload.runType,
        title: payload.taskTitle,
        subtitle: payload.taskSubtitle,
        status: 'running',
        createdAt: eventAt,
        updatedAt: eventAt
      });

      updatedStep = upsertPlanTaskTab(updatedStep, {
        planBindingKey,
        planWorkflowId: resolvedPlanWorkflowId,
        planDescription: payload.planDescription,
        runId: payload.taskRunId,
        runType: payload.runType,
        title: payload.taskTitle,
        subtitle: payload.taskSubtitle,
        status: 'running',
        createdAt: eventAt,
        updatedAt: eventAt
      });

      const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
      if (stepIdx >= 0) {
        timeline.steps[stepIdx] = updatedStep;
      }
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);
      const nextPlanBindingKey = toPlanBindingKey(updatedStep.stepId, resolvedPlanWorkflowId) ?? planBindingKey;

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        runToStepMap: {
          ...store.runToStepMap(),
          [payload.taskRunId]: updatedStep.stepId
        },
        runToPlanWorkflowMap: {
          ...store.runToPlanWorkflowMap(),
          ...(nextPlanBindingKey ? { [payload.taskRunId]: nextPlanBindingKey } : {})
        },
        planWorkflowToStepMap: {
          ...store.planWorkflowToStepMap(),
          ...(nextPlanBindingKey ? { [nextPlanBindingKey]: updatedStep.stepId } : {})
        },
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [updatedStep.stepId]: payload.sessionId
        }
      });
    },

    appendTaskContent(payload: {
      sessionId: string;
      taskRunId: string;
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      planWorkflowId?: string;
      planDescription?: string;
      runType: 'run' | 'team';
      taskTitle?: string;
      taskSubtitle?: string;
      content?: string;
      /** content 严格为空时写入的 reasoning 增量 */
      reasoningContent?: string;
      /** run 的 agent_id，main-agent 不参与 plan 归属 */
      agentId?: string;
      /** presentation.stream_to_main_chat：当作 main-agent，不归属子任务卡片 */
      streamToMainChat?: boolean;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.taskRunId || (!payload.content && !payload.reasoningContent)) return;

      const isMainAgent = payload.agentId === 'main-agent';
      // main-agent / stream_to_main_chat 不创建子任务 tab
      if (isMainAgent || payload.streamToMainChat) return;
      const contentDelta = payload.content || undefined;
      const reasoningDelta = !payload.content && payload.reasoningContent ? payload.reasoningContent : undefined;
      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const mappedStepId = store.runToStepMap()[payload.taskRunId];

      // 子 agent 事件：runId 包含 ":"，直接通过 planId 绑定到主 step 的 plan card
      const runIdColonIdx = payload.taskRunId.indexOf(':');
      if (runIdColonIdx > 0 && !isMainAgent) {
        const taskRunParts = payload.taskRunId.split(':');
        const workflowRunId = taskRunParts.length >= 3 ? taskRunParts[2] : undefined;
        let planBindingKey = findPlanBindingByRunIdSuffix(
          payload.taskRunId,
          store.planBindingLookupMap(),
          store.stepToSessionMap(),
          payload.sessionId,
          timelines,
          workflowRunId,
          payload.stepId
        );
        if (!planBindingKey) {
          planBindingKey = store.runToPlanWorkflowMap()[payload.taskRunId];
        }
        if (!planBindingKey) return;

        const mappedPlanBinding = parsePlanBindingKey(planBindingKey);
        const ownerStepId = mappedPlanBinding.stepId || mappedStepId || (planBindingKey ? store.planWorkflowToStepMap()[planBindingKey] : undefined);

        let timelineIndex = findTimelineIndexForChildRun(timelines, ownerStepId, workflowRunId);
        if (timelineIndex < 0) return;

        const timeline = cloneTimeline(timelines[timelineIndex]);
        const existingStep =
          (ownerStepId ? findExistingStep(timeline, { stepId: ownerStepId }) : null)
          ?? timeline.steps.find((s) => (s.planTaskCards ?? []).some((c) => c.planBindingKey === planBindingKey))
          ?? null;
        if (!existingStep) return;

        const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
        const step = ensureStep(timeline, {
          stepId: existingStep.stepId,
          stepName: existingStep.stepName,
          stepIndex: existingStep.stepIndex,
          eventAt: payload.createdAt
        });
        if (!step) return;

        const cardPlanWorkflowId =
          (existingStep.planTaskCards ?? []).find((c) => c.planBindingKey === planBindingKey)?.planWorkflowId
          || mappedPlanBinding.planWorkflowId;

        const updatedStep = upsertPlanTaskTab(step, {
          planBindingKey,
          planWorkflowId: cardPlanWorkflowId,
          planDescription: payload.planDescription,
          runId: payload.taskRunId,
          runType: payload.runType,
          title: payload.taskTitle,
          subtitle: payload.taskSubtitle,
          status: 'running',
          createdAt: eventAt,
          updatedAt: eventAt,
          contentDelta,
          reasoningDelta
        });

        const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
        if (stepIdx >= 0) {
          timeline.steps[stepIdx] = updatedStep;
        }
        applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
        timelines[timelineIndex] = sortTimelineSteps(timeline);

        patchState(store, {
          workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
          runToStepMap: {
            ...store.runToStepMap(),
            [payload.taskRunId]: updatedStep.stepId
          },
          runToPlanWorkflowMap: {
            ...store.runToPlanWorkflowMap(),
            [payload.taskRunId]: planBindingKey
          },
          stepToSessionMap: {
            ...store.stepToSessionMap(),
            [updatedStep.stepId]: payload.sessionId
          }
        });
        return;
      }

      // 主 workflow 事件：走常规逻辑
      let planBindingKey: string | undefined;
      if (!isMainAgent) {
        const resolvedStepId = payload.stepId || mappedStepId;
        const lookupKey = resolvedStepId && payload.planWorkflowId
          ? toPlanBindingKey(resolvedStepId, payload.planWorkflowId)
          : undefined;
        planBindingKey = lookupKey ? store.planBindingLookupMap()[lookupKey] : undefined;
        if (!planBindingKey) {
          planBindingKey = store.runToPlanWorkflowMap()[payload.taskRunId];
        }
      }

      const mappedPlanBinding = parsePlanBindingKey(planBindingKey);
      const resolvedPlanWorkflowId = payload.planWorkflowId || mappedPlanBinding.planWorkflowId;
      const planMappedStepId = planBindingKey ? store.planWorkflowToStepMap()[planBindingKey] : undefined;
      const resolvedStepId = payload.stepId || mappedStepId || planMappedStepId || mappedPlanBinding.stepId;

      let timelineIndex = resolvedStepId ? findTimelineIndexByStepId(timelines, resolvedStepId) : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const existingStep = (resolvedPlanWorkflowId
        ? findStepByPlanWorkflowId(
          timeline,
          resolvedPlanWorkflowId,
          payload.stepId || planMappedStepId || mappedPlanBinding.stepId
        )
        : null) ?? findExistingStep(timeline, {
        stepId: payload.stepId,
        fallbackStepId: mappedStepId,
        stepName: payload.stepName,
        stepIndex: payload.stepIndex
      });
      if (!existingStep) return;

      const step = ensureStep(timeline, {
        stepId: existingStep.stepId,
        stepName: resolveStepNameForTaskEvent(existingStep.stepName, payload.stepName),
        stepIndex: payload.stepIndex ?? existingStep.stepIndex,
        eventAt: payload.createdAt
      });
      if (!step) return;

      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);

      let updatedStep = upsertTaskTab(step, {
        runId: payload.taskRunId,
        runType: payload.runType,
        title: payload.taskTitle,
        subtitle: payload.taskSubtitle,
        status: 'running',
        createdAt: eventAt,
        updatedAt: eventAt,
        contentDelta,
        reasoningDelta
      });

      updatedStep = upsertPlanTaskTab(updatedStep, {
        planBindingKey,
        planWorkflowId: resolvedPlanWorkflowId,
        planDescription: payload.planDescription,
        runId: payload.taskRunId,
        runType: payload.runType,
        title: payload.taskTitle,
        subtitle: payload.taskSubtitle,
        status: 'running',
        createdAt: eventAt,
        updatedAt: eventAt,
        contentDelta,
        reasoningDelta
      });

      const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
      if (stepIdx >= 0) {
        timeline.steps[stepIdx] = updatedStep;
      }
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);
      const nextPlanBindingKey = toPlanBindingKey(updatedStep.stepId, resolvedPlanWorkflowId) ?? planBindingKey;

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        runToStepMap: {
          ...store.runToStepMap(),
          [payload.taskRunId]: updatedStep.stepId
        },
        runToPlanWorkflowMap: {
          ...store.runToPlanWorkflowMap(),
          ...(nextPlanBindingKey ? { [payload.taskRunId]: nextPlanBindingKey } : {})
        },
        planWorkflowToStepMap: {
          ...store.planWorkflowToStepMap(),
          ...(nextPlanBindingKey ? { [nextPlanBindingKey]: updatedStep.stepId } : {})
        },
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [updatedStep.stepId]: payload.sessionId
        }
      });
    },

    finalizeTask(payload: {
      sessionId: string;
      taskRunId: string;
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      planWorkflowId?: string;
      planDescription?: string;
      runType: 'run' | 'team';
      taskTitle?: string;
      taskSubtitle?: string;
      eventName: string;
      content?: string;
      /** run 的 agent_id，main-agent 不参与 plan 归属 */
      agentId?: string;
      /** presentation.stream_to_main_chat：当作 main-agent，不归属子任务卡片 */
      streamToMainChat?: boolean;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.taskRunId) return;

      const isMainAgent = payload.agentId === 'main-agent';
      const streamToMainChat = !!payload.streamToMainChat;
      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const mappedStepId = store.runToStepMap()[payload.taskRunId];

      // 子 agent 事件：runId 包含 ":"，直接通过 planId 绑定到主 step 的 plan card
      const runIdColonIdx = payload.taskRunId.indexOf(':');
      if (runIdColonIdx > 0 && !isMainAgent && !streamToMainChat) {
        const taskRunParts = payload.taskRunId.split(':');
        const workflowRunId = taskRunParts.length >= 3 ? taskRunParts[2] : undefined;
        let planBindingKey = findPlanBindingByRunIdSuffix(
          payload.taskRunId,
          store.planBindingLookupMap(),
          store.stepToSessionMap(),
          payload.sessionId,
          timelines,
          workflowRunId,
          payload.stepId
        );
        if (!planBindingKey) {
          planBindingKey = store.runToPlanWorkflowMap()[payload.taskRunId];
        }
        if (!planBindingKey) return;

        const mappedPlanBinding = parsePlanBindingKey(planBindingKey);
        const ownerStepId = mappedPlanBinding.stepId || mappedStepId || (planBindingKey ? store.planWorkflowToStepMap()[planBindingKey] : undefined);

        let timelineIndex = findTimelineIndexForChildRun(timelines, ownerStepId, workflowRunId);
        if (timelineIndex < 0) return;

        const timeline = cloneTimeline(timelines[timelineIndex]);
        const existingStep =
          (ownerStepId ? findExistingStep(timeline, { stepId: ownerStepId }) : null)
          ?? timeline.steps.find((s) => (s.planTaskCards ?? []).some((c) => c.planBindingKey === planBindingKey))
          ?? null;
        if (!existingStep) return;

        const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
        const status = mapTaskStatus(payload.eventName);
        const step = ensureStep(timeline, {
          stepId: existingStep.stepId,
          stepName: existingStep.stepName,
          stepIndex: existingStep.stepIndex,
          eventAt: payload.createdAt
        });
        if (!step) return;

        const cardPlanWorkflowId =
          (existingStep.planTaskCards ?? []).find((c) => c.planBindingKey === planBindingKey)?.planWorkflowId
          || mappedPlanBinding.planWorkflowId;

        const updatedStep = upsertPlanTaskTab(step, {
          planBindingKey,
          planWorkflowId: cardPlanWorkflowId,
          planDescription: payload.planDescription,
          runId: payload.taskRunId,
          runType: payload.runType,
          title: payload.taskTitle,
          subtitle: payload.taskSubtitle,
          status,
          createdAt: eventAt,
          updatedAt: eventAt,
          finalContent: payload.content
        });

        const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
        if (stepIdx >= 0) {
          timeline.steps[stepIdx] = updatedStep;
        }
        applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);

        // 子 agent 运行结束时，将该 planCard 上所有 running 的 subWorkflowSteps 自动置为终态
        if (status === 'completed' || status === 'error' || status === 'cancelled') {
          const cards = updatedStep.planTaskCards ?? [];
          for (const card of cards) {
            if (card.planBindingKey === planBindingKey && card.subWorkflowSteps?.length) {
              card.subWorkflowSteps = card.subWorkflowSteps.map(node =>
                node.status === 'running' ? { ...node, status: status === 'error' ? 'error' : 'completed' } : node
              );
            }
          }
        }

        timelines[timelineIndex] = sortTimelineSteps(timeline);

        patchState(store, {
          workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
          runToStepMap: {
            ...store.runToStepMap(),
            [payload.taskRunId]: updatedStep.stepId
          },
          runToPlanWorkflowMap: {
            ...store.runToPlanWorkflowMap(),
            [payload.taskRunId]: planBindingKey
          },
          stepToSessionMap: {
            ...store.stepToSessionMap(),
            [updatedStep.stepId]: payload.sessionId
          }
        });
        return;
      }

      if (streamToMainChat) return;

      // 主 workflow 事件：走常规逻辑
      let planBindingKey: string | undefined;
      if (!isMainAgent) {
        const resolvedStepId = payload.stepId || mappedStepId;
        const lookupKey = resolvedStepId && payload.planWorkflowId
          ? toPlanBindingKey(resolvedStepId, payload.planWorkflowId)
          : undefined;
        planBindingKey = lookupKey ? store.planBindingLookupMap()[lookupKey] : undefined;
        if (!planBindingKey) {
          planBindingKey = store.runToPlanWorkflowMap()[payload.taskRunId];
        }
      }

      const mappedPlanBinding = parsePlanBindingKey(planBindingKey);
      const resolvedPlanWorkflowId = payload.planWorkflowId || mappedPlanBinding.planWorkflowId;
      const planMappedStepId = planBindingKey ? store.planWorkflowToStepMap()[planBindingKey] : undefined;
      const resolvedStepId = payload.stepId || mappedStepId || planMappedStepId || mappedPlanBinding.stepId;

      let timelineIndex = resolvedStepId ? findTimelineIndexByStepId(timelines, resolvedStepId) : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const existingStep = (resolvedPlanWorkflowId
        ? findStepByPlanWorkflowId(
          timeline,
          resolvedPlanWorkflowId,
          payload.stepId || planMappedStepId || mappedPlanBinding.stepId
        )
        : null) ?? findExistingStep(timeline, {
        stepId: payload.stepId,
        fallbackStepId: mappedStepId,
        stepName: payload.stepName,
        stepIndex: payload.stepIndex
      });
      if (!existingStep) return;

      const step = ensureStep(timeline, {
        stepId: existingStep.stepId,
        stepName: resolveStepNameForTaskEvent(existingStep.stepName, payload.stepName),
        stepIndex: payload.stepIndex ?? existingStep.stepIndex,
        eventAt: payload.createdAt
      });
      if (!step) return;

      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
      const status = mapTaskStatus(payload.eventName);

      let updatedStep = upsertTaskTab(step, {
        runId: payload.taskRunId,
        runType: payload.runType,
        title: payload.taskTitle,
        subtitle: payload.taskSubtitle,
        status,
        createdAt: eventAt,
        updatedAt: eventAt,
        finalContent: payload.content
      });

      updatedStep = upsertPlanTaskTab(updatedStep, {
        planBindingKey,
        planWorkflowId: resolvedPlanWorkflowId,
        planDescription: payload.planDescription,
        runId: payload.taskRunId,
        runType: payload.runType,
        title: payload.taskTitle,
        subtitle: payload.taskSubtitle,
        status,
        createdAt: eventAt,
        updatedAt: eventAt,
        finalContent: payload.content
      });

      const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
      if (stepIdx >= 0) {
        timeline.steps[stepIdx] = updatedStep;
      }
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);
      const nextPlanBindingKey = toPlanBindingKey(updatedStep.stepId, resolvedPlanWorkflowId) ?? planBindingKey;

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        runToStepMap: {
          ...store.runToStepMap(),
          [payload.taskRunId]: updatedStep.stepId
        },
        runToPlanWorkflowMap: {
          ...store.runToPlanWorkflowMap(),
          ...(nextPlanBindingKey ? { [payload.taskRunId]: nextPlanBindingKey } : {})
        },
        planWorkflowToStepMap: {
          ...store.planWorkflowToStepMap(),
          ...(nextPlanBindingKey ? { [nextPlanBindingKey]: updatedStep.stepId } : {})
        },
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [updatedStep.stepId]: payload.sessionId
        }
      });
    },

    upsertToolCallStart(payload: {
      sessionId: string;
      taskRunId: string;
      toolCallId: string;
      toolName?: string;
      toolArgs?: unknown;
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.taskRunId || !payload.toolCallId) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const mappedStepId = store.runToStepMap()[payload.taskRunId];

      // 子 agent 事件：runId 包含 ":"，通过 planId 后缀匹配找到 owner step
      if (payload.taskRunId.includes(':') && !mappedStepId) {
        const taskRunParts = payload.taskRunId.split(':');
        const workflowRunId = taskRunParts.length >= 3 ? taskRunParts[2] : undefined;
        const planBindingKey = findPlanBindingByRunIdSuffix(
          payload.taskRunId,
          store.planBindingLookupMap(),
          store.stepToSessionMap(),
          payload.sessionId,
          timelines,
          workflowRunId,
          payload.stepId
        ) ?? store.runToPlanWorkflowMap()[payload.taskRunId];
        if (!planBindingKey) return;
        const ownerStepId = parsePlanBindingKey(planBindingKey).stepId
          || (store.planWorkflowToStepMap()[planBindingKey]);

        let timelineIndex = findTimelineIndexForChildRun(timelines, ownerStepId, workflowRunId);
        if (timelineIndex < 0) return;

        const timeline = cloneTimeline(timelines[timelineIndex]);
        const existingStep =
          (ownerStepId ? findExistingStep(timeline, { stepId: ownerStepId }) : null)
          ?? timeline.steps.find((s) => (s.planTaskCards ?? []).some((c) => c.planBindingKey === planBindingKey))
          ?? null;
        if (!existingStep) return;

        const step = ensureStep(timeline, {
          stepId: existingStep.stepId,
          stepName: existingStep.stepName,
          stepIndex: existingStep.stepIndex,
          eventAt: payload.createdAt
        });
        if (!step) return;

        const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
        let updatedStep = upsertStepToolCall(step, {
          toolCallId: payload.toolCallId,
          taskRunId: payload.taskRunId,
          toolName: payload.toolName,
          toolArgs: payload.toolArgs,
          status: 'running',
          createdAt: eventAt,
          updatedAt: eventAt
        });
        updatedStep = mutateTaskTabOnStep(updatedStep, payload.taskRunId, planBindingKey, (segments) =>
          appendTaskTabToolCall(segments, payload.toolCallId)
        );

        const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
        if (stepIdx >= 0) {
          timeline.steps[stepIdx] = updatedStep;
        }
        applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
        timelines[timelineIndex] = sortTimelineSteps(timeline);

        patchState(store, {
          workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
          runToStepMap: {
            ...store.runToStepMap(),
            [payload.taskRunId]: updatedStep.stepId
          },
          stepToSessionMap: {
            ...store.stepToSessionMap(),
            [updatedStep.stepId]: payload.sessionId
          }
        });
        return;
      }

      // 主 workflow 事件或已有映射的子 agent 事件
      let timelineIndex = mappedStepId ? findTimelineIndexByStepId(timelines, mappedStepId) : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const existingStep = findExistingStep(timeline, {
        stepId: payload.stepId,
        fallbackStepId: mappedStepId,
        stepName: payload.stepName ?? 'execute_plan',
        stepIndex: payload.stepIndex
      });
      if (!existingStep) {
        // main-agent toolCall（taskRunId 不含 ':'）在 execute_plan step 建立前暂存
        if (!payload.taskRunId.includes(':')) {
          const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
          const pending: WorkflowToolCallItem = {
            toolCallId: payload.toolCallId,
            taskRunId: payload.taskRunId,
            toolName: payload.toolName?.trim() || '',
            toolArgs: normalizeToolText(payload.toolArgs),
            metricsDuration: '',
            result: '',
            status: 'running',
            createdAt: eventAt,
            updatedAt: eventAt
          };
          const existingPending = timeline.pendingMainAgentToolCalls ?? [];
          const pendingIdx = existingPending.findIndex((t) => t.toolCallId === pending.toolCallId);
          timeline.pendingMainAgentToolCalls = pendingIdx >= 0
            ? [...existingPending.slice(0, pendingIdx), pending, ...existingPending.slice(pendingIdx + 1)]
            : [...existingPending, pending];
          // task_execute_tool: 同时存入 pendingPlanToolCalls 按 planId 分组
          const rawArgs = toRecord(payload.toolArgs);
          const planIdRaw = readObjectValue(rawArgs, 'step_id', 'stepId');
          const planId = typeof planIdRaw === 'string' && planIdRaw.trim() ? planIdRaw.trim() : null;
          if (pending.toolName === 'task_execute_tool' && planId) {
            const planPendingMap = { ...(timeline.pendingPlanToolCalls ?? {}) };
            const planPending = planPendingMap[planId] ?? [];
            const pi = planPending.findIndex((t) => t.toolCallId === pending.toolCallId);
            planPendingMap[planId] = pi >= 0
              ? [...planPending.slice(0, pi), pending, ...planPending.slice(pi + 1)]
              : [...planPending, pending];
            timeline.pendingPlanToolCalls = planPendingMap;
          }
          applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
          timelines[timelineIndex] = timeline;
          patchState(store, { workflowBySession: updateRecord(store.workflowBySession(), key, timelines) });
        }
        return;
      }

      const step = ensureStep(timeline, {
        stepId: existingStep.stepId,
        stepName: resolveStepNameForTaskEvent(existingStep.stepName, payload.stepName),
        stepIndex: payload.stepIndex ?? existingStep.stepIndex,
        eventAt: payload.createdAt
      });
      if (!step) return;

      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
      let updatedStep = upsertStepToolCall(step, {
        toolCallId: payload.toolCallId,
        taskRunId: payload.taskRunId,
        toolName: payload.toolName,
        toolArgs: payload.toolArgs,
        status: 'running',
        createdAt: eventAt,
        updatedAt: eventAt
      });
      if (payload.taskRunId.includes(':')) {
        const planBindingKey = store.runToPlanWorkflowMap()[payload.taskRunId];
        updatedStep = mutateTaskTabOnStep(updatedStep, payload.taskRunId, planBindingKey, (segments) =>
          appendTaskTabToolCall(segments, payload.toolCallId)
        );
      }

      const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
      if (stepIdx >= 0) {
        timeline.steps[stepIdx] = updatedStep;
      }
      // task_execute_tool: 归属到对应 plan 卡片（upsertToolCallStart 路径）
      if ((payload.toolName ?? '').trim() === 'task_execute_tool') {
        const rawArgs = toRecord(payload.toolArgs);
        const planIdRaw = readObjectValue(rawArgs, 'step_id', 'stepId');
        const planId = typeof planIdRaw === 'string' && planIdRaw.trim() ? planIdRaw.trim() : null;
        if (planId) {
          const tc: WorkflowToolCallItem = {
            toolCallId: payload.toolCallId,
            taskRunId: payload.taskRunId,
            toolName: payload.toolName?.trim() || '',
            toolArgs: normalizeToolText(payload.toolArgs),
            metricsDuration: '',
            result: '',
            status: 'running',
            createdAt: eventAt,
            updatedAt: eventAt
          };
          const hit = upsertPlanCardToolCall(timeline, planId, tc);
          if (!hit) {
            const planPendingMap = { ...(timeline.pendingPlanToolCalls ?? {}) };
            const pp = planPendingMap[planId] ?? [];
            const pi = pp.findIndex((t) => t.toolCallId === tc.toolCallId);
            planPendingMap[planId] = pi >= 0
              ? [...pp.slice(0, pi), tc, ...pp.slice(pi + 1)]
              : [...pp, tc];
            timeline.pendingPlanToolCalls = planPendingMap;
          }
        }
      }
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [updatedStep.stepId]: payload.sessionId
        }
      });
    },

    finalizeToolCall(payload: {
      sessionId: string;
      taskRunId: string;
      toolCallId: string;
      toolName?: string;
      toolArgs?: unknown;
      metricsDuration?: unknown;
      result?: unknown;
      images?: { id: string; content?: string; mimeType: string; url?: string; filepath?: string; source?: 'workspace' | 'url'; altText?: string }[];
      stepId?: string;
      stepName?: string;
      stepIndex?: unknown;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.taskRunId || !payload.toolCallId) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const mappedStepId = store.runToStepMap()[payload.taskRunId];

      // 子 agent 事件：runId 包含 ":"，通过 planId 后缀匹配找到 owner step
      if (payload.taskRunId.includes(':') && !mappedStepId) {
        const taskRunParts = payload.taskRunId.split(':');
        const workflowRunId = taskRunParts.length >= 3 ? taskRunParts[2] : undefined;
        const planBindingKey = findPlanBindingByRunIdSuffix(
          payload.taskRunId,
          store.planBindingLookupMap(),
          store.stepToSessionMap(),
          payload.sessionId,
          timelines,
          workflowRunId,
          payload.stepId
        ) ?? store.runToPlanWorkflowMap()[payload.taskRunId];
        if (!planBindingKey) return;
        const ownerStepId = parsePlanBindingKey(planBindingKey).stepId
          || (store.planWorkflowToStepMap()[planBindingKey]);

        let timelineIndex = findTimelineIndexForChildRun(timelines, ownerStepId, workflowRunId);
        if (timelineIndex < 0) return;

        const timeline = cloneTimeline(timelines[timelineIndex]);
        const existingStep =
          (ownerStepId ? findExistingStep(timeline, { stepId: ownerStepId }) : null)
          ?? timeline.steps.find((s) => (s.planTaskCards ?? []).some((c) => c.planBindingKey === planBindingKey))
          ?? null;
        if (!existingStep) return;

        const step = ensureStep(timeline, {
          stepId: existingStep.stepId,
          stepName: existingStep.stepName,
          stepIndex: existingStep.stepIndex,
          eventAt: payload.createdAt
        });
        if (!step) return;

        const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
        const updatedStep = upsertStepToolCall(step, {
          toolCallId: payload.toolCallId,
          taskRunId: payload.taskRunId,
          toolName: payload.toolName,
          toolArgs: payload.toolArgs,
          metricsDuration: payload.metricsDuration,
          result: payload.result,
          images: payload.images,
          status: 'completed',
          createdAt: eventAt,
          updatedAt: eventAt
        });

        const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
        if (stepIdx >= 0) {
          timeline.steps[stepIdx] = updatedStep;
        }
        applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
        timelines[timelineIndex] = sortTimelineSteps(timeline);

        patchState(store, {
          workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
          runToStepMap: {
            ...store.runToStepMap(),
            [payload.taskRunId]: updatedStep.stepId
          },
          stepToSessionMap: {
            ...store.stepToSessionMap(),
            [updatedStep.stepId]: payload.sessionId
          }
        });
        return;
      }

      // 主 workflow 事件或已有映射的子 agent 事件
      let timelineIndex = mappedStepId ? findTimelineIndexByStepId(timelines, mappedStepId) : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const existingStep = findExistingStep(timeline, {
        stepId: payload.stepId,
        fallbackStepId: mappedStepId,
        stepName: payload.stepName ?? 'execute_plan',
        stepIndex: payload.stepIndex
      });
      if (!existingStep) {
        // main-agent toolCall（taskRunId 不含 ':'）在 execute_plan step 建立前暂存（completed 状态更新 pending）
        if (!payload.taskRunId.includes(':')) {
          const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
          const existingPending = timeline.pendingMainAgentToolCalls ?? [];
          const pendingIdx = existingPending.findIndex((t) => t.toolCallId === payload.toolCallId);
          const base: WorkflowToolCallItem = pendingIdx >= 0
            ? existingPending[pendingIdx]
            : {
              toolCallId: payload.toolCallId,
              taskRunId: payload.taskRunId,
              toolName: payload.toolName?.trim() || '',
              toolArgs: normalizeToolText(payload.toolArgs),
              metricsDuration: '',
              result: '',
              status: 'completed',
              createdAt: eventAt,
              updatedAt: eventAt
            };
          const updated: WorkflowToolCallItem = {
            ...base,
            toolName: payload.toolName?.trim() || base.toolName,
            toolArgs: normalizeToolText(payload.toolArgs ?? base.toolArgs),
            metricsDuration: normalizeToolText(payload.metricsDuration),
            result: normalizeToolText(payload.result),
            status: 'completed',
            updatedAt: eventAt
          };
          timeline.pendingMainAgentToolCalls = pendingIdx >= 0
            ? [...existingPending.slice(0, pendingIdx), updated, ...existingPending.slice(pendingIdx + 1)]
            : [...existingPending, updated];
          applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
          timelines[timelineIndex] = timeline;
          patchState(store, { workflowBySession: updateRecord(store.workflowBySession(), key, timelines) });
        }
        return;
      }

      const step = ensureStep(timeline, {
        stepId: existingStep.stepId,
        stepName: resolveStepNameForTaskEvent(existingStep.stepName, payload.stepName),
        stepIndex: payload.stepIndex ?? existingStep.stepIndex,
        eventAt: payload.createdAt
      });
      if (!step) return;

      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
      const updatedStep = upsertStepToolCall(step, {
        toolCallId: payload.toolCallId,
        taskRunId: payload.taskRunId,
        toolName: payload.toolName,
        toolArgs: payload.toolArgs,
        metricsDuration: payload.metricsDuration,
        result: payload.result,
        images: payload.images,
        status: 'completed',
        createdAt: eventAt,
        updatedAt: eventAt
      });

      const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
      if (stepIdx >= 0) {
        timeline.steps[stepIdx] = updatedStep;
      }
      // task_execute_tool: 归属到对应 plan 卡片（finalizeToolCall 路径）
      if ((payload.toolName ?? '').trim() === 'task_execute_tool') {
        const rawArgs = toRecord(payload.toolArgs);
        const planIdRaw = readObjectValue(rawArgs, 'step_id', 'stepId');
        const planId = typeof planIdRaw === 'string' && planIdRaw.trim() ? planIdRaw.trim() : null;
        if (planId) {
          const tc: WorkflowToolCallItem = {
            toolCallId: payload.toolCallId,
            taskRunId: payload.taskRunId,
            toolName: payload.toolName?.trim() || '',
            toolArgs: normalizeToolText(payload.toolArgs),
            metricsDuration: normalizeToolText(payload.metricsDuration),
            result: normalizeToolText(payload.result),
            status: 'completed',
            createdAt: eventAt,
            updatedAt: eventAt
          };
          const hit = upsertPlanCardToolCall(timeline, planId, tc);
          if (!hit) {
            const planPendingMap = { ...(timeline.pendingPlanToolCalls ?? {}) };
            const pp = planPendingMap[planId] ?? [];
            const pi = pp.findIndex((t) => t.toolCallId === tc.toolCallId);
            planPendingMap[planId] = pi >= 0
              ? [...pp.slice(0, pi), tc, ...pp.slice(pi + 1)]
              : [...pp, tc];
            timeline.pendingPlanToolCalls = planPendingMap;
          }
        }
      }
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [updatedStep.stepId]: payload.sessionId
        }
      });
    },

    finalizeWorkflow(payload: {
      sessionId: string;
      runId?: string;
      status: WorkflowStatus;
      content?: string;
      createdAt?: unknown;
      stepResults?: Array<Record<string, unknown>>;
    }): void {
      if (!payload.sessionId) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);

      let timelineIndex =
        payload.runId && payload.runId.trim() !== ''
          ? timelines.findIndex((timeline) => timeline.runId === payload.runId)
          : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);

      const finalizedTimeline = finalizeTimelineForTerminalStatus(timeline, payload.status, eventAt);
      applyTimelineUpdatedAtFromLatestEvent(finalizedTimeline, payload.createdAt);
      applyWorkflowTerminalContent(finalizedTimeline, payload.status, payload.content);
      const metrics = extractRunMetricsFromStepResultsForTokenCost(payload.stepResults);
      if (metrics) {
        finalizedTimeline.runMetrics = metrics;
      }

      timelines[timelineIndex] = sortTimelineSteps(finalizedTimeline);

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /**
     * 由 StepCompleted(step_name==="calculate_token_cost") 触发，
     * 将 content 解析为 WorkflowRunMetrics 写入当前 timeline。
     */
    recordRunMetrics(payload: {
      sessionId: string;
      runId?: string;
      content: unknown;
    }): void {
      if (!payload.sessionId) return;
      const metrics = extractRunMetricsFromCalculateToken(payload.content);
      if (!metrics) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);

      let timelineIndex =
        payload.runId && payload.runId.trim() !== ''
          ? timelines.findIndex((timeline) => timeline.runId === payload.runId)
          : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const newTimelines = [...timelines];
      newTimelines[timelineIndex] = { ...timelines[timelineIndex], runMetrics: metrics };

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, newTimelines)
      });
    },

    /**
     * 将 file_download 事件的文件列表附加到指定 session 的 execute_plan 步骤上。
     * 如果找不到 execute_plan 步骤，则附加到最后一个 running/最新的 timeline 的最后一个步骤。
     */
    attachDownloadFiles(payload: {
      sessionId: string;
      runId?: string;
      stepId?: string;
      files: WorkflowDownloadFile[];
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.files.length) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);

      let timelineIndex =
        payload.runId && payload.runId.trim() !== ''
          ? timelines.findIndex((t) => t.runId === payload.runId)
          : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0 && timelines.length > 0) {
        timelineIndex = timelines.length - 1;
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);

      // 优先找 execute_plan 步骤，其次用 stepId 匹配，最后用最后一个步骤
      let targetStep: WorkflowStepViewModel | undefined;
      if (payload.stepId) {
        targetStep = timeline.steps.find((s) => s.stepId === payload.stepId);
      }
      if (!targetStep) {
        targetStep = timeline.steps.find((s) => s.stepName === 'execute_plan' || s.stepName === 'loop_execute');
      }
      if (!targetStep && timeline.steps.length > 0) {
        targetStep = timeline.steps[timeline.steps.length - 1];
      }
      if (!targetStep) return;

      const existing = targetStep.downloadFiles ?? [];
      // 去重：按 url 判断
      const existingUrls = new Set(existing.map((f) => f.url));
      const newFiles = payload.files.filter((f) => !existingUrls.has(f.url));
      if (newFiles.length === 0) return;

      targetStep.downloadFiles = [...existing, ...newFiles];
      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);

      timelines[timelineIndex] = sortTimelineSteps(timeline);
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    handleCheckpointCreated(payload: {
      sessionId: string;
      runId: string;
      checkpointKey: string;
      createdAt: number;
      messageIndex: number;
      continueFrom: number;
      status: string;
      sourceAgentRunId?: string;
      stepId?: string;
    }): void {
      if (!payload.sessionId || !payload.runId || !payload.checkpointKey) return;
      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const timelineIndex = timelines.findIndex((t) => t.runId === payload.runId);
      if (timelineIndex < 0) return;
      const timeline = cloneTimeline(timelines[timelineIndex]);

      // 去重：同一 checkpoint_key 仅创建一次
      const existing = timeline.checkpointItems ?? [];
      if (existing.some((item) => item.checkpointKey === payload.checkpointKey)) return;

      const checkpointItem: WorkflowCheckpointItem = {
        checkpointKey: payload.checkpointKey,
        index: existing.length + 1,
        createdAt: payload.createdAt,
        messageIndex: payload.messageIndex,
        continueFrom: payload.continueFrom,
        status: payload.status,
        sourceAgentRunId: payload.sourceAgentRunId,
        stepId: payload.stepId,
      };
      timeline.checkpointItems = [...existing, checkpointItem];
      timeline.mainAgentReplySegments = appendCheckpointToSegments(
        timeline.mainAgentReplySegments ?? [],
        payload.checkpointKey
      );
      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);

      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
      });
    },

    setTimelineHitl(sessionId: string, hitlState: WorkflowHitlState | null, createdAt?: unknown): void {
      if (!sessionId || !hitlState) return;
      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const timelineIndex = findLatestRunningTimelineIndex(timelines);
      if (timelineIndex < 0) return;
      const timeline = cloneTimeline(timelines[timelineIndex]);

      // externalExecution 模式：无 requirements，直接创建 HITL 提示卡片
      if (hitlState.externalExecution) {
        const hasExecutePlan = timeline.steps.some((s) => s.stepName === 'execute_plan' || s.stepName === 'loop_execute');
        const hasPlanStep = timeline.steps.some((s) => s.stepName === 'flatten_plan');
        let placement: import('@domain/workflow').WorkflowHitlPlacement;
        if (hasExecutePlan) {
          placement = 'in_execute_plan';
        } else if (!hasPlanStep) {
          placement = 'before_steps';
        } else {
          placement = 'after_steps';
        }
        const hitlItemId = buildStableHitlItemId({
          remoteHitlId: hitlState.remoteHitlId,
          fallbackKey: `${hitlState.sessionId}-${hitlState.runId}-external`,
        });
        if ((timeline.hitlItems ?? []).some((item) => item.id === hitlItemId)) {
          return;
        }
        const hitlItem: import('@domain/workflow').WorkflowHitlItem = {
          id: hitlItemId,
          placement,
          ...(createdAt != null ? { createdAt: normalizeUnix(createdAt) } : {}),
          state: hitlState,
        };
        timeline.hitlItems = [...(timeline.hitlItems ?? []), hitlItem];
        timeline.mainAgentReplySegments = appendHitlToSegments(
          timeline.mainAgentReplySegments ?? [],
          hitlItem.id
        );
        timelines[timelineIndex] = timeline;
        patchState(store, {
          workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
        });
        return;
      }

      // 收集已有 executorId / remoteHitlId，用于去重（仅创建，不覆盖）
      const existingExecutorIds = new Set<string>();
      const existingRemoteHitlIds = new Set<string>();
      const existingHitlItemIds = new Set<string>();
      for (const item of timeline.hitlItems ?? []) {
        existingHitlItemIds.add(item.id);
        if (item.state.remoteHitlId) existingRemoteHitlIds.add(item.state.remoteHitlId);
        for (const req of item.state.requirements) {
          if (req.executorId) existingExecutorIds.add(req.executorId);
        }
      }

      // 远程 HITL：同 remoteHitlId 已存在则跳过（避免与 replay 历史条目交叉重复创建）
      if (hitlState.remoteHitlId && existingRemoteHitlIds.has(hitlState.remoteHitlId)) {
        return;
      }

      // 过滤掉已存在的 requirements
      const newRequirements = hitlState.requirements.filter(
        (r) => !r.executorId || !existingExecutorIds.has(r.executorId)
      );
      if (newRequirements.length === 0) return;

      // 根据当前 steps 状态决定 HITL 的插入位置
      const hasExecutePlan = timeline.steps.some((s) => s.stepName === 'execute_plan' || s.stepName === 'loop_execute');
      const hasPlanStep = timeline.steps.some((s) => s.stepName === 'flatten_plan');
      let placement: import('@domain/workflow').WorkflowHitlPlacement;
      if (hasExecutePlan) {
        placement = 'in_execute_plan';
      } else if (!hasPlanStep) {
        placement = 'before_steps';
      } else {
        placement = 'after_steps';
      }

      const hitlItemId = buildStableHitlItemId({
        remoteHitlId: hitlState.remoteHitlId,
        executorIds: newRequirements.map((r) => r.executorId),
        fallbackKey: `${hitlState.sessionId}-${hitlState.runId}-${(timeline.hitlItems ?? []).length}`,
      });
      if (existingHitlItemIds.has(hitlItemId)) {
        return;
      }

      const hitlItem: import('@domain/workflow').WorkflowHitlItem = {
        id: hitlItemId,
        placement,
        ...(createdAt != null ? { createdAt: normalizeUnix(createdAt) } : {}),
        state: { ...hitlState, requirements: newRequirements },
      };
      timeline.hitlItems = [...(timeline.hitlItems ?? []), hitlItem];
      timeline.mainAgentReplySegments = appendHitlToSegments(
        timeline.mainAgentReplySegments ?? [],
        hitlItem.id
      );
      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /** 更新已存在的 HITL 条目（如标记为已提交） */
    updateTimelineHitlItem(sessionId: string, hitlId: string, updatedState: WorkflowHitlState): void {
      if (!sessionId || !hitlId) return;
      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const timelineIndex = findLatestRunningTimelineIndex(timelines);
      if (timelineIndex < 0) return;
      const timeline = cloneTimeline(timelines[timelineIndex]);
      const items = timeline.hitlItems ?? [];
      const idx = items.findIndex((item) => item.id === hitlId);
      if (idx < 0) return;
      timeline.hitlItems = [
        ...items.slice(0, idx),
        { ...items[idx], state: updatedState },
        ...items.slice(idx + 1),
      ];
      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /**
     * 处理 UserResponseRecorded 事件：根据 user_responses 中每个 item 的 id
     * 匹配已有 HITL 组件中的 executorId，将其更新为已回答状态（简化的问题+答案形式）
     */
    applyUserResponseRecorded(sessionId: string, userResponses: Record<string, unknown>[]): void {
      if (!sessionId || !userResponses.length) return;
      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const timelineIndex = findLatestRunningTimelineIndex(timelines);
      if (timelineIndex < 0) return;
      const timeline = cloneTimeline(timelines[timelineIndex]);
      const hitlItems = [...(timeline.hitlItems ?? [])];

      let changed = false;

      for (const resp of userResponses) {
        const respId = String(resp['id'] ?? '');
        if (!respId) continue;

        // 解析 user_selections（选择题回显）
        const rawSelections = (resp['user_selections'] ?? resp['userSelections']) as Record<string, unknown>[] | undefined;
        const feedbackSchemas: WorkflowHitlFeedbackSchema[] = Array.isArray(rawSelections)
          ? rawSelections.map((sel) => ({
              question: String(sel['question'] ?? ''),
              header: '',
              multiSelect: false,
              selectedOptions: Array.isArray(sel['selected_options'] ?? sel['selectedOptions'])
                ? (sel['selected_options'] ?? sel['selectedOptions']) as string[]
                : null,
              allowFreeText: false,
              options: [], // 仅回显，无完整选项列表
            }))
          : [];

        // 解析 user_inputs（填空题回显）
        const rawInputs = (resp['user_inputs'] ?? resp['userInputs']) as Record<string, unknown>[] | undefined;
        const inputSchemas: WorkflowHitlInputSchema[] = Array.isArray(rawInputs)
          ? rawInputs.map((inp) => ({
              name: String(inp['fieldName'] ?? inp['field_name'] ?? inp['name'] ?? ''),
              fieldType: 'str',
              description: '',
              value: inp['value'] != null ? String(inp['value']) : null,
            }))
          : [];

        // 在所有 hitlItems 中查找包含该 executorId 的 requirement 并替换
        for (let i = 0; i < hitlItems.length; i++) {
          const item = hitlItems[i];
          const reqIdx = item.state.requirements.findIndex((r) => r.executorId === respId);
          if (reqIdx < 0) continue;

          // 从旧 requirement 继承 sourceToolName（UserResponseRecorded 无 tools 信息）
          const oldReq = item.state.requirements[reqIdx];
          const oldFbMap = new Map<string, string>();
          for (const fb of oldReq.feedbackSchemas) {
            if (fb.sourceToolName) oldFbMap.set(fb.question, fb.sourceToolName);
          }
          const oldInMap = new Map<string, string>();
          for (const inp of oldReq.inputSchemas) {
            if (inp.sourceToolName) oldInMap.set(inp.name, inp.sourceToolName);
          }
          const preservedConfirmations = oldReq.confirmationRequests;

          // 替换该 requirement 为已回答状态
          const updatedReq: WorkflowHitlRequirement = {
            ...oldReq,
            answered: true,
            feedbackSchemas: feedbackSchemas.map((fb) => ({
              ...fb,
              sourceToolName: oldFbMap.get(fb.question) || fb.sourceToolName,
            })),
            inputSchemas: inputSchemas.map((inp) => ({
              ...inp,
              sourceToolName: oldInMap.get(inp.name) || inp.sourceToolName,
            })),
            confirmationRequests: preservedConfirmations,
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
          changed = true;
          break; // 一个 respId 只会匹配一个 hitlItem
        }
      }

      if (!changed) return;
      timeline.hitlItems = hitlItems;
      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /**
     * 处理 RemoteAgentHITLResumed 事件：根据 hitl_id 匹配已有 HITL 组件，
     * 更新为已回答状态（简化的问题+答案回显形式）
     */
    applyRemoteHitlResumed(sessionId: string, hitlId: string, rawEvent: Record<string, unknown>): void {
      if (!sessionId || !hitlId) return;
      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const timelineIndex = findLatestRunningTimelineIndex(timelines);
      if (timelineIndex < 0) return;
      const timeline = cloneTimeline(timelines[timelineIndex]);
      const hitlItems = [...(timeline.hitlItems ?? [])];

      // 解析 user_selections（选择题回显）
      const rawSelections = (rawEvent['user_selections'] ?? rawEvent['userSelections']) as Record<string, unknown>[] | undefined;
      const feedbackSchemas: WorkflowHitlFeedbackSchema[] = Array.isArray(rawSelections)
        ? rawSelections.map((sel) => ({
            question: String(sel['question'] ?? ''),
            header: String(sel['header'] ?? ''),
            multiSelect: !!(sel['multi_select'] ?? sel['multiSelect']),
            selectedOptions: Array.isArray(sel['selected_options'] ?? sel['selectedOptions'])
              ? (sel['selected_options'] ?? sel['selectedOptions']) as string[]
              : null,
            allowFreeText: false,
            options: [], // 仅回显，无需完整选项
          }))
        : [];

      // 解析 user_inputs（填空题回显）
      const rawInputs = (rawEvent['user_inputs'] ?? rawEvent['userInputs']) as Record<string, unknown>[] | undefined;
      const inputSchemas: WorkflowHitlInputSchema[] = Array.isArray(rawInputs)
        ? rawInputs.map((inp) => ({
            name: String(inp['fieldName'] ?? inp['field_name'] ?? inp['name'] ?? ''),
            fieldType: 'str',
            description: String(inp['description'] ?? ''),
            value: inp['value'] != null ? String(inp['value']) : null,
          }))
        : [];

      let changed = false;
      /** external HITL 删除时记录其 id，用于同步清理 segment 引用 */
      let removedExternalHitlId = '';

      // 查找匹配的 HITL item：优先通过 remoteHitlId 匹配，其次通过 requirement 的 executorId
      for (let i = 0; i < hitlItems.length; i++) {
        const item = hitlItems[i];

        // externalExecution 类型通过 remoteHitlId 匹配（requirements 为空）
        if (item.state.remoteHitlId === hitlId && item.state.externalExecution) {
          removedExternalHitlId = item.id;
          hitlItems.splice(i, 1);
          changed = true;
          break;
        }

        const reqIdx = item.state.requirements.findIndex((r) => r.executorId === hitlId);
        if (reqIdx < 0) continue;

        // 从旧 requirement 继承 sourceToolName（Resumed 无 tools 信息）
        const oldReq = item.state.requirements[reqIdx];
        const oldFbMap = new Map<string, string>();
        for (const fb of oldReq.feedbackSchemas) {
          if (fb.sourceToolName) oldFbMap.set(fb.question, fb.sourceToolName);
        }
        const oldInMap = new Map<string, string>();
        for (const inp of oldReq.inputSchemas) {
          if (inp.sourceToolName) oldInMap.set(inp.name, inp.sourceToolName);
        }
        // 保留旧 requirement 的 confirmationRequests，并用 Resumed 中的答案更新
        const rawConfirmations = (rawEvent['confirmations']) as Record<string, unknown>[] | undefined;
        const confirmationAnswerMap = new Map<string, { confirmed: boolean; note: string | null }>();
        if (Array.isArray(rawConfirmations)) {
          for (const c of rawConfirmations as Record<string, unknown>[]) {
            const cid = String(c['id'] ?? '');
            if (cid) {
              confirmationAnswerMap.set(cid, {
                confirmed: c['confirmed'] === true,
                note: c['note'] != null ? String(c['note']) : null,
              });
            }
          }
        }
        const updatedConfirmations = (oldReq.confirmationRequests ?? []).map((c) => {
          const ans = confirmationAnswerMap.get(c.id);
          if (!ans) return c;
          return { ...c, confirmed: ans.confirmed, rejectNote: ans.note ?? '' };
        });

        // output_reviews：按 id 匹配更新 approved
        const rawOutputReviews = (rawEvent['output_reviews']) as Record<string, unknown>[] | undefined;
        const outputReviewAnswerMap = new Map<string, boolean>();
        if (Array.isArray(rawOutputReviews)) {
          for (const r of rawOutputReviews as Record<string, unknown>[]) {
            const rid = String(r['id'] ?? '');
            if (rid) outputReviewAnswerMap.set(rid, r['approved'] === true);
          }
        }
        const updatedOutputReviews = (oldReq.outputReviewRequests ?? []).map((r) => {
          const approved = outputReviewAnswerMap.get(r.id);
          if (approved === undefined) return r;
          return { ...r, approved };
        });

        const updatedReq: WorkflowHitlRequirement = {
          ...oldReq,
          answered: true,
          feedbackSchemas: feedbackSchemas.map((fb) => ({
            ...fb,
            sourceToolName: oldFbMap.get(fb.question) || fb.sourceToolName,
          })),
          inputSchemas: inputSchemas.map((inp) => ({
            ...inp,
            sourceToolName: oldInMap.get(inp.name) || inp.sourceToolName,
          })),
          confirmationRequests: updatedConfirmations.length > 0 ? updatedConfirmations : undefined,
          outputReviewRequests: updatedOutputReviews.length > 0 ? updatedOutputReviews : undefined,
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
        changed = true;
        break;
      }

      if (!changed) return;
      timeline.hitlItems = hitlItems;
      // external HITL 完成删除时，同步移除 segment 流中对应的 hitl 引用片段
      if (removedExternalHitlId) {
        timeline.mainAgentReplySegments = removeHitlSegment(
          timeline.mainAgentReplySegments ?? [],
          removedExternalHitlId
        );
      }
      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    updateTimelineThinking(sessionId: string, thinking: WorkflowThinking | null): void {
      if (!sessionId) return;
      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const timelineIndex = findLatestRunningTimelineIndex(timelines);
      if (timelineIndex < 0) return;
      const timeline = cloneTimeline(timelines[timelineIndex]);
      timeline.thinking = thinking;
      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /** 累加 main-agent RunContent / reasoning 到 timeline.mainAgentReplySegments */
    appendMainAgentRunContent(payload: {
      sessionId: string;
      runId?: string;
      content?: string;
      /** content 严格为空时写入的 reasoning 增量 */
      reasoningContent?: string;
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || (!payload.content && !payload.reasoningContent)) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      let timelineIndex =
        payload.runId && payload.runId.trim() !== ''
          ? timelines.findIndex((timeline) => timeline.runId === payload.runId)
          : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const prevSegments = timeline.mainAgentReplySegments ?? [];
      timeline.mainAgentReplySegments = payload.content
        ? appendRunContentToSegments(prevSegments, payload.content)
        : appendReasoningToSegments(prevSegments, payload.reasoningContent ?? '');
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = timeline;

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
      });
    },

    /** 追加 main-agent UserSteerMessage 动态上下文批次（插入当前 RunContent 之后） */
    appendMainAgentSteerMessages(payload: {
      sessionId: string;
      runId?: string;
      steerMessages: string[];
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.steerMessages.length) return;

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      let timelineIndex =
        payload.runId && payload.runId.trim() !== ''
          ? timelines.findIndex((timeline) => timeline.runId === payload.runId)
          : -1;
      if (timelineIndex < 0) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
      timeline.mainAgentReplySegments = appendSteerToSegments(
        timeline.mainAgentReplySegments ?? [],
        payload.steerMessages,
        eventAt
      );
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = timeline;

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
      });
    },

    /** 子任务 UserSteerMessage：taskRunId 含 ":"，追加动态上下文到对应 plan tab */
    appendSubTaskSteerMessages(payload: {
      sessionId: string;
      taskRunId: string;
      steerMessages: string[];
      createdAt?: unknown;
    }): void {
      if (!payload.sessionId || !payload.taskRunId || !payload.taskRunId.includes(':') || !payload.steerMessages.length) {
        return;
      }

      const key = toSessionKey(payload.sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const mappedStepId = store.runToStepMap()[payload.taskRunId];
      const taskRunParts = payload.taskRunId.split(':');
      const workflowRunId = taskRunParts.length >= 3 ? taskRunParts[2] : undefined;
      const planBindingKey =
        findPlanBindingByRunIdSuffix(
          payload.taskRunId,
          store.planBindingLookupMap(),
          store.stepToSessionMap(),
          payload.sessionId,
          timelines,
          workflowRunId
        ) ?? store.runToPlanWorkflowMap()[payload.taskRunId];

      const ownerStepIdFromBinding = planBindingKey
        ? parsePlanBindingKey(planBindingKey).stepId || store.planWorkflowToStepMap()[planBindingKey]
        : undefined;
      let timelineIndex = findTimelineIndexForChildRun(
        timelines,
        mappedStepId || ownerStepIdFromBinding,
        workflowRunId
      );
      if (timelineIndex < 0) return;

      const timeline = cloneTimeline(timelines[timelineIndex]);
      const ownerStepId =
        mappedStepId ||
        ownerStepIdFromBinding ||
        (planBindingKey
          ? timeline.steps.find((s) => (s.planTaskCards ?? []).some((c) => c.planBindingKey === planBindingKey))?.stepId
          : undefined);
      if (!ownerStepId) return;

      const existingStep = findExistingStep(timeline, { stepId: ownerStepId });
      if (!existingStep) return;

      const step = ensureStep(timeline, {
        stepId: existingStep.stepId,
        stepName: existingStep.stepName,
        stepIndex: existingStep.stepIndex,
        eventAt: payload.createdAt,
      });
      if (!step) return;

      const eventAt = normalizeUnix(payload.createdAt, timeline.updatedAt);
      const updatedStep = mutateTaskTabOnStep(step, payload.taskRunId, planBindingKey, (segments) =>
        appendTaskTabSteer(segments, payload.steerMessages, eventAt)
      );

      const stepIdx = timeline.steps.findIndex((item) => item.stepId === updatedStep.stepId);
      if (stepIdx >= 0) {
        timeline.steps[stepIdx] = updatedStep;
      }
      applyTimelineUpdatedAtFromLatestEvent(timeline, payload.createdAt);
      timelines[timelineIndex] = sortTimelineSteps(timeline);

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines),
        runToPlanWorkflowMap: planBindingKey
          ? { ...store.runToPlanWorkflowMap(), [payload.taskRunId]: planBindingKey }
          : store.runToPlanWorkflowMap(),
        stepToSessionMap: {
          ...store.stepToSessionMap(),
          [updatedStep.stepId]: payload.sessionId,
        },
      });
    },

    resolveTimelineReplyContent(sessionId: string, runId?: string): string {
      const key = toSessionKey(sessionId);
      const timelines = store.workflowBySession()[key] ?? [];
      let timeline =
        runId && runId.trim() !== ''
          ? timelines.find((item) => item.runId === runId)
          : undefined;
      if (!timeline) {
        const timelineIndex = findLatestRunningTimelineIndex(timelines);
        timeline = timelineIndex >= 0 ? timelines[timelineIndex] : undefined;
      }
      return timeline ? resolveWorkflowReplyContent(timeline) : '';
    },

    /** 累加式追加编排 agent 思考内容到 timeline.thinking.content */
    appendTimelineThinking(sessionId: string, text: string): void {
      if (!sessionId || !text) return;
      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const timelineIndex = findLatestRunningTimelineIndex(timelines);
      if (timelineIndex < 0) return;
      const timeline = cloneTimeline(timelines[timelineIndex]);
      const prev = timeline.thinking?.content ?? '';
      timeline.thinking = { event: '', content: prev + text };
      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /** 累加式追加 RunIntermediateContent */
    appendTimelineIntermediateContent(sessionId: string, runId: string, text: string, streamToMainChat = false): void {
      if (!sessionId || !runId || !text) return;
      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);

      // 子 run（runId 含 ":"）→ 遍历所有 step / plan card 的 task tab 查找匹配 runId
      if (runId.includes(':') && !streamToMainChat) {
        let found = false;
        for (let ti = 0; ti < timelines.length && !found; ti++) {
          const timeline = cloneTimeline(timelines[ti]);
          for (const step of timeline.steps) {
            // step.taskBundle.tabs
            const stepTabs = step.taskBundle?.tabs ?? [];
            for (const tab of stepTabs) {
              if (tab.runId === runId) {
                tab.intermediateContent = (tab.intermediateContent ?? '') + text;
                found = true;
                break;
              }
            }
            if (found) break;
            // planTaskCards[].taskBundle.tabs
            for (const card of step.planTaskCards ?? []) {
              const cardTabs = card.taskBundle?.tabs ?? [];
              for (const tab of cardTabs) {
                if (tab.runId === runId) {
                  tab.intermediateContent = (tab.intermediateContent ?? '') + text;
                  found = true;
                  break;
                }
              }
              if (found) break;
            }
          }
          if (found) {
            timelines[ti] = timeline;
          }
        }
        if (found) {
          patchState(store, {
            workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
          });
        }
        return;
      }

      // 主 agent run → 写到 timeline 的 intermediateContent
      let timelineIndex = (!streamToMainChat || !runId.includes(':'))
        ? timelines.findIndex((t) => t.runId === runId && t.status === 'running')
        : -1;
      if (timelineIndex < 0 && streamToMainChat) {
        timelineIndex = findLatestRunningTimelineIndex(timelines);
      }
      if (timelineIndex < 0) return;
      const timeline = cloneTimeline(timelines[timelineIndex]);
      const prev = timeline.intermediateContent ?? '';
      timeline.intermediateContent = prev + text;
      timelines[timelineIndex] = timeline;
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    resolveStepByRunId(runId: string): string | undefined {
      if (!runId) return undefined;
      return store.runToStepMap()[runId];
    },

    resolveStepByPlanWorkflowId(planWorkflowId: string, stepId?: string): string | undefined {
      if (!planWorkflowId) return undefined;

      const exactBindingKey = toPlanBindingKey(stepId, planWorkflowId);
      if (exactBindingKey) {
        const exactStep = store.planWorkflowToStepMap()[exactBindingKey];
        if (exactStep) return exactStep;
      }

      if (stepId) return undefined;

      const suffix = `::${planWorkflowId}`;
      let matchedStep: string | undefined;
      const map = store.planWorkflowToStepMap();
      for (const [bindingKey, mappedStep] of Object.entries(map)) {
        if (!bindingKey.endsWith(suffix)) continue;
        if (matchedStep && matchedStep !== mappedStep) {
          return undefined;
        }
        matchedStep = mappedStep;
      }

      return matchedStep;
    },

    resolveSessionByStepId(stepId: string): string | undefined {
      if (!stepId) return undefined;
      return store.stepToSessionMap()[stepId];
    },

    hasWorkflowRun(sessionId: string, runId: string): boolean {
      if (!sessionId || !runId) return false;
      const key = toSessionKey(sessionId);
      const timelines = store.workflowBySession()[key] ?? [];
      return timelines.some((timeline) => timeline.runId === runId);
    },

    clearSession(sessionId: string): void {
      const key = toSessionKey(sessionId);
      const timeline = store.workflowBySession()[key] ?? [];
      const stepIds = new Set<string>();
      const runIds = new Set<string>();
      const planBindingKeys = new Set<string>();

      for (const item of timeline) {
        for (const step of item.steps) {
          stepIds.add(step.stepId);
          const tabs = step.taskBundle?.tabs ?? [];
          for (const tab of tabs) {
            runIds.add(tab.runId);
          }

          const cards = step.planTaskCards ?? [];
          for (const card of cards) {
            const bindingKey = card.planBindingKey || toPlanBindingKey(step.stepId, card.planWorkflowId);
            if (bindingKey) {
              planBindingKeys.add(bindingKey);
            }
            const planTabs = card.taskBundle?.tabs ?? [];
            for (const tab of planTabs) {
              runIds.add(tab.runId);
            }
          }
        }
      }

      const nextRunToStepMap = { ...store.runToStepMap() };
      for (const runId of runIds) {
        delete nextRunToStepMap[runId];
      }

      const nextRunToPlanWorkflowMap = { ...store.runToPlanWorkflowMap() };
      for (const runId of runIds) {
        delete nextRunToPlanWorkflowMap[runId];
      }

      const nextPlanWorkflowToStepMap = { ...store.planWorkflowToStepMap() };
      for (const bindingKey of planBindingKeys) {
        delete nextPlanWorkflowToStepMap[bindingKey];
      }

      const nextStepToSessionMap = { ...store.stepToSessionMap() };
      for (const stepId of stepIds) {
        delete nextStepToSessionMap[stepId];
      }

      // 清理 planBindingLookupMap 中属于该 session 的条目（key 以 stepId:: 开头）
      const nextPlanBindingLookupMap = { ...store.planBindingLookupMap() };
      for (const lookupKey of Object.keys(nextPlanBindingLookupMap)) {
        const sepIdx = lookupKey.indexOf('::');
        if (sepIdx > 0) {
          const ownerStepId = lookupKey.substring(0, sepIdx);
          if (stepIds.has(ownerStepId)) {
            delete nextPlanBindingLookupMap[lookupKey];
          }
        }
      }

      patchState(store, {
        workflowBySession: removeRecordKey(store.workflowBySession(), key),
        runToStepMap: nextRunToStepMap,
        runToPlanWorkflowMap: nextRunToPlanWorkflowMap,
        planWorkflowToStepMap: nextPlanWorkflowToStepMap,
        stepToSessionMap: nextStepToSessionMap,
        planBindingLookupMap: nextPlanBindingLookupMap
      });
    },

    /**
     * 将 replay_events 解析出的增量 timeline 合并到 store 中已有的 timeline。
     * - 已有 step（by stepId）：用增量数据更新（status、content、taskBundle 等）
     * - 新 step：追加
     * - 找不到已有 timeline 时，直接插入整个增量 timeline
     * 一次性 patchState，避免多次触发变更检测。
     */
    mergeReplayTimeline(sessionId: string, runId: string, partial: WorkflowTimelineMessage, eventIndex?: number): void {
      if (!sessionId || !runId) return;

      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const idx = timelines.findIndex((t) => t.runId === runId);

      if (idx < 0) {
        // store 中无该 timeline，直接插入
        if (eventIndex != null) {
          partial.lastEventIndex = eventIndex;
        }
        partial.hitlItems = mergeReplayHitlItems(undefined, partial.hitlItems);
        partial.checkpointItems = mergeReplayCheckpointItems(undefined, partial.checkpointItems);
        partial.mainAgentReplySegments = ensureHitlSegmentsForItems(
          partial.mainAgentReplySegments,
          partial.hitlItems
        );
        partial.mainAgentReplySegments = ensureCheckpointSegmentsForItems(
          partial.mainAgentReplySegments,
          partial.checkpointItems
        );
        timelines.push(partial);
        patchState(store, {
          workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
        });
        return;
      }

      // 合并到已有 timeline
      const existing = cloneTimeline(timelines[idx]);

      // 合并 steps
      for (const incomingStep of partial.steps) {
        const existingStepIdx = existing.steps.findIndex((s) => s.stepId === incomingStep.stepId);
        if (existingStepIdx >= 0) {
          // 深度合并已有 step：合并 taskBundle tabs 内容、planTaskCards 等
          existing.steps[existingStepIdx] = mergeStep(existing.steps[existingStepIdx], incomingStep);
        } else {
          // 新 step：追加
          existing.steps.push(incomingStep);
        }
      }

      // 合并 finalContent（取更长的，rebuildTimelineFromRun 产出的是完整文本，非增量）
      if (partial.finalContent && partial.finalContent.length > (existing.finalContent ?? '').length) {
        existing.finalContent = partial.finalContent;
      }

      existing.mainAgentReplySegments = mergeReplayMainAgentReplySegments(
        existing.mainAgentReplySegments,
        partial.mainAgentReplySegments
      );

      existing.hitlItems = mergeReplayHitlItems(existing.hitlItems, partial.hitlItems);
      existing.checkpointItems = mergeReplayCheckpointItems(existing.checkpointItems, partial.checkpointItems);
      // 逻辑去重后丢掉已被合并掉的历史 hitlId segment，避免同内容双卡片
      existing.mainAgentReplySegments = pruneOrphanHitlSegments(
        existing.mainAgentReplySegments,
        existing.hitlItems
      );
      existing.mainAgentReplySegments = ensureHitlSegmentsForItems(
        existing.mainAgentReplySegments,
        existing.hitlItems
      );
      existing.mainAgentReplySegments = ensureCheckpointSegmentsForItems(
        existing.mainAgentReplySegments,
        existing.checkpointItems
      );

      // 更新 status（增量为终态时覆盖）
      if (partial.status !== 'running') {
        existing.status = partial.status;
      }

      // 更新时间戳
      existing.updatedAt = partial.updatedAt;

      // 更新 lastEventIndex
      if (eventIndex != null) {
        existing.lastEventIndex = Math.max(existing.lastEventIndex ?? 0, eventIndex);
      }

      timelines[idx] = sortTimelineSteps(existing);
      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /**
     * 跨帧累加 replay 后的全量重建结果写回 store。
     * - steps：以 rebuild 结果为准（已 seed baseline.steps + 本轮全部 events），整表替换
     * - segments / hitl / checkpoint：与 baseline 合并，避免增量重连窗口外的卡片丢失
     * 与 mergeReplayTimeline（按片 merge）不同：每次 flush 都是对更大全集的权威重建。
     */
    applyAccumulatedReplayTimeline(
      sessionId: string,
      runId: string,
      rebuilt: WorkflowTimelineMessage,
      baseline: WorkflowTimelineMessage | null,
      eventIndex?: number
    ): void {
      if (!sessionId || !runId) return;

      const key = toSessionKey(sessionId);
      const timelines = cloneTimelineList(store.workflowBySession()[key] ?? []);
      const idx = timelines.findIndex((t) => t.runId === runId);

      const next: WorkflowTimelineMessage = {
        ...rebuilt,
        steps: rebuilt.steps.map((s) => ({ ...s })),
      };

      if (baseline) {
        next.createdAt = baseline.createdAt ?? next.createdAt;
        next.workflowId = baseline.workflowId || next.workflowId;
        next.workflowName = baseline.workflowName || next.workflowName;

        next.mainAgentReplySegments = mergeReplayMainAgentReplySegments(
          baseline.mainAgentReplySegments,
          rebuilt.mainAgentReplySegments
        );
        next.hitlItems = mergeReplayHitlItems(baseline.hitlItems, rebuilt.hitlItems);
        next.checkpointItems = mergeReplayCheckpointItems(
          baseline.checkpointItems,
          rebuilt.checkpointItems
        );

        if ((baseline.finalContent ?? '').length > (next.finalContent ?? '').length) {
          next.finalContent = baseline.finalContent;
        }

        const baselineThinking = (baseline.thinking?.content ?? '').trim();
        const rebuiltThinking = (rebuilt.thinking?.content ?? '').trim();
        if (baselineThinking && !rebuiltThinking) {
          next.thinking = baseline.thinking;
        } else if (baselineThinking && rebuiltThinking && !rebuiltThinking.startsWith(baselineThinking)) {
          next.thinking = {
            event: rebuilt.thinking?.event || baseline.thinking?.event || '',
            content: baselineThinking + rebuiltThinking,
          };
        }

        const baselineIc = baseline.intermediateContent ?? '';
        const rebuiltIc = rebuilt.intermediateContent ?? '';
        if (baselineIc && !rebuiltIc) {
          next.intermediateContent = baselineIc;
        } else if (baselineIc && rebuiltIc && !rebuiltIc.startsWith(baselineIc)) {
          next.intermediateContent = baselineIc + rebuiltIc;
        }

        if ((baseline.prePlanSteps?.length ?? 0) > 0 || (rebuilt.prePlanSteps?.length ?? 0) > 0) {
          next.prePlanSteps = [
            ...(baseline.prePlanSteps ?? []),
            ...(rebuilt.prePlanSteps ?? []),
          ];
        }
        next.hasPlanUpdated = !!(baseline.hasPlanUpdated || rebuilt.hasPlanUpdated);

        if (!next.runMetrics && baseline.runMetrics) {
          next.runMetrics = baseline.runMetrics;
        }

        next.updatedAt = rebuilt.updatedAt ?? baseline.updatedAt ?? next.updatedAt;
      }

      next.mainAgentReplySegments = pruneOrphanHitlSegments(
        next.mainAgentReplySegments,
        next.hitlItems
      );
      next.mainAgentReplySegments = ensureHitlSegmentsForItems(
        next.mainAgentReplySegments,
        next.hitlItems
      );
      next.mainAgentReplySegments = ensureCheckpointSegmentsForItems(
        next.mainAgentReplySegments,
        next.checkpointItems
      );

      if (eventIndex != null) {
        const prevIndex = Math.max(
          baseline?.lastEventIndex ?? 0,
          idx >= 0 ? timelines[idx].lastEventIndex ?? 0 : 0
        );
        next.lastEventIndex = Math.max(prevIndex, eventIndex);
      } else if (baseline?.lastEventIndex != null) {
        next.lastEventIndex = baseline.lastEventIndex;
      }

      const sorted = sortTimelineSteps(next);
      if (idx < 0) {
        timelines.push(sorted);
      } else {
        timelines[idx] = sorted;
      }

      patchState(store, {
        workflowBySession: updateRecord(store.workflowBySession(), key, timelines)
      });
    },

    /**
     * 将 replay 解析出的路由映射关系合并到 store 全局映射表中。
     * 确保后续实时事件（子 agent 内容追加、PlanUpdated 等）能正确归属到已有的 timeline/step。
     */
    mergeRoutingMaps(maps: {
      runToStepMap: Record<string, string>;
      runToPlanWorkflowMap: Record<string, string>;
      planWorkflowToStepMap: Record<string, string>;
      stepToSessionMap: Record<string, string>;
      planBindingLookupMap: Record<string, string>;
    }): void {
      patchState(store, {
        runToStepMap: { ...store.runToStepMap(), ...maps.runToStepMap },
        runToPlanWorkflowMap: { ...store.runToPlanWorkflowMap(), ...maps.runToPlanWorkflowMap },
        planWorkflowToStepMap: { ...store.planWorkflowToStepMap(), ...maps.planWorkflowToStepMap },
        stepToSessionMap: { ...store.stepToSessionMap(), ...maps.stepToSessionMap },
        planBindingLookupMap: { ...store.planBindingLookupMap(), ...maps.planBindingLookupMap },
      });
    },

    /**
     * 更新指定 workflow run 的 lastEventIndex（取 max 保证单调递增）。
     * 仅当该 workflowRunId 已在 store 中存在对应 timeline 时才更新，否则跳过。
     */
    updateLastEventIndex(workflowRunId: string, eventIndex: number): void {
      if (!workflowRunId || eventIndex == null) return;

      // 遍历所有 session 查找匹配的 timeline
      const allSessions = store.workflowBySession();
      for (const [key, timelines] of Object.entries(allSessions)) {
        const idx = timelines.findIndex((t) => t.runId === workflowRunId);
        if (idx < 0) continue;

        const current = timelines[idx].lastEventIndex ?? 0;
        if (eventIndex <= current) return; // 无需更新

        const cloned = cloneTimelineList(timelines);
        cloned[idx] = { ...cloned[idx], lastEventIndex: eventIndex };
        patchState(store, {
          workflowBySession: updateRecord(allSessions, key, cloned)
        });
        return;
      }
    }
  }))
);