/**
 * 会话流状态 → UI渲染管道的桥接服务
 *
 * 职责：连接SignalStore和现有的ChatState，实现双向同步
 *
 * 单向流向：
 * 1. ChatState.sessionId 变化 → 通知store更新activeSessionId
 * 2. Store.activeMergedMessages 变化 → 推送到ChatState.setMessages()（UI渲染用）
 * 3. Store.activeHasInflight / activeRunId 变化 → 同步到ChatState流式标志
 *
 * 设计目的：
 * - 避免修改现有UI组件，只在事件入口层收敛
 * - 利用Angular的effect()实现响应式同步（无需手动Observable订阅）
 */

import { Injectable, OnDestroy, effect, inject } from '@angular/core';
import { Subscription, Subject } from 'rxjs';
import { distinctUntilChanged, map, throttleTime } from 'rxjs/operators';
import { AgentChatStateService, ChatMessage } from '../../services/chat/agent-chat-state.service';
import { SessionStreamStore } from './session-stream.store';
import { WorkflowTimelineMessage } from '@domain/workflow';
import { WorkflowStreamStore } from './workflow-stream.store';
import { resolveWorkflowReplyContent } from '../utils/workflow-timeline.util';

/**
 * toWorkflowMessage 结果缓存：相同 timeline 引用 + 相同 fallback 引用 → 复用上次结果
 * 避免每次合并都生成新的 ChatMessage 对象，保持已结束消息的引用稳定，让 OnPush 子组件跳过 CD
 */
const workflowMessageCache = new WeakMap<WorkflowTimelineMessage, { fallback: ChatMessage | undefined; result: ChatMessage }>();

function toWorkflowMessage(timeline: WorkflowTimelineMessage, fallback?: ChatMessage): ChatMessage {
  const cached = workflowMessageCache.get(timeline);
  if (cached && cached.fallback === fallback) {
    return cached.result;
  }
  const result: ChatMessage = {
    role: 'agent',
    content: resolveWorkflowReplyContent(timeline) || fallback?.content || '',
    messageType: 'workflow',
    workflowTimeline: timeline,
    createdAt: fallback?.createdAt ?? Math.max(timeline.createdAt + 1, timeline.updatedAt),
    sessionId: timeline.sessionId,
    runId: timeline.runId,
    streamingCompleted: timeline.status === 'completed',
    streamingError: timeline.status === 'error',
    streamingCancelled: timeline.status === 'cancelled'
  };
  workflowMessageCache.set(timeline, { fallback, result });
  return result;
}

function mergeMessagesWithWorkflowTimelines(
  baseMessages: ChatMessage[],
  timelines: WorkflowTimelineMessage[]
): ChatMessage[] {
  if (timelines.length === 0) return baseMessages;

  const orderedTimelines = timelines
    .slice()
    .sort((a, b) => {
      if (a.createdAt !== b.createdAt) return a.createdAt - b.createdAt;
      return a.updatedAt - b.updatedAt;
    });
  const timelineByRun = new Map<string, WorkflowTimelineMessage>();
  for (const timeline of orderedTimelines) {
    timelineByRun.set(timeline.runId, timeline);
  }

  const consumedRunIds = new Set<string>();
  const mergedMessages = baseMessages.map((message) => {
    if (message.role !== 'agent' || message.parentRunId) return message;
    if (!message.runId) return message;

    const timeline = timelineByRun.get(message.runId);
    if (!timeline) return message;

    consumedRunIds.add(message.runId);
    return toWorkflowMessage(timeline, message);
  });

  for (const timeline of orderedTimelines) {
    if (consumedRunIds.has(timeline.runId)) continue;
    mergedMessages.push(toWorkflowMessage(timeline));
  }

  // 保持 baseMessages 原有顺序（按接口返回的 run 顺序），不再按 createdAt 重排
  // 避免平行会话中时间戳接近时 user→agent 配对被打乱
  return mergedMessages;
}

interface MessageUpdatePayload {
  baseMessages: ChatMessage[];
  timelines: WorkflowTimelineMessage[];
}

@Injectable({
  providedIn: 'root'
})
export class SessionStreamBridgeService implements OnDestroy {
  private readonly subscriptions = new Subscription();
  private readonly sessionStreamStore = inject(SessionStreamStore);
  private readonly workflowStreamStore = inject(WorkflowStreamStore);

  constructor(private chatState: AgentChatStateService) {
    /**
     * 第一个同步循环：监听会话切换
     * ChatState的sessionId变化 → 通知store所需的activeSessionId
     * 这样store能根据新会话查询对应的历史和处理中消息
     */
    this.subscriptions.add(
      this.chatState.state$
        .pipe(
          map((state) => state.sessionId),
          distinctUntilChanged()
        )
        .subscribe((sessionId) => {
          this.sessionStreamStore.setActiveSession(sessionId);
        })
    );

    /**
     * 第二个同步循环：推送合并后的消息到UI
     * 只在 baseMessages / timelines **值变化**时合并（而不是每次都全量重新合并）
     * 用 distinctUntilChanged + custom comparator 检测真实变化
     */
    const messageUpdate$ = new Subject<MessageUpdatePayload>();
    let lastBaseMessages: ChatMessage[] | null = null;
    let lastTimelines: WorkflowTimelineMessage[] | null = null;

    effect(() => {
      const baseMessages = this.sessionStreamStore.activeMergedMessages();
      const timelines = this.workflowStreamStore.activeWorkflowTimeline();
      
      // 增量检测：比较引用而不是深度比较，因为 Store 保证了 immutable 更新
      // 如果引用相同 → 没有变化
      if (baseMessages === lastBaseMessages && timelines === lastTimelines) {
        return;
      }
      
      lastBaseMessages = baseMessages;
      lastTimelines = timelines;
      messageUpdate$.next({ baseMessages, timelines });
    });

    this.subscriptions.add(
      messageUpdate$
        .pipe(throttleTime(100, undefined, { leading: false, trailing: true }))
        .subscribe(({ baseMessages, timelines }) => {
          this.chatState.setMessages(mergeMessagesWithWorkflowTimelines(baseMessages, timelines));
        })
    );

    /**
     * 第三个同步循环：传递流式状态标志
     * Store的activeHasInflight和activeRunId → 更新UI的流式状态
     * 这用于更新加载动画、禁用输入框等UI行为
     */
    effect(() => {
      this.chatState.setIsStreaming(this.sessionStreamStore.activeHasInflight());
      this.chatState.setRunId(this.sessionStreamStore.activeRunId());
    });
  }

  ngOnDestroy(): void {
    this.subscriptions.unsubscribe();
  }
}
