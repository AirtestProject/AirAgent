import { Component, OnInit } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { HistorySessionDemoStore, SessionDemoRunData } from '../../../store/history-session-demo.store';
import { WorkflowHistoryRunEvent } from '@domain/workflow';

interface EventTreeNode {
  id: string;
  label: string;
  children: EventTreeNode[];
  event?: WorkflowHistoryRunEvent;
  expanded?: boolean;
}

type EventRecord = Record<string, unknown>;

@Component({
  selector: 'app-agno-agent-history-event-demo-page',
  templateUrl: './agno-agent-history-event-demo-page.component.html',
  styleUrls: ['./agno-agent-history-event-demo-page.component.less']
})
export class AgnoAgentHistoryEventDemoPageComponent implements OnInit {
  sessionId = '';
  runId = '';
  treeRoot: EventTreeNode | null = null;
  missingData = false;

  detailVisible = false;
  selectedEventJson = '';

  constructor(
    private route: ActivatedRoute,
    private router: Router,
    private historySessionDemoStore: HistorySessionDemoStore
  ) {}

  ngOnInit(): void {
    this.sessionId = this.route.snapshot.queryParamMap.get('session') ?? '';
    this.runId = this.route.snapshot.queryParamMap.get('run') ?? '';

    if (!this.sessionId || !this.runId) {
      this.missingData = true;
      return;
    }

    const runData = this.historySessionDemoStore.getRun(this.sessionId, this.runId);
    if (!runData) {
      this.missingData = true;
      return;
    }

    this.treeRoot = this.buildTree(runData);
  }

  backToChat(): void {
    const queryParams = this.sessionId ? { session: this.sessionId } : {};
    this.router.navigate(['/'], { queryParams });
  }

  toggleNode(node: EventTreeNode): void {
    node.expanded = !node.expanded;
  }

  openEventDetail(node: EventTreeNode): void {
    console.log('node', node);
    if (!node.event) return;
    this.detailVisible = true;
    this.selectedEventJson = this.safeToPrettyJson(node.event);
  }

  closeEventDetail(): void {
    this.detailVisible = false;
    this.selectedEventJson = '';
  }

  trackByNode = (_: number, node: EventTreeNode): string => node.id;

  private buildTree(runData: SessionDemoRunData): EventTreeNode {
    const stepStartedByStepId = new Map<string, EventTreeNode>();
    const stepParentByStepId = new Map<string, EventTreeNode>();
    const runStartedByRunId = new Map<string, EventTreeNode>();
    const workflowStartedByRunId = new Map<string, EventTreeNode>();

    let root: EventTreeNode | null = null;

    runData.filteredEvents.forEach((event, index) => {
      const eventName = this.getEventName(event);
      const node: EventTreeNode = {
        id: `${runData.runId}-${index}-${eventName}`,
        label: eventName,
        expanded: index < 3,
        children: [],
        event
      };

      const stepId = this.readString(event, 'stepId', 'step_id');
      const runId = this.readString(event, 'runId', 'run_id');
      const workflowRunId = this.readString(event, 'workflowRunId', 'workflow_run_id');

      let parent: EventTreeNode | null = null;

      if (eventName === 'WorkflowStarted') {
        if (!root) {
          root = node;
        } else {
          root.children.push(node);
        }
        if (runId) workflowStartedByRunId.set(runId, node);
      } else if (eventName === 'StepStarted') {
        parent =
          (runId ? workflowStartedByRunId.get(runId) ?? null : null)
          ?? root;
        if (parent) parent.children.push(node);
        if (stepId) {
          stepStartedByStepId.set(stepId, node);
          if (parent) stepParentByStepId.set(stepId, parent);
        }
      } else if (eventName === 'StepCompleted') {
        // StepCompleted 与同 stepId 的 StepStarted 保持同一层级（共享父节点）。
        parent =
          (stepId ? stepParentByStepId.get(stepId) ?? null : null)
          ?? (runId ? workflowStartedByRunId.get(runId) ?? null : null)
          ?? root;
        if (parent) parent.children.push(node);
      } else if (eventName === 'RunStarted') {
        parent =
          (stepId ? stepStartedByStepId.get(stepId) ?? null : null)
          ?? (workflowRunId ? workflowStartedByRunId.get(workflowRunId) ?? null : null)
          ?? root;
        if (parent) parent.children.push(node);
        if (runId) runStartedByRunId.set(runId, node);
      } else {
        parent =
          (runId ? runStartedByRunId.get(runId) ?? null : null)
          ?? (stepId ? stepStartedByStepId.get(stepId) ?? null : null)
          ?? (workflowRunId ? workflowStartedByRunId.get(workflowRunId) ?? null : null)
          ?? root;
        if (parent) {
          parent.children.push(node);
        } else {
          root = node;
        }
      }
    });

    if (!root) {
      return {
        id: `empty-${runData.runId}`,
        label: 'UnknownEvent',
        expanded: true,
        children: []
      };
    }

    return root;
  }

  private getEventName(event: WorkflowHistoryRunEvent): string {
    const base = this.readString(event, 'event') || 'UnknownEvent';
    // CustomEvent 使用 custom_event / customEvent 字段作为显示名
    if (base === 'CustomEvent') {
      const custom = this.readString(event, 'customEvent', 'custom_event');
      return custom ? `CustomEvent: ${custom}` : base;
    }
    return base;
  }

  private readString(event: WorkflowHistoryRunEvent, ...keys: string[]): string {
    const raw = event as EventRecord;
    for (const key of keys) {
      const value = raw[key];
      if (typeof value === 'string' && value.trim()) return value.trim();
    }
    return '';
  }

  private safeToPrettyJson(input: unknown): string {
    const seen = new WeakSet<object>();
    try {
      const json = JSON.stringify(
        input,
        (_key, value: unknown) => {
          if (typeof value === 'bigint') return value.toString();
          if (value && typeof value === 'object') {
            if (seen.has(value as object)) return '[Circular]';
            seen.add(value as object);
          }
          return value;
        },
        2
      );
      return json && json.trim() ? json : '(空对象)';
    } catch {
      return '(该事件无法序列化，建议查看控制台原始对象)';
    }
  }
}
