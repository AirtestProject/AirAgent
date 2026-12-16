import { WorkflowHitlItem, WorkflowPlanTaskCard, WorkflowTaskTabItem } from '@domain/workflow';

export interface FlowchartHitlQuestionView {
  label: string;
  /** 用户回答，每条一个标签；未回答时为空 */
  answers: string[];
}

export interface FlowchartHitlView {
  id: string;
  hitlType: 'main' | 'remote';
  questions: FlowchartHitlQuestionView[];
  /** 未提交且没有任何子问题答案 */
  unanswered: boolean;
  createdAt: number;
}

export type FlowchartLaneNode =
  | { kind: 'agent'; key: string; tab: WorkflowTaskTabItem }
  | { kind: 'hitl'; key: string; hitl: FlowchartHitlView };

export type FlowchartColumn =
  | { kind: 'plan'; key: string; card: WorkflowPlanTaskCard; nodes: FlowchartLaneNode[] }
  | { kind: 'hitl'; key: string; hitl: FlowchartHitlView };

const HITL_FALLBACK_QUESTION = '需要您的决策';

function cleanAnswers(answers: string[]): string[] {
  return answers.map((item) => item.trim()).filter(Boolean);
}

function toQuestionView(label: string, answers: string[]): FlowchartHitlQuestionView {
  return {
    label,
    answers: cleanAnswers(answers),
  };
}

function collectQuestions(item: WorkflowHitlItem): FlowchartHitlQuestionView[] {
  const questions: FlowchartHitlQuestionView[] = [];
  for (const req of item.state.requirements) {
    for (const schema of req.feedbackSchemas ?? []) {
      const question = schema.question?.trim();
      if (question) questions.push(toQuestionView(question, schema.selectedOptions ?? []));
    }
    for (const input of req.inputSchemas ?? []) {
      const fieldName = input.name?.trim();
      if (fieldName) questions.push(toQuestionView(fieldName, input.value ? [input.value] : []));
    }
    for (const confirm of req.confirmationRequests ?? []) {
      const label = (confirm.message || confirm.toolName || '确认继续么？').trim();
      if (!label) continue;
      let answer = '';
      if (confirm.confirmed === true) answer = '确认';
      else if (confirm.confirmed === false) answer = confirm.rejectNote?.trim() ? `拒绝：${confirm.rejectNote.trim()}` : '拒绝';
      questions.push(toQuestionView(label, answer ? [answer] : []));
    }
    for (const review of req.outputReviewRequests ?? []) {
      const label = review.message?.trim() || '输出审核';
      let answer = '';
      if (review.approved === true) answer = '通过';
      else if (review.approved === false) answer = '拒绝';
      questions.push(toQuestionView(label, answer ? [answer] : []));
    }
  }
  return questions.length > 0 ? questions : [toQuestionView(HITL_FALLBACK_QUESTION, [])];
}

function toHitlView(item: WorkflowHitlItem): FlowchartHitlView | null {
  if (typeof item.createdAt !== 'number' || !Number.isFinite(item.createdAt)) return null;
  const questions = collectQuestions(item);
  return {
    id: item.id,
    hitlType: item.state.hitlType === 'remote' ? 'remote' : 'main',
    questions,
    unanswered: !item.state.submitted && questions.every((question) => question.answers.length === 0),
    createdAt: item.createdAt,
  };
}

/**
 * 把 plan 列和 HITL 按 createdAt 排进执行流程图。
 * 落在某张 plan 的子 agent 结束之前：进该列，与 agent 节点按时间混排。
 * 早于第一张卡、两张卡之间、晚于最后一列：横向单独成列。
 */
export function buildFlowchartColumns(
  cards: WorkflowPlanTaskCard[],
  hitlItems: WorkflowHitlItem[] | undefined
): FlowchartColumn[] {
  const plans = cards.slice().sort((a, b) => a.createdAt - b.createdAt || a.planBindingKey.localeCompare(b.planBindingKey));
  const hitls = (hitlItems ?? [])
    .map((item, index) => ({ view: toHitlView(item), index }))
    .filter((entry): entry is { view: FlowchartHitlView; index: number } => entry.view != null)
    .sort((a, b) => a.view.createdAt - b.view.createdAt || a.index - b.index)
    .map((entry) => entry.view);

  const before: FlowchartHitlView[] = [];
  const after: FlowchartHitlView[] = [];
  const between = new Map<number, FlowchartHitlView[]>();
  const inside = new Map<number, FlowchartHitlView[]>();

  for (const hitl of hitls) {
    if (plans.length === 0 || hitl.createdAt < plans[0].createdAt) {
      before.push(hitl);
      continue;
    }
    let planIndex = 0;
    for (let i = 0; i < plans.length; i++) {
      if (plans[i].createdAt <= hitl.createdAt) planIndex = i;
    }
    const tabs = plans[planIndex].taskBundle?.tabs ?? [];
    const activityEnd = tabs.length > 0
      ? Math.max(...tabs.map((tab) => tab.updatedAt))
      : plans[planIndex].createdAt;
    const nextStart = plans[planIndex + 1]?.createdAt;
    if (hitl.createdAt <= activityEnd) {
      const list = inside.get(planIndex) ?? [];
      list.push(hitl);
      inside.set(planIndex, list);
    } else if (nextStart != null && hitl.createdAt < nextStart) {
      const list = between.get(planIndex) ?? [];
      list.push(hitl);
      between.set(planIndex, list);
    } else {
      after.push(hitl);
    }
  }

  const columns: FlowchartColumn[] = [];
  for (const hitl of before) {
    columns.push({ kind: 'hitl', key: `hitl:${hitl.id}`, hitl });
  }
  plans.forEach((card, planIndex) => {
    const agentNodes: FlowchartLaneNode[] = (card.taskBundle?.tabs ?? []).map((tab) => ({
      kind: 'agent' as const,
      key: `agent:${tab.tabId}`,
      tab,
    }));
    const hitlNodes: FlowchartLaneNode[] = (inside.get(planIndex) ?? []).map((hitl) => ({
      kind: 'hitl' as const,
      key: `hitl:${hitl.id}`,
      hitl,
    }));
    const nodes = [...agentNodes, ...hitlNodes].sort((a, b) => {
      const at = a.kind === 'agent' ? a.tab.createdAt : a.hitl.createdAt;
      const bt = b.kind === 'agent' ? b.tab.createdAt : b.hitl.createdAt;
      if (at !== bt) return at - bt;
      if (a.kind !== b.kind) return a.kind === 'agent' ? -1 : 1;
      return a.key.localeCompare(b.key);
    });
    columns.push({ kind: 'plan', key: `plan:${card.planBindingKey}`, card, nodes });
    for (const hitl of between.get(planIndex) ?? []) {
      columns.push({ kind: 'hitl', key: `hitl:${hitl.id}`, hitl });
    }
  });
  for (const hitl of after) {
    columns.push({ kind: 'hitl', key: `hitl:${hitl.id}`, hitl });
  }
  return columns;
}
