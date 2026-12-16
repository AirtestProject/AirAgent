import {
  resolveHitlOptionLabel,
  WorkflowHitlConfirmation,
  WorkflowHitlFeedbackSchema,
  WorkflowHitlInputSchema,
  WorkflowHitlRequirement,
} from './workflow.types';

export function readToolExecution(item: Record<string, unknown>): Record<string, unknown> | undefined {
  const nested = item['tool_execution'] ?? item['toolExecution'];
  return nested && typeof nested === 'object' && !Array.isArray(nested)
    ? (nested as Record<string, unknown>)
    : undefined;
}

/** 主 Agent StepExecutorPaused：tool_execution.requires_confirmation === true 才出 confirm 卡 */
export function isToolExecutionRequiresConfirmation(toolExec: Record<string, unknown> | undefined): boolean {
  return toolExec?.['requires_confirmation'] === true || toolExec?.['requiresConfirmation'] === true;
}

function mapConfirmationItems(raw: unknown): WorkflowHitlConfirmation[] {
  if (!Array.isArray(raw)) return [];
  return (raw as Record<string, unknown>[]).map((c) => ({
    id: String(c['id'] ?? ''),
    toolName: String(c['tool_name'] ?? c['toolName'] ?? ''),
    message: c['message'] != null ? String(c['message']) : null,
    note: c['note'] != null ? String(c['note']) : null,
    confirmed: null,
    rejectNote: '',
  }));
}

/**
 * 主 Agent confirm：requires_confirmation 为 true 时渲染。
 * 有 confirmation_requests 用数组；没有则从 tool_execution 补一条。
 */
export function parseMainAgentConfirmations(item: Record<string, unknown>): WorkflowHitlConfirmation[] {
  const toolExec = readToolExecution(item);
  if (!isToolExecutionRequiresConfirmation(toolExec)) return [];

  const fromList = mapConfirmationItems(
    toolExec?.['confirmation_requests']
      ?? toolExec?.['confirmationRequests']
      ?? item['confirmation_requests']
      ?? item['confirmationRequests'],
  );
  if (fromList.length > 0) return fromList;

  const id = String(
    toolExec?.['tool_call_id'] ?? toolExec?.['toolCallId'] ?? item['id'] ?? '',
  );
  const toolName = String(toolExec?.['tool_name'] ?? toolExec?.['toolName'] ?? '');
  const message = toolExec?.['message'] != null ? String(toolExec['message']) : null;
  const note = toolExec?.['note'] != null ? String(toolExec['note']) : null;
  return [{
    id,
    toolName,
    message,
    note,
    confirmed: null,
    rejectNote: '',
  }];
}

/**
 * 解析 StepExecutorPaused.executor_requirements[] 一项。
 * 实时 WS、replay_events 增量重建、历史 rundetail 共用，confirm 条件一致。
 */
export function parseExecutorHitlRequirement(
  item: Record<string, unknown>,
  originalIndex: number,
): WorkflowHitlRequirement {
  const toolExec = readToolExecution(item);
  const executorId = String(item['id'] ?? item['executor_id'] ?? item['executorId'] ?? `paused-${originalIndex}`);
  const answered = !!(toolExec?.['answered'] ?? item['answered'] ?? item['is_answered']);

  const rawFeedback =
    toolExec?.['user_feedback_schema'] ?? toolExec?.['userFeedbackSchema']
    ?? item['user_feedback_schema'] ?? item['userFeedbackSchema'];
  const feedbackArr = Array.isArray(rawFeedback) ? (rawFeedback as Record<string, unknown>[]) : [];
  const feedbackSchemas: WorkflowHitlFeedbackSchema[] = feedbackArr.map((fb) => {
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

  const rawInput =
    toolExec?.['user_input_schema'] ?? toolExec?.['userInputSchema']
    ?? toolExec?.['user_input_fields'] ?? toolExec?.['userInputFields']
    ?? item['user_input_schema'] ?? item['userInputSchema']
    ?? item['user_input_fields'] ?? item['userInputFields'];
  const inputArr = Array.isArray(rawInput) ? (rawInput as Record<string, unknown>[]) : [];
  const inputSchemas: WorkflowHitlInputSchema[] = inputArr.map((inp) => ({
    name: String(inp['fieldName'] ?? inp['field_name'] ?? inp['name'] ?? ''),
    fieldType: String(inp['field_type'] ?? inp['fieldType'] ?? 'str'),
    description: String(inp['fieldDescription'] ?? inp['field_description'] ?? inp['description'] ?? ''),
    value: inp['value'] != null ? String(inp['value']) : null,
    id: inp['id'] != null ? String(inp['id']) : undefined,
  }));

  const confirmationRequests = parseMainAgentConfirmations(item);

  return {
    executorId,
    raw: item,
    feedbackSchemas,
    inputSchemas,
    confirmationRequests: confirmationRequests.length > 0 ? confirmationRequests : undefined,
    answered,
    originalIndex,
  };
}
