function safeJsonStringify(content: unknown): string | undefined {
  const seen = new WeakSet<object>();

  try {
    const serialized = JSON.stringify(
      content,
      (_key, value: unknown) => {
        if (typeof value === 'bigint') {
          return value.toString();
        }

        if (typeof value === 'symbol') {
          return value.toString();
        }

        if (typeof value === 'function') {
          return value.name ? `[Function ${value.name}]` : '[Function]';
        }

        if (value && typeof value === 'object') {
          if (seen.has(value as object)) {
            return '[Circular]';
          }
          seen.add(value as object);
        }

        return value;
      },
      2
    );

    return typeof serialized === 'string' ? serialized : undefined;
  } catch {
    return undefined;
  }
}

/**
 * RunContent 是否视为「无正文」：仅严格空串或缺失（不做 trim）。
 * 同事件非空 content 时忽略 reasoning_content。
 */
export function isStrictEmptyRunContent(content: unknown): boolean {
  return content === '' || content == null;
}

const OMITTED_TAIL_RE = /\{\s*"omitted"\s*:\s*true\s*,\s*"bytes"\s*:\s*(\d+)\s*\}\s*$/;

function formatOmittedPlaceholder(bytes?: number): string {
  const size =
    typeof bytes === 'number' && bytes > 0 ? `（约 ${Math.max(1, Math.ceil(bytes / 1024))} KB）` : '';
  return `内容过长，页面展示时被省略${size}。完整正文已保存在平台侧，刷新无法恢复显示，需前端修复后查看该会话历史。`;
}

/** 回放降载占位：勿把 { omitted: true } 当 JSON 原文渲染 */
export function formatOmittedDisplay(content: unknown): string | undefined {
  if (content && typeof content === 'object' && !Array.isArray(content)) {
    const rec = content as Record<string, unknown>;
    if (rec['omitted'] === true) {
      const bytes = typeof rec['bytes'] === 'number' ? rec['bytes'] : undefined;
      return formatOmittedPlaceholder(bytes);
    }
  }
  if (typeof content === 'string') {
    const match = OMITTED_TAIL_RE.exec(content);
    if (!match) return undefined;
    const prefix = content.slice(0, match.index);
    if (prefix.trim()) return `${prefix}…`;
    return formatOmittedPlaceholder(Number(match[1]));
  }
  return undefined;
}

export function toPlainDisplayText(
  content: unknown,
  options?: { preserveWhitespace?: boolean }
): string | undefined {
  const preserveWhitespace = options?.preserveWhitespace === true;
  const omitted = formatOmittedDisplay(content);
  if (omitted) {
    return omitted;
  }

  if (typeof content === 'string') {
    return preserveWhitespace ? (content === '' ? undefined : content) : (content.trim() ? content : undefined);
  }

  if (
    typeof content === 'number'
    || typeof content === 'boolean'
    || typeof content === 'bigint'
    || typeof content === 'symbol'
  ) {
    return String(content);
  }

  if (typeof content === 'function') {
    return content.name ? `[Function ${content.name}]` : '[Function]';
  }

  if (content == null) {
    return undefined;
  }

  const serialized = safeJsonStringify(content);
  if (serialized && serialized.trim()) {
    return serialized;
  }

  const fallback = String(content);
  return preserveWhitespace ? (fallback === '' ? undefined : fallback) : (fallback.trim() ? fallback : undefined);
}

function tryParseObjectRecord(content: unknown): Record<string, unknown> | undefined {
  if (content && typeof content === 'object' && !Array.isArray(content)) {
    return content as Record<string, unknown>;
  }

  if (typeof content === 'string') {
    const trimmed = content.trim();
    if (!trimmed) return undefined;

    const couldBeJson =
      (trimmed.startsWith('{') && trimmed.endsWith('}'))
      || (trimmed.startsWith('[') && trimmed.endsWith(']'));

    if (couldBeJson) {
      try {
        const parsed = JSON.parse(trimmed) as unknown;
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          return parsed as Record<string, unknown>;
        }
      } catch {
        return undefined;
      }
    }
  }

  return undefined;
}

function stringIndicatesNeedUserInput(value: string): boolean {
  const s = value.trim();
  if (!s) return false;
  if (s === 'NEED_USER_INPUT') return true;
  // 历史接口常见：["NEED_USER_INPUT:具体说明……"]
  return s.startsWith('NEED_USER_INPUT');
}

/** errors 为 { NEED_USER_INPUT: ... } 或为 ["NEED_USER_INPUT:...", ...] 等 */
function recordIndicatesNeedUserInput(record: Record<string, unknown>): boolean {
  const errors = record.errors;
  if (errors == null) {
    return false;
  }

  if (typeof errors === 'object' && !Array.isArray(errors)) {
    return Object.prototype.hasOwnProperty.call(errors, 'NEED_USER_INPUT');
  }

  if (Array.isArray(errors)) {
    return errors.some(
      (item) => typeof item === 'string' && stringIndicatesNeedUserInput(item)
    );
  }

  return false;
}

function extractMissingInformationLines(record: Record<string, unknown>): string[] {
  const finalPayload = record.finalPayload ?? record.final_payload;
  if (finalPayload == null || typeof finalPayload !== 'object' || Array.isArray(finalPayload)) {
    return [];
  }

  const fp = finalPayload as Record<string, unknown>;
  const clarification = fp.clarification;
  if (clarification == null || typeof clarification !== 'object' || Array.isArray(clarification)) {
    return [];
  }

  const c = clarification as Record<string, unknown>;
  const raw = c.missingInformation ?? c.missing_information;

  if (raw == null) {
    return [];
  }

  if (typeof raw === 'string') {
    return raw
      .split(/\r?\n/)
      .map((line) => line.trim())
      .filter((line) => line.length > 0);
  }

  if (Array.isArray(raw)) {
    return raw
      .map((item) => {
        if (typeof item === 'string') {
          return item.trim();
        }
        if (item != null && typeof item === 'object' && !Array.isArray(item)) {
          const o = item as Record<string, unknown>;
          const t = o.message ?? o.text ?? o.label ?? o.description ?? o.title ?? o.name;
          if (typeof t === 'string' && t.trim() !== '') {
            return t.trim();
          }
        }
        if (typeof item === 'number' || typeof item === 'boolean') {
          return String(item);
        }
        return '';
      })
      .filter((line) => line.length > 0);
  }

  return [];
}

function extractNeedUserInputPrompt(record: Record<string, unknown>): string | undefined {
  const errors = record.errors;
  if (!Array.isArray(errors)) {
    return undefined;
  }

  for (const item of errors) {
    if (typeof item !== 'string') {
      continue;
    }
    const s = item.trim();
    if (!stringIndicatesNeedUserInput(s)) {
      continue;
    }

    const marker = 'NEED_USER_INPUT:';
    const markerIndex = s.indexOf(marker);
    if (markerIndex < 0) {
      continue;
    }

    const prompt = s.slice(markerIndex + marker.length).trim();
    if (prompt) {
      return prompt;
    }
  }

  return undefined;
}

/**
 * 工作流 content 表示需要用户补充时（errors 含 NEED_USER_INPUT 键或数组项以 NEED_USER_INPUT 开头），
 * 用 finalPayload.clarification 生成主聊天区文案（非整段 JSON）。
 */
export function formatNeedUserInputClarificationDisplay(content: unknown): string | undefined {
  const record = tryParseObjectRecord(content);
  if (!record || !recordIndicatesNeedUserInput(record)) {
    return undefined;
  }

  const prompt = extractNeedUserInputPrompt(record);
  const lines = extractMissingInformationLines(record);
  const parts: string[] = [];
  if (prompt) {
    parts.push(prompt);
    parts.push('');
  }
  parts.push('如果您继续补充如下信息，我将更好的理解：');
  if (lines.length > 0) {
    parts.push('');
    parts.push(...lines.map((line) => `- ${line}`));
  }
  parts.push('');
  parts.push('确认后我将继续执行 😊');
  return parts.join('\n');
}

export function toMarkdownDisplayText(
  content: unknown,
  options?: { preserveWhitespace?: boolean }
): string | undefined {
  const omitted = formatOmittedDisplay(content);
  if (omitted) {
    return omitted;
  }
  const needUser = formatNeedUserInputClarificationDisplay(content);
  if (needUser) {
    return needUser;
  }

  const plainText = toPlainDisplayText(content, options);
  if (!plainText) {
    return undefined;
  }

  if (content && typeof content === 'object') {
    return ['```json', plainText, '```'].join('\n');
  }

  return plainText;
}

export function toThinkingText(content: unknown): string | undefined {
  const text = toPlainDisplayText(content);
  if (!text) return undefined;
  const singleLine = text.replace(/[\r\n\t]+/g, ' ').replace(/\s{2,}/g, ' ').trim();
  return singleLine.slice(0, 200) || undefined;
}
