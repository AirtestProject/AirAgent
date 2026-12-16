/**
 * 统一前缀解析器 —— 同时处理 @worker 和 /skill Token
 *
 * 文本格式：`@专家A @专家B /skill1 /skill2 用户消息...`
 * @ 和 / Token 可以任意顺序排列，均视为前缀。
 *
 * Worker displayName 可能含空格（如 " Spec 全流程review助手"），
 * 解析时基于已知 worker 列表做贪心匹配，而非依赖空格分隔。
 */

export type PrefixTokenType = 'worker' | 'skill';

export interface PrefixToken {
  type: PrefixTokenType;
  raw: string; // 含分隔符的原始片段，如 "@测试用例专家 "
  name: string; // 不含 @/ 前缀的名称，如 "测试用例专家"
  id: string | null; // skill: skillId; worker: workerId 的字符串形式
  valid: boolean;
}

export interface SkillRef {
  skillId: string;
  skillName: string;
}

export interface WorkerRef {
  workerId: number;
  displayName: string;
}

export interface ParsedInputPrefix {
  tokens: PrefixToken[];
  body: string;
  selectedSkillIds: string[];
  selectedWorkerNames: string[];
  /** 去掉有效前缀后的纯消息文本（用于 WS task_description） */
  messageText: string;
}

/**
 * /skill Token 的正则（skill 名称不含空格）
 */
const LEADING_SKILL_TOKEN_RE = /^\/([^\s@\/]+)\s+/;

/**
 * 尝试从文本开头匹配一个 @ worker Token。
 * 基于已知 worker 列表做贪心匹配（优先匹配最长的名称），支持含空格的 displayName。
 * 返回 [raw, name] 或 null。
 */
function matchLeadingWorkerToken(text: string, workerNames: string[]): [string, string] | null {
  if (!text.startsWith('@')) return null;
  const afterAt = text.slice(1);
  // workerNames 已按长度降序排列，优先匹配最长的
  for (const name of workerNames) {
    if (afterAt.startsWith(name)) {
      const afterName = afterAt.slice(name.length);
      // Token 后必须跟空格或到达末尾
      if (afterName.length === 0 || /^\s/.test(afterName)) {
        const raw = `@${name}` + (afterName.length > 0 ? afterName.match(/^\s+/)![0] : '');
        return [raw, name];
      }
    }
  }
  // 兜底：匹配不含空格的未知 @Token
  const fallback = /^@([^\s@\/]+)\s+/.exec(text);
  if (fallback) return [fallback[0], fallback[1]];
  return null;
}

/**
 * 解析输入文本的前缀 Token（@worker + /skill），支持任意顺序混排。
 */
export function parseInputPrefix(text: string, skills: SkillRef[], workers: WorkerRef[]): ParsedInputPrefix {
  const skillMap = new Map(skills.map((s) => [s.skillName.toLowerCase(), s]));
  const workerMap = new Map(workers.map((w) => [w.displayName, w]));
  // 按 displayName 长度降序，优先匹配最长的
  const workerNames = workers.map((w) => w.displayName).sort((a, b) => b.length - a.length);

  const tokens: PrefixToken[] = [];
  let remaining = text ?? '';

  while (remaining.length > 0) {
    // 尝试匹配 /skill
    const skillMatch = LEADING_SKILL_TOKEN_RE.exec(remaining);
    if (skillMatch) {
      const raw = skillMatch[0];
      const name = skillMatch[1];
      const skill = skillMap.get(name.toLowerCase());
      tokens.push({
        type: 'skill',
        raw,
        name,
        id: skill?.skillId ?? null,
        valid: !!skill,
      });
      remaining = remaining.slice(raw.length);
      continue;
    }

    // 尝试匹配 @worker
    const workerMatch = matchLeadingWorkerToken(remaining, workerNames);
    if (workerMatch) {
      const [raw, name] = workerMatch;
      const worker = workerMap.get(name);
      tokens.push({
        type: 'worker',
        raw,
        name,
        id: worker ? String(worker.workerId) : null,
        valid: !!worker,
      });
      remaining = remaining.slice(raw.length);
      continue;
    }

    // 既不是 /skill 也不是 @worker，停止解析
    break;
  }

  const selectedSkillIds = uniqueStrings(tokens.filter((t) => t.type === 'skill' && t.valid).map((t) => t.id!));
  const selectedWorkerNames = uniqueStrings(tokens.filter((t) => t.type === 'worker' && t.valid).map((t) => t.name));

  // messageText：去掉所有有效前缀 Token 后的文本
  const messageText =
    tokens
      .filter((t) => !t.valid)
      .map((t) => t.raw)
      .join('') + remaining;

  return {
    tokens,
    body: remaining,
    selectedSkillIds,
    selectedWorkerNames,
    messageText,
  };
}

/**
 * 重建前缀文本：根据选中的 skill 和 worker，在已有文本基础上增减前缀 Token。
 */
export function rebuildInputPrefix(
  text: string,
  selectedSkillIds: string[],
  selectedWorkerNames: string[],
  skills: SkillRef[],
  workers: WorkerRef[]
): string {
  const parsed = parseInputPrefix(text, skills, workers);

  const skillMap = new Map(skills.map((s) => [s.skillId, s]));
  const workerMap = new Map(workers.map((w) => [w.displayName, w]));

  const selectedSkillSet = new Set(selectedSkillIds);
  const selectedWorkerSet = new Set(selectedWorkerNames);

  const preservedSkills = new Set<string>();
  const preservedWorkers = new Set<string>();
  const prefixParts: string[] = [];

  // 保留现有有效 Token 的顺序
  for (const token of parsed.tokens) {
    if (!token.valid) {
      prefixParts.push(token.raw);
      continue;
    }
    if (token.type === 'worker') {
      if (!selectedWorkerSet.has(token.name) || preservedWorkers.has(token.name)) continue;
      const worker = workerMap.get(token.name);
      if (!worker) continue;
      prefixParts.push(`@${worker.displayName} `);
      preservedWorkers.add(token.name);
    } else {
      if (!selectedSkillSet.has(token.id!) || preservedSkills.has(token.id!)) continue;
      const skill = skillMap.get(token.id!);
      if (!skill) continue;
      prefixParts.push(`/${skill.skillName} `);
      preservedSkills.add(token.id!);
    }
  }

  // 添加新选中但不在现有 Token 中的 worker
  for (const workerName of selectedWorkerNames) {
    if (preservedWorkers.has(workerName)) continue;
    const worker = workerMap.get(workerName);
    if (!worker) continue;
    prefixParts.push(`@${worker.displayName} `);
    preservedWorkers.add(workerName);
  }

  // 添加新选中但不在现有 Token 中的 skill
  for (const skillId of selectedSkillIds) {
    if (preservedSkills.has(skillId)) continue;
    const skill = skillMap.get(skillId);
    if (!skill) continue;
    prefixParts.push(`/${skill.skillName} `);
    preservedSkills.add(skillId);
  }

  return prefixParts.join('') + parsed.body;
}

function uniqueStrings(values: string[]): string[] {
  const seen = new Set<string>();
  const result: string[] = [];
  for (const v of values) {
    if (!v || seen.has(v)) continue;
    seen.add(v);
    result.push(v);
  }
  return result;
}
