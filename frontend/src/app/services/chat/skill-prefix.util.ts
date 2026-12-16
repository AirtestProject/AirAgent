export interface SkillPrefixSkill {
  skillId: string;
  skillName: string;
}

export interface ParsedSkillPrefixToken {
  raw: string;
  name: string;
  skillId: string | null;
  valid: boolean;
}

export interface ParsedSkillPrefix {
  tokens: ParsedSkillPrefixToken[];
  body: string;
  selectedSkillIds: string[];
  messageText: string;
}

// ========== 联合前缀解析（/skill + @worker）==========

export interface ParsedMessagePrefixToken {
  raw: string;
  name: string;
  type: 'skill' | 'worker';
  valid: boolean;
}

export interface ParsedMessagePrefix {
  tokens: ParsedMessagePrefixToken[];
  body: string;
}

/**
 * 联合解析消息前缀：按顺序贪心匹配 /skill 和 @worker token。
 * @param text 原始消息文本
 * @param skills 可用 skill 列表
 * @param workerNames 已召唤 worker 的 displayName 列表（按长度降序排列以支持含空格名称贪心匹配）
 */
export function parseMessagePrefix(text: string, skills: SkillPrefixSkill[], workerNames: string[]): ParsedMessagePrefix {
  const skillMap = new Map(skills.map((s) => [s.skillName.toLowerCase(), s]));
  const workerNameSet = new Set(workerNames);
  const workerNamesSorted = [...workerNameSet].sort((a, b) => b.length - a.length);

  const tokens: ParsedMessagePrefixToken[] = [];
  let remaining = text ?? '';
  let matched = true;

  while (matched && remaining.length > 0) {
    matched = false;

    // 尝试匹配 /skill
    const skillMatch = /^\/([^\s@\/]+)\s*/.exec(remaining);
    if (skillMatch) {
      const raw = skillMatch[0];
      const name = skillMatch[1];
      tokens.push({ type: 'skill', raw, name, valid: !!skillMap.get(name.toLowerCase()) });
      remaining = remaining.slice(raw.length);
      matched = true;
      continue;
    }

    // 尝试匹配 @worker（贪心匹配已知含空格名称）
    if (remaining.startsWith('@')) {
      const afterAt = remaining.slice(1);
      let found = false;
      for (const wName of workerNamesSorted) {
        if (afterAt.startsWith(wName)) {
          const afterName = afterAt.slice(wName.length);
          if (afterName.length === 0 || /^\s/.test(afterName)) {
            const wsMatch = afterName.match(/^\s+/);
            const ws = wsMatch ? wsMatch[0] : '';
            const raw = `@${wName}${ws}`;
            tokens.push({ type: 'worker', raw, name: wName, valid: true });
            remaining = remaining.slice(raw.length);
            matched = true;
            found = true;
            break;
          }
        }
      }
      if (found) continue;

      // 兜底：不含空格的 @Token
      const fallback = /^@([^\s@\/]+)\s*/.exec(remaining);
      if (fallback) {
        const raw = fallback[0];
        const name = fallback[1];
        tokens.push({ type: 'worker', raw, name, valid: workerNameSet.has(name) });
        remaining = remaining.slice(raw.length);
        matched = true;
        continue;
      }
    }
  }

  return { tokens, body: remaining };
}

/**
 * 剥离文本前部所有「已完成」的前缀 Token（/skill、@worker），返回剩余文本。
 * 仅当 Token 后跟着空白才视为已完成；末尾不带空格的 `/xxx`、`@xxx` 视为
 * 用户正在输入的 query，不被剥离。已知 worker（含空格 displayName）按长度
 * 降序贪心匹配，正好位于文本末尾时也视为已完成。
 *
 * 005-embed-composer-parity：共享编辑器 `/`、`@` 菜单触发上下文探测
 * （沉淀自 agno-agent-chat-input 的同名私有方法，供跨页复用）。
 */
export function stripCompletedPrefixTokens(text: string, workerNames: string[]): string {
  const workerNameSet = new Set(workerNames);
  const workerNamesSorted = [...workerNameSet].sort((a, b) => b.length - a.length);
  let remaining = text ?? '';
  let matched = true;

  while (matched && remaining.length > 0) {
    matched = false;

    // /skill —— 必须后跟至少一个空格才视为已完成
    const skillMatch = /^\/[^\s@\/]+\s+/.exec(remaining);
    if (skillMatch) {
      remaining = remaining.slice(skillMatch[0].length);
      matched = true;
      continue;
    }

    // @worker（已知名称贪心匹配，支持含空格 displayName）
    if (remaining.startsWith('@')) {
      const afterAt = remaining.slice(1);
      for (const wName of workerNamesSorted) {
        if (afterAt.startsWith(wName)) {
          const afterName = afterAt.slice(wName.length);
          if (/^\s/.test(afterName)) {
            const wsMatch = afterName.match(/^\s+/);
            remaining = afterName.slice(wsMatch ? wsMatch[0].length : 0);
            matched = true;
            break;
          }
          // worker name 正好在末尾（无后续字符）——也视为已完成
          if (afterName.length === 0) {
            remaining = '';
            matched = true;
            break;
          }
        }
      }
      if (matched) continue;

      // 兜底：不含空格的未知 @Token —— 必须后跟至少一个空格才视为已完成
      const fallback = /^@([^\s@\/]+)\s+/.exec(remaining);
      if (fallback) {
        remaining = remaining.slice(fallback[0].length);
        matched = true;
        continue;
      }
    }
  }

  return remaining;
}

// ========== 原有 /skill 专用解析（保持向后兼容）==========

const LEADING_SKILL_TOKEN_RE = /^\/([^\s\/]+)\s*/;

export function parseSkillPrefix(text: string, skills: SkillPrefixSkill[]): ParsedSkillPrefix {
  const skillMap = new Map(skills.map((skill) => [skill.skillName.toLowerCase(), skill]));
  const tokens: ParsedSkillPrefixToken[] = [];
  let remaining = text ?? '';
  let match = LEADING_SKILL_TOKEN_RE.exec(remaining);

  while (match) {
    const raw = match[0];
    const name = match[1];
    const skill = skillMap.get(name.toLowerCase());

    tokens.push({
      raw,
      name,
      skillId: skill?.skillId ?? null,
      valid: !!skill,
    });

    remaining = remaining.slice(raw.length);
    match = LEADING_SKILL_TOKEN_RE.exec(remaining);
  }

  const selectedSkillIds = unique(tokens.filter((token) => token.valid).map((token) => token.skillId!));
  const messageText =
    tokens
      .filter((token) => !token.valid)
      .map((token) => token.raw)
      .join('') + remaining;

  return {
    tokens,
    body: remaining,
    selectedSkillIds,
    messageText,
  };
}

export function rebuildSkillPrefix(text: string, selectedSkillIds: string[], skills: SkillPrefixSkill[]): string {
  const parsed = parseSkillPrefix(text, skills);
  const skillMap = new Map(skills.map((skill) => [skill.skillId, skill]));
  const selectedIdSet = new Set(selectedSkillIds);
  const preservedSelectedIds = new Set<string>();
  const prefixParts: string[] = [];

  for (const token of parsed.tokens) {
    if (!token.valid) {
      prefixParts.push(token.raw);
      continue;
    }

    const skillId = token.skillId!;
    if (!selectedIdSet.has(skillId) || preservedSelectedIds.has(skillId)) {
      continue;
    }

    const skill = skillMap.get(skillId);
    if (!skill) {
      continue;
    }

    prefixParts.push(`/${skill.skillName} `);
    preservedSelectedIds.add(skillId);
  }

  for (const skillId of selectedSkillIds) {
    if (preservedSelectedIds.has(skillId)) {
      continue;
    }

    const skill = skillMap.get(skillId);
    if (!skill) {
      continue;
    }

    prefixParts.push(`/${skill.skillName} `);
    preservedSelectedIds.add(skillId);
  }

  return prefixParts.join('') + parsed.body;
}

function unique(values: string[]): string[] {
  const seen = new Set<string>();
  const result: string[] = [];

  for (const value of values) {
    if (!value || seen.has(value)) {
      continue;
    }
    seen.add(value);
    result.push(value);
  }

  return result;
}
