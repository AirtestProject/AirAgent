import { SessionRunSkillRef, SessionRunWorkerRef } from '../../services/chat/agent-chat-state.service';

function extractItems(res: unknown): unknown[] {
  if (Array.isArray(res)) {
    return res;
  }
  if (res && typeof res === 'object') {
    const o = res as Record<string, unknown>;
    if (Array.isArray(o.results)) {
      return o.results;
    }
    if (Array.isArray(o.items)) {
      return o.items;
    }
    if (Array.isArray(o.data)) {
      return o.data;
    }
  }
  return [];
}

function readString(v: unknown): string {
  return typeof v === 'string' ? v.trim() : '';
}

function skillRefsFromUnknownSkills(skills: unknown): SessionRunSkillRef[] {
  if (!Array.isArray(skills)) {
    return [];
  }
  const out: SessionRunSkillRef[] = [];
  for (const raw of skills) {
    if (!raw || typeof raw !== 'object') {
      continue;
    }
    const s = raw as Record<string, unknown>;
    const skillId = readString(s.skillId ?? s.skill_id ?? s.id ?? s._id);
    if (!skillId) {
      continue;
    }
    const skillName = readString(s.skillName ?? s.skill_name ?? s.name ?? s.displayName ?? s.display_name);
    const defaultMount = (s.defaultMount ?? s.default_mount) as boolean | undefined;
    const ref: SessionRunSkillRef = { skillId };
    if (skillName) ref.skillName = skillName;
    if (defaultMount != null) ref.defaultMount = defaultMount;
    out.push(ref);
  }
  return out;
}

/**
 * 解析后端 digital_workers 数组为 SessionRunWorkerRef[]
 * HttpClient 会将 snake_case 转 camelCase，所以同时兼容 display_name / displayName 等写法。
 */
function workerRefsFromUnknown(list: unknown): SessionRunWorkerRef[] {
  if (!Array.isArray(list)) {
    return [];
  }
  const out: SessionRunWorkerRef[] = [];
  for (const raw of list) {
    if (!raw || typeof raw !== 'object') {
      continue;
    }
    const w = raw as Record<string, unknown>;
    const name = readString(w.name);
    const displayName = readString(w.displayName ?? w.display_name);
    if (!name && !displayName) {
      continue;
    }
    const ref: SessionRunWorkerRef = { name: name || displayName };
    if (displayName) ref.displayName = displayName;
    const agentUrl = readString(w.agentUrl ?? w.agent_url);
    if (agentUrl) ref.agentUrl = agentUrl;
    const description = readString(w.description);
    if (description) ref.description = description;
    out.push(ref);
  }
  return out;
}

/**
 * 后端单条形如：
 * run_id, skills_file_urls[{ skill_id, skill_name, url, ... }]
 * HttpClient 会转为 camelCase：runId, skillsFileUrls
 */
function collectSessionFunctionSkills(row: Record<string, unknown>): SessionRunSkillRef[] {
  return skillRefsFromUnknownSkills(row.skillsFileUrls ?? row.skills_file_urls);
}

/**
 * 将单条接口记录解析为 runId + skill 列表（兼容多种后端字段命名）
 */
export function parseSessionFunctionRow(raw: unknown): { runId: string; skills: SessionRunSkillRef[] } | null {
  if (!raw || typeof raw !== 'object') {
    return null;
  }
  const row = raw as Record<string, unknown>;
  const runId = readString(row.runId ?? row.run_id ?? row.workflowRunId ?? row.workflow_run_id);
  if (!runId) {
    return null;
  }

  const skills = collectSessionFunctionSkills(row);
  return { runId, skills };
}

/**
 * 将单条接口记录解析为 runId + worker 列表（兼容多种后端字段命名）
 */
export function parseSessionFunctionWorkerRow(raw: unknown): { runId: string; workers: SessionRunWorkerRef[] } | null {
  if (!raw || typeof raw !== 'object') {
    return null;
  }
  const row = raw as Record<string, unknown>;
  const runId = readString(row.runId ?? row.run_id ?? row.workflowRunId ?? row.workflow_run_id);
  if (!runId) {
    return null;
  }
  const workers = workerRefsFromUnknown(row.digitalWorkers ?? row.digital_workers);
  const teams = row.expertTeamSnapshot ?? row.expert_team_snapshot;
  if (Array.isArray(teams)) {
    for (const item of teams) {
      if (!item || typeof item !== 'object') continue;
      const team = item as Record<string, unknown>;
      const teamId = readString(team.teamId ?? team.team_id);
      const title = readString(team.title);
      if (teamId && title) workers.push({ name: teamId, teamId, displayName: title });
    }
  }
  return { runId, workers };
}

/**
 * GET /agent/session-function 响应 → 按 workflow runId 分组的 skill 列表
 */
export function groupSessionSkillsByRunId(res: unknown): Record<string, SessionRunSkillRef[]> {
  const out: Record<string, SessionRunSkillRef[]> = {};
  for (const item of extractItems(res)) {
    const parsed = parseSessionFunctionRow(item);
    if (!parsed || !parsed.skills.length) {
      continue;
    }
    if (!out[parsed.runId]) {
      out[parsed.runId] = [];
    }
    for (const s of parsed.skills) {
      if (!out[parsed.runId].some((x) => x.skillId === s.skillId)) {
        out[parsed.runId].push({ ...s });
      }
    }
  }
  return out;
}

/**
 * GET /agent/session-function 响应 → 按 workflow runId 分组的 digital worker 列表
 */
export function groupSessionWorkersByRunId(res: unknown): Record<string, SessionRunWorkerRef[]> {
  const out: Record<string, SessionRunWorkerRef[]> = {};
  for (const item of extractItems(res)) {
    const parsed = parseSessionFunctionWorkerRow(item);
    if (!parsed || !parsed.workers.length) {
      continue;
    }
    if (!out[parsed.runId]) {
      out[parsed.runId] = [];
    }
    for (const w of parsed.workers) {
      if (!out[parsed.runId].some((x) => x.name === w.name)) {
        out[parsed.runId].push({ ...w });
      }
    }
  }
  return out;
}

/**
 * GET /agent/session-function 响应 → 按 workflow runId 提取 createdByUsername
 * 仅保留有值的条目
 */
export function groupCreatedByUsernameByRunId(res: unknown): Record<string, string> {
  const out: Record<string, string> = {};
  for (const item of extractItems(res)) {
    if (!item || typeof item !== 'object') continue;
    const row = item as Record<string, unknown>;
    const runId = readString(row.runId ?? row.run_id ?? row.workflowRunId ?? row.workflow_run_id);
    if (!runId) continue;
    const username = readString(row.createdByUsername ?? row.created_by_username);
    if (username) {
      out[runId] = username;
    }
  }
  return out;
}
