/**
 * 官网「资源中心 -> Im机器人」配置与项目共享感知规则类型契约（028-Im-bot-settings）。
 * 后端 REST 返回 snake_case，经 HttpClientService 自动映射为 camelCase。
 */

export type ReadinessState = 'ready' | 'not_ready' | 'unknown';

export type AwarenessMissingItem =
  | 'project_invalid'
  | 'readiness_not_ready'
  | 'readiness_unknown'
  | 'no_effective_rule';

export interface ReadinessStatus {
  state: ReadinessState;
  reason?: string | null;
  provider: string;
}

export interface ApplyWhitelistResult {
  ok: boolean;
  status: 'waiting' | 'failed';
  message: string;
  failureReason?: string | null;
}

export interface ProjectSummary {
  id: number;
  name: string;
  canManage?: boolean;
}

export interface RuleCountSummary {
  enabled: number;
  total: number;
}

export interface ImBotGroupItem {
  imSessionId: string;
  name: string | null;
  project: ProjectSummary;
  awarenessEnabled: boolean;
  projectRuleRefCount: RuleCountSummary;
  groupRuleCount: RuleCountSummary;
  readiness: ReadinessStatus;
  canConfigure: boolean;
}

export interface ImBotGroupsResponse {
  project: ProjectSummary | null;
  groups: ImBotGroupItem[];
}

export interface GroupAwarenessRule {
  id: number;
  description: string;
  enabled: boolean;
  priority: number;
  createdAt?: string;
}

export interface ProjectSharedRule {
  id: number;
  description: string;
  enabled: boolean;
  priority: number;
  projectId?: number;
  createdAt?: string;
  referenceGroupCount?: number;
  referenced?: boolean;
}

export interface ProjectRuleReferenceItem {
  projectRule: ProjectSharedRule;
  referenced: boolean;
  localEnabled: boolean;
  effective: boolean;
}

export interface GroupConfigDetail {
  imSessionId: string;
  name: string | null;
  project: ProjectSummary;
  awarenessEnabled: boolean;
  readiness: ReadinessStatus;
  groupRules: GroupAwarenessRule[];
  projectRuleRefs: ProjectRuleReferenceItem[];
  availableProjectRules: ProjectSharedRule[];
  canManageGroup: boolean;
  canManageProjectRules: boolean;
  missing: AwarenessMissingItem[];
}

export interface ProjectRulesListResponse {
  project: ProjectSummary;
  rules: ProjectSharedRule[];
  canManage: boolean;
}

export interface ReferencingGroupBrief {
  imSessionId: string;
  name: string | null;
}

export interface ProjectRuleImpactResponse {
  projectRuleId: number;
  referencingGroupCount: number;
  referencingGroups: ReferencingGroupBrief[];
}

export interface RuleFormPayload {
  description: string;
  enabled?: boolean;
  priority: number;
}

export type ImBotSubView = 'groups' | 'project-rules';
