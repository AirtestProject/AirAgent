/** 数字员工分类 */
export interface DwCategory {
  id: number;
  name: string;
  sortOrder: number;
  isActive: boolean;
  createdAt: string;
  workerCount?: number;
}

/** 可见范围；`project` 仅兼容历史数据 */
export type DwVisibility = 'private' | 'project' | 'global';

/** 编辑权限：specified=仅指定人员可编辑；project=项目组全员可编辑 */
export type DwEditableBy = 'specified' | 'project';

/** 数字员工业务类型（接口 worker_type） */
export type DwWorkerKind = 'default' | 'skills';

/** 技能类型员工绑定的技能条目 */
export interface DwWorkerSkill {
  skillId: string;
  skillName?: string;
  displayName?: string;
}

/** /agent/digital-worker 的 Im 绑定态 */
export type DwImBindStatus = 'success' | 'binding' | 'failed' | 'unbound';

export const DW_VISIBILITY_OPTIONS: { value: Exclude<DwVisibility, 'project'>; label: string }[] = [
  { value: 'global', label: '全平台所有人' },
  { value: 'private', label: '指定范围' },
];

/** Agent 成员（子 agent） */
export interface DwAgentMember {
  id: string;
  name: string;
  db_id?: string;
  /** 预计算：头像首字母 */
  _initial?: string;
  [key: string]: unknown;
}

/** JWKS 单个密钥条目 */
export interface JwksKey {
  kty: string;
  use?: string;
  alg?: string;
  kid?: string;
  n?: string;
  e?: string;
  [key: string]: unknown;
}

/** 数字员工（含预计算的视图字段） */
export interface DwEvalConfigItem {
  name: string;
  weight: number;
  rules: string[];
}

export interface DwEvalConfig {
  configSnapshot: DwEvalConfigItem[];
  /** 平铺格式（新）*/
  langfusePublicKey?: string;
  langfuseSecretKey?: string;
  /** 嵌套格式（旧）*/
  langfuse?: { publicKey?: string; secretKey?: string };
  template?: number | null;
}

export interface DigitalWorker {
  id: number;
  name: string;
  displayName: string;
  description: string;
  avatar: string;
  category: number | null;
  categoryName: string | null;
  agentUrl?: string;
  /** 数字员工类型：default=默认(Agent URL)，skills=技能类型 */
  workerType?: DwWorkerKind;
  /** 技能类型下的已选技能列表 */
  skills?: DwWorkerSkill[];
  /** 源码仓库地址 */
  gitRepo?: string;
  /** skills 类型启动工具 */
  cli?: 'claudecode' | string;
  samplePrompt: string;
  /** 建议提问列表（接口 suggested_prompts）；@ 召唤非 schema 员工时展示在输入框上方 */
  suggestedPrompts?: string[];
  /** 使用说明书；为空时详情卡片不展示 */
  manual?: string;
  visibility: DwVisibility;
  sortOrder: number;
  isActive: boolean;
  createdAt: string;
  updatedAt: string;
  favoriteCount: number;
  isFavorited: boolean;
  isAvailable: boolean;
  /** 当前用户是否有权编辑/删除此记录（由后端计算） */
  isEditable?: boolean;
  /** Agent 是否在线 */
  isOnline?: boolean;
  groupName: string;
  createdByUsername: string;
  createdBy?: number;
  /** 可见范围：指定项目组名列表 */
  scopeGroupNames?: string[];
  /** 可见范围：指定用户名列表（接口返回对象数组） */
  scopeUsernames?: { username: string; lastName?: string }[];
  /** Agent 详情（suggest 接口返回，包含 inputSchema 等） */
  agentDetail?: {
    inputSchema?: Record<string, unknown>;
    members?: DwAgentMember[];
    [key: string]: unknown;
  };
  /** suggest 接口返回的分区标识：prioritized（常用）/ others（不常用） */
  section?: 'prioritized' | 'others' | string;

  /** 是否已开启接口鉴权（JWT），开启后下发请求需携带有效 token */
  authEnabled?: boolean;
  /** 绑定的 JWT 密钥 id（来自 /agent/jwt/keys），null 表示不绑定 */
  signingKey?: number | null;
  /** 绑定的 JWT 密钥名称，已配置时由接口返回，前端只读展示 */
  signingKeyName?: string | null;
  /** 鉴权公钥（PEM 格式），仅 authEnabled 为 true 时返回 */
  publicKey?: string;
  /** JWKS 文档，仅 authEnabled 为 true 时返回，可下载供 JWT_JWKS_FILE 使用 */
  jwt?: { keys: JwksKey[] };
  /** 编辑权限：specified=仅指定人员可编辑；project=项目组全员可编辑 */
  editableBy?: DwEditableBy;
  /** 编辑权限：指定可编辑用户名列表（接口返回对象数组） */
  editableUsernames?: { username: string; lastName?: string }[];
  /**
   * Im 绑定态（/agent/digital-worker）：
   * success=已绑定，binding=审核中，failed=失败，unbound=未扫码
   */
  status?: DwImBindStatus | string;
  failReason?: string;
  robotUid?: string;
  robotNickname?: string;
  /** 已申请/已绑定的 Im 机器人；null 表示尚未绑定 */
  boundRobot?: DwBoundRobot | null;
  /** 是否官方数字员工（接口 is_official） */
  isOfficial?: boolean;

  // ── 预计算视图字段（normalizeWorker 写入，模板直接读取，不做方法调用）──
  /** agent_url 解析出的类型 */
  _workerType?: 'workflow' | 'team' | null;
  /** 展示成员列表（最多 10 个） */
  _memberList?: DwAgentMember[];
  /** 超出展示上限的成员数量 */
  _memberExtra?: number;
  /** 成员头像颜色 Map（name → hsl 色值） */
  _memberColors?: Record<string, string>;
  /** 预计算：是否有权管理鉴权设置——严格取后端原始 isEditable，不含 admin/创建人兜底 */
  _authManageable?: boolean;
  /** 预计算：绑定 Im 按钮态 */
  _bindImState?: DwBindImState;
  /** 预计算：绑定 Im 按钮文案 */
  _bindImLabel?: string;
  /** 预计算：绑定 Im 按钮 tooltip */
  _bindImTooltip?: string;
  /** 评测配置（含评测标准快照 + Langfuse 凭证 + 来源模板） */
  evalConfig?: DwEvalConfig;
  /** 本周评测当前得分（接口返回） */
  evalCurrentScore?: number | null;
}

/** 评测趋势单周数据 */
export interface DwScoreTrendItem {
  weekIndex: number;
  weekStart: string;
  weekEnd: string;
  score: number | null;
  isCurrent: boolean;
  standardAdjusted: boolean;
}

/** GET /evaluate/weekly-scores/<worker_id>/trend 响应 */
export interface DwScoreTrend {
  workerId: number;
  dateRange: { start: string; end: string };
  sequence: DwScoreTrendItem[];
}

/** 搜索接口返回的项目组条目 */
export interface ScopeGroupOption {
  name: string;
  appName: string;
}

/** 搜索接口返回的用户条目 */
export interface ScopeUserOption {
  username: string;
  firstName?: string;
  lastName?: string;
}

/** /api/group-user 接口返回的用户记录 */
export interface GroupUser {
  id: number;
  roleDisplay: string;
  username: string;
  role: string;
  group: number;
  user: {
    id: number;
    username: string;
    firstName: string;
    lastName: string;
  };
}

/** 数字员工列表分页响应 */
export interface DigitalWorkerListResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: DigitalWorker[];
}

/** 收藏 toggle 响应 */
export interface ToggleFavoriteResponse {
  isFavorited: boolean;
  favoriteCount: number;
}

/** 召唤记录响应 */
export interface SessionDwResponse {
  id: number;
  digitalWorker: number;
  updatedAt: string;
  createdBy: number;
  workerName: string;
  workerDisplayName: string;
  workerDescription: string;
  workerAvatar: string;
  workerSamplePrompt: string;
}

/** 数字员工已绑定/审核中的 Im 机器人 */
export interface DwBoundRobot {
  robotId?: number;
  /** 兼容 bound_robot.id */
  id?: number;
  robotUid?: string;
  robotNickname?: string;
  status?: DwImBindStatus | string;
  failReason?: string;
  /** 兼容旧字段 robot_status */
  robotStatus?: string;
}

/** 详情字段可能在 worker 顶层，也可能在 bound_robot 内 */
export function hydrateBoundRobot(worker: DigitalWorker): DwBoundRobot | null {
  const nested = worker.boundRobot;
  const robotUid = (nested?.robotUid || worker.robotUid || '').trim();
  const robotNickname = (nested?.robotNickname || worker.robotNickname || '').trim();
  const failReason = (nested?.failReason ?? worker.failReason ?? '').trim();
  const status = nested?.status || nested?.robotStatus || worker.status;
  const robotId = nested?.robotId ?? nested?.id;
  if (!nested && !robotUid && !robotId && !status) return null;
  return {
    ...(nested || {}),
    robotId,
    robotUid,
    robotNickname,
    failReason,
    status,
  };
}

/** 拉机器人详情：robot_id / id 优先，否则用 robot_uid */
export function resolveBoundRobotKey(bound: DwBoundRobot | null | undefined): string | number | null {
  const id = bound?.robotId ?? bound?.id;
  if (id) return Number(id);
  const uid = (bound?.robotUid || '').trim();
  return uid || null;
}

/** @ 非 schema 员工时，建议浮层第一条固定文案 */
export const DW_PROMPT_HINT_INTRO = '介绍一下你的能力，以及如何高效的使用你';

/**
 * 输入框上方提示浮层的可点文案：
 * 第一条固定为能力介绍；其后 suggested_prompts 按原序去空去重；非空 sample_prompt 垫底。
 */
export function buildPromptHintTexts(
  suggestedPrompts?: string[] | null,
  samplePrompt?: string | null
): string[] {
  const seen = new Set<string>([DW_PROMPT_HINT_INTRO]);
  const out: string[] = [DW_PROMPT_HINT_INTRO];
  for (const raw of suggestedPrompts ?? []) {
    if (typeof raw !== 'string') continue;
    const text = raw.trim();
    if (!text || seen.has(text)) continue;
    seen.add(text);
    out.push(text);
  }
  const sample = (samplePrompt || '').trim();
  if (sample && !seen.has(sample)) out.push(sample);
  return out;
}

export function boundRobotToDetail(bound: DwBoundRobot, hintStatus: string): ImRobotDetail {
  return {
    id: Number(bound.robotId || bound.id || 0),
    robotUid: bound.robotUid || '',
    nickname: bound.robotNickname || '',
    status: hintStatus,
  };
}

/** 卡片「绑定机器人」按钮预计算态 */
export type DwBindImState = 'unbound' | 'reviewing' | 'bound' | 'failed';

/** 从员工详情/列表项解析 Im 绑定态 */
export function resolveImBindStatus(
  worker: Pick<DigitalWorker, 'status' | 'boundRobot'>
): DwImBindStatus {
  const raw = String(worker.status || worker.boundRobot?.status || worker.boundRobot?.robotStatus || 'unbound').toLowerCase();
  if (raw === 'success' || raw === 'published' || raw === 'publish') return 'success';
  if (raw === 'binding' || raw === 'online') return 'binding';
  if (raw === 'failed') return 'failed';
  return 'unbound';
}

/** 扫码入驻状态机（推进顺序） */
export type ImOnboardingStatus =
  | 'PENDING_SCAN'
  | 'CREATED'
  | 'PERMISSION_APPLYING'
  | 'CALLBACK_CONFIGURING'
  | 'CALLBACK_CONFIGURED'
  | 'PUBLISH_PENDING'
  | 'PUBLISHED'
  | string;

/** GET /Im-worker/robots/{id} 的 latest_onboarding（HttpClient 已驼峰化） */
export interface ImOnboardingRecord {
  uuid: string;
  status: ImOnboardingStatus;
  qrcodeExpiredAt?: string;
  scannedAt?: string;
  permissionAppliedAt?: string;
  callbackConfiguredAt?: string;
  publishSubmittedAt?: string;
  publishedAt?: string;
  createdAt?: string;
  updatedAt?: string;
  onboardedRobotId?: number;
  onboardedRobotNickname?: string;
  initiatorEmail?: string;
  initiatorName?: string;
  /** 审核人（若后端后续下发） */
  reviewerName?: string;
  approverName?: string;
}

/** GET /Im-worker/robots/{id} 响应（HttpClient 已驼峰化） */
export interface ImRobotDetail {
  id: number;
  robotUid: string;
  nickname: string;
  status: string;
  workerId?: number;
  workerName?: string;
  createdAt?: string;
  updatedAt?: string;
  publishedAt?: string;
  disabledAt?: string | null;
  latestOnboarding?: ImOnboardingRecord | null;
  onboardingRecords?: ImOnboardingRecord[] | null;
  /** 机器人可见范围（邮箱列表；机器人账号由配置的邮箱后缀识别） */
  effectiveViewScope?: string[] | null;
}

/** GET /Im-worker/published-robots?group_name= 响应条目（HttpClient 已驼峰化） */
export interface ImPublishedRobot {
  robotUid: string;
  nickname: string;
  robotEmail?: string;
  workerId: number;
  workerName: string;
}

/** 申请 Im 机器人绑定二维码的默认有效期（秒） */
export const IM_WORKER_QRCODE_EXPIRE_SECONDS = 600;

/** GET /Im-worker/onboard/scope-options 部门树节点（HttpClient 已驼峰化） */
export interface ImScopeDepartment {
  deptId: string;
  name: string;
  level: number;
  selectable: boolean;
  source: string;
  children: ImScopeDepartment[];
}

/** GET /Im-worker/onboard/scope-options 响应（HttpClient 已驼峰化） */
export interface ImOnboardScopeOptions {
  departments: ImScopeDepartment[];
  complete: boolean;
  warnings: string[];
  warningMessage: string;
  /** 默认勾选的部门 id */
  defaultSelectedDeptIds: string[];
}

/** POST /Im-worker/onboard/qrcode 响应（HttpClient 已驼峰化） */
export interface ImWorkerOnboardQrcode {
  uuid: string;
  qrcodeContent: string;
  qrcodeExpiredAt: string;
}

/** POST /agent/digital-worker/generate-doc 请求（HttpClient 会转 snake_case） */
export interface DwGenerateDocRequest {
  name: string;
  id?: number;
  currentDoc?: string;
  agentUrl?: string;
  authEnabled?: boolean;
  groupName?: string;
  signingKey?: number;
  skills?: { skillId: string; skillName?: string }[];
}

/** POST /agent/digital-worker/generate-doc 响应（HttpClient 已驼峰化） */
export interface DwGenerateDocResponse {
  success: boolean;
  doc?: string;
  errorCode?: string;
  message?: string;
}

/** 数字员工列表页缓存快照（跨路由保留筛选/分页；列表数据切回后重拉） */
export interface DigitalWorkerListSnapshot {
  groupName: string;
  activeCategoryName: string | null;
  searchText: string;
  appliedSearchText: string;
  showFavoritesOnly: boolean;
  showCallableOnly: boolean;
  showInGroupOnly: boolean;
  showMineOnly: boolean;
  showOfficialOnly: boolean;
  ordering: 'default' | 'hottest' | 'newest';
  filterGroups: string[];
  filterPublishers: string[];
  filterPublisherDisplayMap: Record<string, string>;
  filterOnlineStatus: boolean | null;
  filterCallableStatus: boolean | null;
  currentPage: number;
  recentCollapsed: boolean;
}

/** 数字员工组成员（expert-teams 返回的成员结构） */
export interface DwWorkerGroupMember {
  id: number;
  name: string;
  displayName: string;
  /** 成员顺序；本地从数字员工列表构造的快照可能没有 */
  sortOrder?: number;
  /** 数据源 expert-teams 不返回头像，为空时使用默认头像 */
  avatar?: string;
  /** 数据源 expert-teams 不返回分类 */
  categoryName?: string | null;
}

/** 数字员工组：把若干数字员工归为一组 */
export interface DwWorkerGroup {
  id: number;
  /** 对外团队标识，后端生成 */
  teamId: string;
  title: string;
  description: string;
  /** 所属项目组 id */
  group: number;
  /** 归属项目组名 */
  groupName: string;
  isActive: boolean;
  isEditable: boolean;
  createdBy: number;
  createdByUsername: string;
  createdAt: string;
  updatedAt: string;
  members: DwWorkerGroupMember[];
}

/** 数字员工组列表分页响应 */
export interface DwWorkerGroupListResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: DwWorkerGroup[];
}

/** 新建 / 编辑数字员工组的入参 */
export interface DwWorkerGroupInput {
  title: string;
  description: string;
  members: DwWorkerGroupMember[];
}
