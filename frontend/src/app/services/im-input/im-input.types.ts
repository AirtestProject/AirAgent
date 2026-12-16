/**
 * 半屏输入框技能 / 数字员工选择器（003-halfscreen-input-selector）跨层共享类型。
 * 字段对齐 specs/003-halfscreen-input-selector/data-model.md；HTTP 层经
 * UtilsService.transKeys 做 snake_case ↔ camelCase 转换，故此处字段为 camelCase。
 * 会话 id/type 服务端权威（签名上下文），前端不感知——仅透传 input-compose 端点响应。
 */

export type ChipKind = 'skill' | 'worker';

/**
 * 技能可选项。来源（004-halfscreen-selector-dropdown）：主页现成接口
 * `GET /agent/skills-enabled?group_name=<会话项目组>` → EnabledSkill[]，
 * 经 mapEnabledSkills 映射并过滤 defaultMount falsy（含 undefined，手动技能，对齐主页手动桶）。
 */
export interface SkillOption {
  /** 技能唯一标识（skill_id，去重键与序列化权威映射键） */
  skillId: string;
  /** 技能标识名（序列化 `/skillName` 的展示近似；权威映射在服务端组装） */
  skillName: string;
  /** 展示名（列表显示，缺省回落 skillName） */
  displayName: string;
  description?: string;
}

/**
 * 数字员工可选项。来源（004-halfscreen-selector-dropdown）：主页现成接口
 * `GET /agent/digital-worker/suggest?group_name=<会话项目组>` → DigitalWorker[]，
 * 经 mapSuggestWorkers 映射（全量，不过滤离线，对齐主页 suggest）。
 */
export interface WorkerOption {
  /** 员工唯一标识（DigitalWorker.name 字符串，去重键） */
  id: string;
  /** 内部名 */
  name: string;
  /** 展示名（序列化 `@displayName`） */
  displayName: string;
  description?: string;
  /** 头像（005-embed-composer-parity：`@` 菜单条目展示） */
  avatar?: string;
  /** 在线状态；false 不进入 `@` 菜单（映射层已过滤，此处兜底） */
  isOnline?: boolean;
  /** 结构化参数 schema；非空 ⇒ 结构化参数型员工（FR-012，单独召唤限制） */
  inputSchema?: Record<string, unknown>;
  /** 分组（others 分隔线 / prioritized 高亮） */
  section?: string;
}

/** 已选 chip：signalStore 有序集合中的单元（按加入顺序稳定保留）。
 *  与后端 ChipSelection 契约（kind/ref/label）对齐（contracts/embed-composer-api.yaml）。 */
export interface ChipSelection {
  kind: ChipKind;
  /** 引用键：skill=skillId，worker=员工标识（去重键 kind+ref） */
  ref: string;
  /** chip 展示文本：skill=skillName，worker=displayName */
  label: string;
}

/** SelectionToken 为 ChipSelection 的别名（data-model 命名，四方共享同一结构） */
export type SelectionToken = ChipSelection;

/**
 * POST /input-compose/ 请求体（005-embed-composer-parity 向后兼容扩展）：
 * 可选自由文本 text（大输入框原文，含 /skill、@worker token）+ 有序选择集，
 * 二者至少其一非空（后端对象级校验）。
 */
export interface InputComposeRequest {
  text?: string;
  selections?: ChipSelection[];
}

/**
 * 组合草稿（005-embed-composer-parity，data-model ComposerDraft）：
 * 大输入框自由文本 + 有序选择标记 + 发送态；发送后即弃。
 */
export interface ComposerDraft {
  /** 大输入框自由文本（含 /skill、@worker token 原文） */
  text: string;
  /** 有序选择集（单一事实源，四方同步） */
  selections: ChipSelection[];
  /** 发送进行中（防重复提交） */
  sending: boolean;
}

/**
 * POST /input-compose/ 响应：复用既有 SummonResult 形状。
 * sessionId/sessionType 取自服务端签名上下文（前端不感知来源）。
 */
export interface InputComposeResponse {
  sessionId: string;
  /** 1=单聊 3=群聊 */
  sessionType: 1 | 3;
  defaultMessage: string;
}
