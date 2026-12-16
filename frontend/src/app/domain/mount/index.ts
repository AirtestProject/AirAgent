/**
 * Domain Facet: mount
 * GlobalState 挂载相关 Key（见 CONTEXT.md）。
 */

/** 默认挂载的 skill 列表 (default_mount=true) */
export const DEFAULT_MOUNT_SKILLS_GLOBAL_KEY = 'agno.defaultMountSkills';

/** 默认挂载的知识库列表 (default_mount=true) */
export const DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY = 'agno.defaultMountDocsets';

/** 手动调用的 skill 列表 (default_mount=false) */
export const MANUAL_SKILLS_GLOBAL_KEY = 'agno.manualSkills';

/** 手动调用的知识库列表 (default_mount=false) */
export const MANUAL_DOCSETS_GLOBAL_KEY = 'agno.manualDocsets';

/** 推荐数字员工列表（供召唤数字员工面板消费） */
export const SUGGEST_WORKERS_GLOBAL_KEY = 'agno.suggestWorkers';

/**
 * 数字员工评测模块总开关。
 * false：隐藏评测 UI，不提交 evalConfig，不注入/自动启用评测 skill。
 * 恢复评测能力时改回 true 即可。
 */
export const EVAL_MODULE_ENABLED = false;

/**
 * 数字员工「AI 对话生成评测模板」依赖的 skill（来自 skills 平台详情）。
 * 前端可自动启用为手动调用并注入输入栏（对齐 _demo 默认 skill 注入逻辑）；
 * 若 auth 模式且启用了非 OIDC 登录（shouldDisableFrontendSkillInject），则跳过注入/自动启用。
 */
export const EVAL_RULE_SKILL = {
  skillId: 'skill_d4920cecbd7e',
  skillName: 'digital-worker-eval-metrics',
  displayName: 'digital-worker-eval-metrics',
  description:
    '为数字员工生成测评指标（评测模板）并上传到QA Agent平台用于测评。当用户要求"给某数字员工设计评估指标/评测标准/测评模板/准确率指标"时使用。',
  currentVersion: '1.0.3',
  category: 'other',
} as const;
