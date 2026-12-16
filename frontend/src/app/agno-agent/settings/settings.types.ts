/** 设置抽屉 Tab（壳与 Settings Feature 共用，勿从 modal 组件倒挂 import） */
export type SettingsTabKey =
  | 'basic'
  | 'skills'
  | 'kb'
  | 'connector'
  | 'kbpilot'
  | 'tools'
  | 'device'
  | 'im-bot'
  | 'project-config'
  | 'system-config';

/** 帮助中心左侧导航项（`?help=<key>` 深链与弹窗输入共用） */
export type HelpCenterNavKey = 'platform-intro' | 'official-workers' | 'operation-guide' | 'changelog' | 'faq';

/** 帮助中心导航项运行时白名单，用于校验 URL 深链参数 */
export const HELP_CENTER_NAV_KEYS: HelpCenterNavKey[] = [
  'platform-intro',
  'official-workers',
  'operation-guide',
  'changelog',
  'faq',
];
