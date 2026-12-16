import { APP_CONFIG } from './app.config';
import { isEmailDomainAllowed, normalizeEmailDomains } from '@domain/admin-config';

export type AuthMode = 'token' | 'auth';
export type AuthProviderId = 'oidc' | 'google' | 'github';

export interface AuthProviderConfig {
  enabled: boolean;
  loginPath: string;
}

export interface AuthConfig {
  mode: AuthMode;
  token: string;
  providers: {
    oidc: AuthProviderConfig;
    google: AuthProviderConfig;
    github: AuthProviderConfig;
  };
}

export type AppFeatureKey =
  | 'chat'
  | 'taskDashboard'
  | 'testReport'
  | 'digitalWorker'
  | 'scheduledTask'
  | 'dataDashboard'
  | 'webPlugin'
  | 'resourceCenter'
  | 'knowledgeDirectory'
  | 'helpCenter'
  | 'systemAdmin';

export type AppFeaturesConfig = Record<AppFeatureKey, boolean>;

export type ResourcePageKey =
  | 'skills'
  | 'kb'
  | 'connector'
  | 'kbpilot'
  | 'device'
  | 'imBot'
  | 'projectConfig'
  | 'systemConfig';

export type ResourcePagesConfig = Record<ResourcePageKey, boolean>;

export type ProjectConfigPageKey = 'hitl' | 'webhook' | 'monitor' | 'redmine' | 'web';

export type ProjectConfigPagesConfig = Record<ProjectConfigPageKey, boolean>;

export type ResourceSettingsTabKey =
  | 'skills'
  | 'kb'
  | 'connector'
  | 'kbpilot'
  | 'device'
  | 'im-bot'
  | 'project-config'
  | 'system-config';

const RESOURCE_PAGE_TO_TAB: Record<ResourcePageKey, ResourceSettingsTabKey> = {
  skills: 'skills',
  kb: 'kb',
  connector: 'connector',
  kbpilot: 'kbpilot',
  device: 'device',
  imBot: 'im-bot',
  projectConfig: 'project-config',
  systemConfig: 'system-config',
};

const RESOURCE_TAB_TO_PAGE: Record<ResourceSettingsTabKey, ResourcePageKey> = {
  skills: 'skills',
  kb: 'kb',
  connector: 'connector',
  kbpilot: 'kbpilot',
  device: 'device',
  'im-bot': 'imBot',
  'project-config': 'projectConfig',
  'system-config': 'systemConfig',
};

const RESOURCE_PAGE_ORDER: ResourcePageKey[] = [
  'skills',
  'kb',
  'connector',
  'kbpilot',
  'device',
  'imBot',
  'projectConfig',
  'systemConfig',
];

export type ExternalUrlsConfig = typeof APP_CONFIG.urls;

export interface ContactOwner {
  name: string;
  imAccount: string;
}

export interface BrandingConfig {
  imName: string;
}

export function getBrandingConfig(): BrandingConfig {
  return APP_CONFIG.branding as BrandingConfig;
}

/** IM 产品显示名（UI 文案），未配置或为空时回退为 IM */
export function getImProductName(): string {
  return String(getBrandingConfig()?.imName ?? '').trim() || 'IM';
}

export interface ContactsConfig {
  dataDashboardL3Owners: ContactOwner[];
  imGroupBot: string;
  incidentCaseViewer: string;
}

export function getContactsConfig(): ContactsConfig {
  return APP_CONFIG.contacts as ContactsConfig;
}

export function getImGroupBotAccount(): string {
  return String(getContactsConfig().imGroupBot ?? '').trim();
}

export function getIncidentCaseViewerAccount(): string {
  return String(getContactsConfig().incidentCaseViewer ?? '').trim();
}

export function getL3DataOwnerContacts(): ContactOwner[] {
  const owners = getContactsConfig().dataDashboardL3Owners ?? [];
  return owners
    .map(owner => ({
      name: String(owner?.name ?? '').trim(),
      imAccount: String(owner?.imAccount ?? '').trim(),
    }))
    .filter(owner => owner.imAccount !== '');
}

export function getAuthConfig(): AuthConfig {
  return APP_CONFIG.auth as AuthConfig;
}

export function isAuthMode(mode: AuthMode): boolean {
  return getAuthConfig().mode === mode;
}

export function getAuthToken(): string {
  const auth = getAuthConfig();
  if (auth.mode !== 'token') {
    return '';
  }
  return (auth.token ?? '').trim();
}

export const AUTH_PROVIDER_IDS: AuthProviderId[] = ['oidc', 'google', 'github'];

export function isAuthProviderReady(id: AuthProviderId): boolean {
  const provider = getAuthConfig().providers[id];
  return !!provider?.enabled && !!provider.loginPath.trim();
}

export function getReadyAuthProviderIds(): AuthProviderId[] {
  return AUTH_PROVIDER_IDS.filter((id) => isAuthProviderReady(id));
}

export function getSoleReadyAuthProviderId(): AuthProviderId | null {
  const ready = getReadyAuthProviderIds();
  return ready.length === 1 ? ready[0] : null;
}

/**
 * 开源对外登录形态：auth 模式且启用了非 OIDC 登录（如 GitHub / Google）。
 * 为 true 时不做前端 skill 硬编码注入 / 自动 enable，也不展示 demo 快捷发起栏，
 * skill 列表完全以后端已启用结果为准。
 */
export function shouldDisableFrontendSkillInject(): boolean {
  if (!isAuthMode('auth')) {
    return false;
  }
  return getReadyAuthProviderIds().some((id) => id !== 'oidc');
}

export function getAppFeatures(): AppFeaturesConfig {
  return APP_CONFIG.features as AppFeaturesConfig;
}

export function isAppFeatureEnabled(key: AppFeatureKey): boolean {
  return getAppFeatures()[key] === true;
}

export interface DataDashboardConfig {
  l3: boolean;
}

export interface TestReportConfig {
  aiTestReport: boolean;
}

export function getDataDashboardConfig(): DataDashboardConfig {
  return APP_CONFIG.dataDashboard;
}

export function isDataDashboardL3Enabled(): boolean {
  return getDataDashboardConfig().l3 === true;
}

export function getTestReportConfig(): TestReportConfig {
  return APP_CONFIG.testReport;
}

export function isAiTestReportEnabled(): boolean {
  return getTestReportConfig().aiTestReport === true;
}

export function getResourcePages(): ResourcePagesConfig {
  return APP_CONFIG.resourcePages as ResourcePagesConfig;
}

export function isResourcePageEnabled(key: ResourcePageKey): boolean {
  return getResourcePages()[key] === true;
}

export function isResourceSettingsTab(tab: string): tab is ResourceSettingsTabKey {
  return Object.prototype.hasOwnProperty.call(RESOURCE_TAB_TO_PAGE, tab);
}

export function isResourceSettingsTabEnabled(tab: string): boolean {
  if (!isResourceSettingsTab(tab)) {
    return true;
  }
  return isResourcePageEnabled(RESOURCE_TAB_TO_PAGE[tab]);
}

export function getDefaultResourceSettingsTab(): ResourceSettingsTabKey | null {
  for (const page of RESOURCE_PAGE_ORDER) {
    if (isResourcePageEnabled(page)) {
      return RESOURCE_PAGE_TO_TAB[page];
    }
  }
  return null;
}

export function getProjectConfigPages(): ProjectConfigPagesConfig {
  return APP_CONFIG.projectConfigPages as ProjectConfigPagesConfig;
}

export function isProjectConfigPageEnabled(key: ProjectConfigPageKey): boolean {
  return getProjectConfigPages()[key] === true;
}

export function getExternalUrls(): ExternalUrlsConfig {
  return APP_CONFIG.urls;
}

/** 机器人邮箱后缀。开源配置为空；为空时不把可见范围里的邮箱识别成机器人 */
export function getImRobotEmailSuffix(): string {
  return String(APP_CONFIG.urls.im.robotEmailSuffix ?? '').trim().toLowerCase();
}

export const EXTERNAL_URLS = APP_CONFIG.urls;

export interface PlaceholdersConfig {
  kbpilotGitSshExample: string;
}

export const EMPTY_PLACEHOLDERS: PlaceholdersConfig = { kbpilotGitSshExample: '' };

export function getPlaceholdersConfig(): PlaceholdersConfig {
  const config = APP_CONFIG.placeholders ?? EMPTY_PLACEHOLDERS;
  return {
    kbpilotGitSshExample: String(config.kbpilotGitSshExample ?? '').trim(),
  };
}

export function getKbpilotGitSshExample(): string {
  return getPlaceholdersConfig().kbpilotGitSshExample;
}

export function getAdminEmailDomains(): string[] {
  return normalizeEmailDomains(APP_CONFIG.adminEmailDomains);
}

export function getAdminEmailDomainHint(): string {
  return getAdminEmailDomains().join(' 或 ');
}

export function isAdminEmailAllowed(email: string): boolean {
  return isEmailDomainAllowed(email, APP_CONFIG.adminEmailDomains);
}

export function getAdminEmailPlaceholder(): string {
  const hint = getAdminEmailDomainHint();
  return hint ? `请输入用户邮箱（${hint}）` : '请输入用户邮箱';
}

export function isMemberEmailFullAddressAllowed(): boolean {
  return APP_CONFIG.memberEmail.acceptFullEmail === true;
}

export function getServerHost(): string {
  return String(APP_CONFIG.serverHost ?? '').replace(/\/+$/, '');
}

export function isAbsoluteServerHost(): boolean {
  return /^https?:\/\//i.test(getServerHost());
}

export function getServerOrigin(): string {
  const host = getServerHost();
  if (/^https?:\/\//i.test(host)) {
    return new URL(host).origin;
  }
  return '';
}

export function resolveBackendSiteUrl(path: string): string {
  const normalized = path.startsWith('/') ? path : `/${path}`;
  const origin = getServerOrigin();
  return origin ? `${origin}${normalized}` : normalized;
}

export function buildLoginNextParam(frontendPath = '/'): string {
  const path = frontendPath.startsWith('/') ? frontendPath : `/${frontendPath}`;
  if (isAbsoluteServerHost()) {
    return `${window.location.origin}${path}`;
  }
  return path || '/';
}

export function buildProviderLoginUrl(loginPath: string, nextUrl = '/'): string {
  const path = loginPath.trim();
  const resolved = /^https?:\/\//i.test(path) ? path : resolveBackendSiteUrl(path);
  const sep = resolved.includes('?') ? '&' : '?';
  return `${resolved}${sep}next=${encodeURIComponent(buildLoginNextParam(nextUrl))}`;
}

export function toWebSocketUrl(url: string): string {
  if (url.startsWith('https://')) {
    return `wss://${url.slice('https://'.length)}`;
  }
  if (url.startsWith('http://')) {
    return `ws://${url.slice('http://'.length)}`;
  }
  if (url.startsWith('wss://') || url.startsWith('ws://')) {
    return url;
  }
  // 相对路径（本地 `/api/ws/...`、线上 `/ws/...`）补成当前页 origin。
  // Chrome WS 拦截包装不解析无 scheme 的 URL；仍打到本机 host，dev-server 代理可匹配。
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const path = url.startsWith('/') ? url : `/${url}`;
  return `${protocol}//${window.location.host}${path}`;
}

function trimSlash(url: string): string {
  return url.replace(/\/+$/, '');
}

export function hasConfiguredUrl(url: string | null | undefined): boolean {
  return (url ?? '').trim().length > 0;
}

export function canOpenImClient(): boolean {
  return hasConfiguredUrl(getExternalUrls().im.openClient);
}

export function buildImOpenUrl(ssid: string, sstp = 1): string {
  const base = getExternalUrls().im.openClient.trim();
  if (!base || !ssid) {
    return '';
  }
  return `${base}?ssid=${encodeURIComponent(ssid)}&sstp=${sstp}`;
}

export function buildImRobotDetailBundleUrl(robotUid: string): string {
  const base = trimSlash(getExternalUrls().im.robotDetail ?? '');
  const uid = (robotUid ?? '').trim();
  if (!base || !uid) {
    return '';
  }
  return `${base}/${encodeURIComponent(uid)}/bundle`;
}

export function buildTestAgentSessionUrl(testCaseId: string): string {
  const origin = trimSlash(getExternalUrls().testAgent.origin);
  if (!origin || !testCaseId) {
    return '';
  }
  return `${origin}/session/${encodeURIComponent(testCaseId)}`;
}

export function buildAirlabDeviceUrl(path: string, serialno: string): string {
  const origin = trimSlash(getExternalUrls().airlab.origin);
  if (!origin || !path || !serialno) {
    return '';
  }
  return `${origin}/${path}/${serialno}`;
}

export function openExternalUrl(url: string, windowFeatures = 'noopener'): void {
  const trimmed = (url ?? '').trim();
  if (!trimmed) {
    return;
  }
  window.open(trimmed, '_blank', windowFeatures);
}

export function openImClient(ssid: string, sstp = 1): void {
  openExternalUrl(buildImOpenUrl(ssid, sstp), 'noopener,noreferrer');
}
