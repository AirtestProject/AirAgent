/** 插件可见范围 */
export type PluginVisibility = 'private' | 'group';

/** 接入形态：后端登记后续会区分；本地可先写死 */
export type PluginMountType = 'iframe' | 'sdk';

/** 后端登记字段 access_type：web_url（iframe 页面）或 sdk（脚本挂载） */
export type PluginAccessType = 'web_url' | 'sdk';

export interface PluginConfig {
  id: string;
  /** 插件显示名称 */
  name: string;
  icon?: string;
  /**
   * iframe：页面 URL；sdk：脚本 URL（后期登记字段，本地可用 assets 路径）
   */
  url: string;
  /**
   * postMessage origin。一般不必填写，平台用 `new URL(url).origin` 自动得出。
   * SDK 模式不使用。
   */
  origin?: string;
  /** 默认 iframe；sdk 时走 mount/unmount */
  mountType?: PluginMountType;
  /** SDK 全局导出名，默认从脚本约定，如 PluginDemoSdk */
  exportName?: string;
  /** SDK：插件后端 API 根地址 */
  backendBaseUrl?: string;
  /** 是否可用 */
  enabled: boolean;
  /**
   * 权限控制
   * - private：仅登记人自己可见
   * - group：当前项目组可见
   */
  visibility: PluginVisibility;
  sortOrder?: number;
}

/** SDK mount 时注入的平台能力 */
export interface PluginPlatformApi {
  openSession(sessionId: string, tab?: string): Promise<null>;
  getDigitalWorkers(groupName?: string): Promise<{ items: unknown[]; groupName: string }>;
  getSkills(groupName?: string): Promise<{ items: unknown[]; groupName: string }>;
  getBmDocsets(groupName?: string): Promise<{ items: unknown[]; groupName: string }>;
  reportError(message: string, level?: 'error' | 'warning'): Promise<null>;
}

/** SDK mount 的 hostContext */
export interface PluginSdkHostContext {
  backendBaseUrl: string;
  assertion?: string;
  qa_token?: string;
  pluginId?: string;
  userId?: string | number;
  username?: string;
  groupName?: string;
  theme?: string;
  hostOrigin?: string;
  platformApi: PluginPlatformApi;
}

/** 后端登记的 Web 插件记录（HTTP 响应经 camelCase 转换后） */
export interface WebPluginRecord {
  id: number | string;
  name: string;
  url: string;
  group?: number;
  groupName?: string;
  meta?: { description?: string; backendBaseUrl?: string };
  visibility: PluginVisibility;
  enabled: boolean;
  sortOrder?: number;
  createdBy?: number | string;
  createdByUsername?: string;
  updatedBy?: number | string;
  createdAt?: string;
  updatedAt?: string;
  /** 接入方式（后端字段 access_type）：web_url 或 sdk */
  accessType?: PluginAccessType;
  exportName?: string;
  backendBaseUrl?: string;
}

export interface WebPluginCreatePayload {
  groupName: string;
  name: string;
  url: string;
  meta?: { description?: string; backendBaseUrl?: string };
  visibility: PluginVisibility;
  enabled: boolean;
  /** 接入方式（后端字段 access_type）：web_url（iframe）或 sdk（脚本挂载） */
  accessType?: PluginAccessType;
}

export interface WebPluginListQuery {
  name?: string;
  visibility?: PluginVisibility | '';
}

export function webPluginRecordToConfig(item: WebPluginRecord): PluginConfig {
  return {
    id: String(item.id),
    name: item.name,
    url: item.url,
    enabled: item.enabled,
    visibility: item.visibility,
    sortOrder: item.sortOrder ?? 0,
    mountType: item.accessType === 'sdk' ? 'sdk' : 'iframe',
    exportName: item.exportName,
    backendBaseUrl: item.meta?.backendBaseUrl || item.backendBaseUrl,
  };
}

/** 从插件 url 解析 origin；若配置了 origin 则规范化为 URL.origin */
export function resolvePluginOrigin(url: string, origin?: string): string {
  const raw = (origin || url || '').trim();
  if (!raw) return '';
  try {
    return new URL(raw).origin;
  } catch {
    return raw.replace(/\/$/, '');
  }
}
