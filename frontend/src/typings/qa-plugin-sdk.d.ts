/** host.ready / host.contextChanged 下发的上下文 */
interface QaPluginContext {
  userId?: string;
  username?: string;
  theme?: string;
  groupName?: string;
  assertion?: string;
  /** 平台用户 Token（开放 HTTP：Authorization: Token …） */
  qa_token?: string;
  pluginId?: string;
  [key: string]: unknown;
}

interface QaDigitalWorkerItem {
  name: string;
  displayName?: string;
  description?: string;
}

interface QaSkillItem {
  skillId: string;
  skillName?: string;
  displayName?: string;
  defaultMount?: boolean;
}

interface QaBmDocsetItem {
  docsetId: string;
  name?: string;
  env?: string;
  description?: string;
  defaultMount?: boolean;
}

interface QAPluginSDKInstance {
  onReady(cb: (ctx: QaPluginContext) => void): QAPluginSDKInstance;
  onContextChanged(cb: (ctx: QaPluginContext) => void): QAPluginSDKInstance;
  getContext(): QaPluginContext;
  isReady(): boolean;
  getHostOrigin(): string | null;
  openSession(sessionId: string, tab?: string): Promise<null>;
  getDigitalWorkers(groupName?: string): Promise<{ items: QaDigitalWorkerItem[]; groupName: string }>;
  getSkills(groupName?: string): Promise<{ items: QaSkillItem[]; groupName: string }>;
  getBmDocsets(groupName?: string): Promise<{ items: QaBmDocsetItem[]; groupName: string }>;
  /** 向平台上报错误（宿主 toast） */
  reportError(message: string, level?: 'error' | 'warning'): Promise<null>;
}

interface Window {
  qa: QAPluginSDKInstance;
  QAPluginSDK: new () => QAPluginSDKInstance;
}

declare var qa: QAPluginSDKInstance;
