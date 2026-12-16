import { Injectable, OnDestroy } from '@angular/core';
import { Router } from '@angular/router';
import { NzMessageService } from 'ng-zorro-antd/message';
import { from, firstValueFrom, of } from 'rxjs';
import { catchError, map, switchMap } from 'rxjs/operators';
import { PluginConfig, PluginPlatformApi, PluginSdkHostContext, resolvePluginOrigin } from '../../domain/plugin/plugin.types';
import { UserService } from './user.service';
import { UserRoleService } from './userRole.service';
import { PluginAssertionService } from './plugin-assertion.service';
import { AgentChatStateService } from '../chat/agent-chat-state.service';
import { DigitalWorkerService } from '../digital-worker/digital-worker.service';
import { AgentSkillsService } from '../settings/agent-skills.service';

interface RpcMessage {
  jsonrpc: '2.0';
  id?: string;
  method?: string;
  params?: unknown;
  result?: unknown;
  error?: { code: number; message: string };
}

/**
 * 平台侧 postMessage 桥接服务。
 * - 维护已注册插件的 origin 白名单
 * - 接收第三方 iframe 的 JSON-RPC 2.0 请求并分派
 * - 向 iframe 发送平台通知（host.ready / host.contextChanged）
 * - host.ready 下发 assertion（RS256 用户断言 JWT）+ qa_token（开放 HTTP）+ 基础上下文
 * - 平台能力：openSession / getDigitalWorkers / getSkills / getBmDocsets / reportError
 */
@Injectable({ providedIn: 'root' })
export class PluginBridgeService implements OnDestroy {
  /** origin → pluginId */
  private readonly registry = new Map<string, string>();

  private readonly boundHandler = this.handleMessage.bind(this);

  constructor(
    private router: Router,
    private userService: UserService,
    private userRole: UserRoleService,
    private pluginAssertion: PluginAssertionService,
    private chatState: AgentChatStateService,
    private digitalWorkerService: DigitalWorkerService,
    private agentSkillsService: AgentSkillsService,
    private message: NzMessageService,
  ) {
    window.addEventListener('message', this.boundHandler);
  }

  ngOnDestroy(): void {
    window.removeEventListener('message', this.boundHandler);
  }

  // ─── 注册管理 ──────────────────────────────────────────────────────────────

  registerPlugin(config: PluginConfig): void {
    if (!config.enabled) return;
    const origin = resolvePluginOrigin(config.url, config.origin);
    if (!origin) return;
    // 写入规范化后的 origin，后续 notify / 校验统一使用
    config.origin = origin;
    this.registry.set(origin, config.id);
  }

  unregisterPlugin(config: PluginConfig): void {
    const origin = resolvePluginOrigin(config.url, config.origin);
    if (origin) this.registry.delete(origin);
  }

  // ─── 主动通知 ──────────────────────────────────────────────────────────────

  /**
   * iframe 加载完成后，向其发送 host.ready。
   * params 含：ctx + assertion（含 user 的签名 JWT）+ qa_token（调开放 HTTP）
   */
  sendReady(
    iframeEl: HTMLIFrameElement,
    plugin: PluginConfig,
    ctx: Record<string, unknown>
  ): void {
    const username = String(ctx['username'] ?? '');
    const groupName = String(ctx['groupName'] ?? '');
    console.log('username', username);

    this.userService.getUserToken().pipe(
      catchError(() => of('')),
      switchMap((qaToken) =>
        from(
          this.pluginAssertion.signAssertion({
            username,
            groupName,
            pluginId: plugin.id,
          })
        ).pipe(
          map((assertion) => ({ assertion, qaToken: qaToken || '' })),
          catchError((err) => {
            console.error('[PluginBridge] signAssertion failed', err);
            return of({ assertion: '', qaToken: qaToken || '' });
          })
        )
      )
    ).subscribe(({ assertion, qaToken }) => {
      this.notify(iframeEl, plugin.origin, 'host.ready', {
        ...ctx,
        assertion,
        qa_token: qaToken,
      });
    });
  }

  /** 通知插件上下文发生变化 */
  sendContextChanged(
    iframeEl: HTMLIFrameElement,
    plugin: PluginConfig,
    ctx: Partial<Record<string, unknown>>
  ): void {
    this.notify(iframeEl, plugin.origin, 'host.contextChanged', ctx);
  }

  /**
   * SDK 模式：组装与 iframe Bridge 同源的 platformApi（直接函数，非 postMessage）
   */
  createPlatformApi(pluginId?: string): PluginPlatformApi {
    const tipPrefix = pluginId ? `[插件 ${pluginId}] ` : '';
    return {
      openSession: (sessionId: string, tab?: string) => {
        const id = String(sessionId || '').trim();
        if (!id) return Promise.reject(new Error('sessionId is required'));
        const t = String(tab || '').trim() || 'task';
        this.router.navigate(['/'], { queryParams: { session: id, tab: t } });
        this.chatState.emitPluginOpenSession(id, t);
        return Promise.resolve(null);
      },
      getDigitalWorkers: (groupName?: string) => {
        const gn = String(groupName || this.userRole.selectTeam || '').trim();
        if (!gn) return Promise.reject(new Error('groupName is required'));
        return new Promise((resolve, reject) => {
          this.digitalWorkerService.getGroupWorkersForPlugin(gn).subscribe({
            next: (items) => resolve({ items, groupName: gn }),
            error: (err) => reject(new Error(err?.message ?? 'Failed to get digital workers')),
          });
        });
      },
      getSkills: async (groupName?: string) => {
        const gn = String(groupName || this.userRole.selectTeam || '').trim();
        if (!gn) throw new Error('groupName is required');
        const list = await firstValueFrom(
          this.agentSkillsService.getEnabledSkills({ groupName: gn }).pipe(catchError(() => of([])))
        );
        return {
          groupName: gn,
          items: (list ?? [])
            .filter((s) => !!s?.skillId)
            .map((s) => ({
              skillId: s.skillId,
              skillName: s.skillName || '',
              displayName: s.displayName || s.skillName || s.skillId,
              defaultMount: !!s.defaultMount,
            })),
        };
      },
      getBmDocsets: async (groupName?: string) => {
        const gn = String(groupName || this.userRole.selectTeam || '').trim();
        if (!gn) throw new Error('groupName is required');
        const list = await firstValueFrom(
          this.agentSkillsService.getEnabledDocsets({ groupName: gn }).pipe(catchError(() => of([])))
        );
        return {
          groupName: gn,
          items: (list ?? [])
            .filter((d) => !!d?.docsetId)
            .map((d) => ({
              docsetId: d.docsetId,
              name: d.name || d.docsetId,
              env: d.env || 'office',
              description: d.description || '',
              defaultMount: !!d.defaultMount,
            })),
        };
      },
      reportError: (message: string, level?: 'error' | 'warning') => {
        const text = tipPrefix + (String(message || '').trim() || '插件报错');
        if (level === 'warning') {
          this.message.warning(text);
        } else {
          this.message.error(text);
        }
        return Promise.resolve(null);
      },
    };
  }

  /**
   * SDK 模式：签发 assertion + qa_token，组装 mount 用的 hostContext
   */
  async buildSdkHostContext(
    plugin: PluginConfig,
    ctx: Record<string, unknown>
  ): Promise<PluginSdkHostContext> {
    const username = String(ctx['username'] ?? '');
    const groupName = String(ctx['groupName'] ?? '');
    const backendBaseUrl = String(plugin.backendBaseUrl || '').replace(/\/$/, '');

    const creds = await firstValueFrom(
      this.userService.getUserToken().pipe(
        catchError(() => of('')),
        switchMap((qaToken) =>
          from(
            this.pluginAssertion.signAssertion({
              username,
              groupName,
              pluginId: plugin.id,
            })
          ).pipe(
            map((assertion) => ({ assertion, qaToken: qaToken || '' })),
            catchError((err) => {
              console.error('[PluginBridge] signAssertion failed', err);
              return of({ assertion: '', qaToken: qaToken || '' });
            })
          )
        )
      )
    );

    return {
      backendBaseUrl,
      assertion: creds.assertion,
      qa_token: creds.qaToken,
      pluginId: plugin.id,
      userId: ctx['userId'] as string | number | undefined,
      username,
      groupName,
      theme: String(ctx['theme'] ?? 'dark'),
      hostOrigin: window.location.origin,
      platformApi: this.createPlatformApi(plugin.id),
    };
  }

  // ─── 内部消息处理 ──────────────────────────────────────────────────────────

  private handleMessage(event: MessageEvent): void {
    const msg = event.data as RpcMessage;
    if (!msg || msg.jsonrpc !== '2.0') return;

    // origin 必须在白名单中
    if (!this.registry.has(event.origin)) return;

    // 必须是带 id 的 RPC 请求（有 id = 期望响应）
    if (!msg.id || !msg.method) return;

    const source = event.source as Window;
    const params = (msg.params || {}) as Record<string, unknown>;

    switch (msg.method) {
      case 'platform.openSession':
        this.handleOpenSession(
          params as { sessionId: string; tab?: string },
          source,
          event.origin,
          msg.id
        );
        break;

      case 'platform.getDigitalWorkers':
        this.handleGetDigitalWorkers(params, source, event.origin, msg.id);
        break;

      case 'platform.getSkills':
        this.handleGetSkills(params, source, event.origin, msg.id);
        break;

      case 'platform.getBmDocsets':
        this.handleGetBmDocsets(params, source, event.origin, msg.id);
        break;

      case 'platform.reportError':
        this.handleReportError(params, source, event.origin, msg.id);
        break;

      default:
        this.reply(source, event.origin, msg.id, undefined, {
          code: -32601,
          message: `Method not found: ${msg.method}`,
        });
    }
  }

  private handleReportError(
    params: Record<string, unknown>,
    source: Window,
    origin: string,
    id: string
  ): void {
    const text = String(params?.['message'] ?? '').trim() || '插件报错';
    const level = String(params?.['level'] ?? 'error');
    const pluginId = this.registry.get(origin) || '';
    const tip = pluginId ? `[插件 ${pluginId}] ${text}` : text;
    if (level === 'warning' || level === 'warn') {
      this.message.warning(tip);
    } else {
      this.message.error(tip);
    }
    this.reply(source, origin, id, null);
  }

  private handleOpenSession(
    params: { sessionId: string; tab?: string },
    source: Window,
    origin: string,
    id: string
  ): void {
    const sessionId = params?.sessionId?.trim();
    if (!sessionId) {
      this.reply(source, origin, id, undefined, {
        code: -32602,
        message: 'sessionId is required',
      });
      return;
    }
    // 插件打开的会话均为协同（task）语义，无个人 session；未传 tab 时默认 task
    const tab = params?.tab?.trim() || 'task';
    const queryParams: Record<string, string> = { session: sessionId, tab };
    this.router.navigate(['/'], { queryParams });
    // 通知 sessions 组件加载该 session（仅改 URL 不触发 CD）
    this.chatState.emitPluginOpenSession(sessionId, tab);
    this.reply(source, origin, id, null);
  }

  private handleGetDigitalWorkers(
    params: Record<string, unknown>,
    source: Window,
    origin: string,
    id: string
  ): void {
    const groupName = this.resolveGroupName(params);
    if (!groupName) {
      this.reply(source, origin, id, undefined, {
        code: -32602,
        message: 'groupName is required',
      });
      return;
    }
    this.digitalWorkerService.getGroupWorkersForPlugin(groupName).subscribe({
      next: (items) => this.reply(source, origin, id, { items, groupName }),
      error: (err) =>
        this.reply(source, origin, id, undefined, {
          code: 500,
          message: err?.message ?? 'Failed to get digital workers',
        }),
    });
  }

  private handleGetSkills(
    params: Record<string, unknown>,
    source: Window,
    origin: string,
    id: string
  ): void {
    const groupName = this.resolveGroupName(params);
    if (!groupName) {
      this.reply(source, origin, id, undefined, {
        code: -32602,
        message: 'groupName is required',
      });
      return;
    }
    this.agentSkillsService
      .getEnabledSkills({ groupName })
      .pipe(
        map((list) =>
          (list ?? [])
            .filter((s) => !!s?.skillId)
            .map((s) => ({
              skillId: s.skillId,
              skillName: s.skillName || '',
              displayName: s.displayName || s.skillName || s.skillId,
              defaultMount: !!s.defaultMount,
            }))
        ),
        catchError(() => of([]))
      )
      .subscribe({
        next: (items) => this.reply(source, origin, id, { items, groupName }),
        error: (err) =>
          this.reply(source, origin, id, undefined, {
            code: 500,
            message: err?.message ?? 'Failed to get skills',
          }),
      });
  }

  private handleGetBmDocsets(
    params: Record<string, unknown>,
    source: Window,
    origin: string,
    id: string
  ): void {
    const groupName = this.resolveGroupName(params);
    if (!groupName) {
      this.reply(source, origin, id, undefined, {
        code: -32602,
        message: 'groupName is required',
      });
      return;
    }
    this.agentSkillsService
      .getEnabledDocsets({ groupName })
      .pipe(
        map((list) =>
          (list ?? [])
            .filter((d) => !!d?.docsetId)
            .map((d) => ({
              docsetId: d.docsetId,
              name: d.name || d.docsetId,
              env: d.env || 'office',
              description: d.description || '',
              defaultMount: !!d.defaultMount,
            }))
        ),
        catchError(() => of([]))
      )
      .subscribe({
        next: (items) => this.reply(source, origin, id, { items, groupName }),
        error: (err) =>
          this.reply(source, origin, id, undefined, {
            code: 500,
            message: err?.message ?? 'Failed to get bm docsets',
          }),
      });
  }

  /** params.groupName 优先，否则用当前选中项目组 */
  private resolveGroupName(params: Record<string, unknown>): string {
    const fromParams = String(params?.['groupName'] ?? '').trim();
    if (fromParams) return fromParams;
    return String(this.userRole.selectTeam ?? '').trim();
  }

  // ─── 工具方法 ──────────────────────────────────────────────────────────────

  private notify(
    iframeEl: HTMLIFrameElement,
    origin: string,
    method: string,
    params: unknown
  ): void {
    iframeEl.contentWindow?.postMessage({ jsonrpc: '2.0', method, params }, origin);
  }

  private reply(
    target: Window,
    origin: string,
    id: string,
    result: unknown,
    error?: { code: number; message: string }
  ): void {
    const msg: RpcMessage = { jsonrpc: '2.0', id };
    if (error) {
      msg.error = error;
    } else {
      msg.result = result ?? null;
    }
    target.postMessage(msg, origin);
  }
}
