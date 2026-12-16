import {
  Component,
  ElementRef,
  OnDestroy,
  OnInit,
  ViewChild,
} from '@angular/core';
import { DomSanitizer, SafeResourceUrl } from '@angular/platform-browser';
import { NzMessageService } from 'ng-zorro-antd/message';
import { Subject, distinctUntilChanged, filter, finalize, takeUntil } from 'rxjs';
import {
  PluginConfig,
  WebPluginRecord,
  webPluginRecordToConfig,
} from '../../../domain/plugin/plugin.types';
import { PluginBridgeService } from '../../../services/core/plugin-bridge.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { WebPluginService } from '../../../services/settings/web-plugin.service';

interface PluginSdkExport {
  mount(container: HTMLElement, hostContext: unknown): void;
  unmount(): void;
}

@Component({
  selector: 'app-plugin-host-page',
  templateUrl: './plugin-host-page.component.html',
  styleUrls: ['./plugin-host-page.component.less'],
})
export class PluginHostPageComponent implements OnInit, OnDestroy {
  /** 后端登记的 iframe 插件 */
  iframePlugins: PluginConfig[] = [];
  /** 后端登记的 SDK 插件 */
  sdkPlugins: PluginConfig[] = [];
  pluginsLoading = false;
  pluginsError = '';

  activePluginId = '';

  /** 预计算 SafeResourceUrl，避免模板热点方法 */
  safeUrls = new Map<string, SafeResourceUrl>();

  sdkMounting = false;
  sdkError = '';

  @ViewChild('sdkHost') sdkHost?: ElementRef<HTMLDivElement>;

  private readonly destroy$ = new Subject<void>();
  private sdkMounted = false;
  private mountedSdkPlugin: PluginConfig | null = null;
  private scriptLoadPromises = new Map<string, Promise<void>>();

  constructor(
    private sanitizer: DomSanitizer,
    private bridge: PluginBridgeService,
    private userRole: UserRoleService,
    private webPluginService: WebPluginService,
    private message: NzMessageService,
  ) {}

  ngOnInit(): void {
    this.userRole.selectTeamChange.pipe(
      filter((groupName): groupName is string => !!groupName),
      distinctUntilChanged(),
      takeUntil(this.destroy$),
    ).subscribe(() => this.loadPlugins());

    this.loadPlugins();
  }

  ngOnDestroy(): void {
    this.unmountSdkIfNeeded();
    this.destroy$.next();
    this.destroy$.complete();
    this.clearRegisteredPlugins();
  }

  get isSdkTabActive(): boolean {
    return this.sdkPlugins.some((p) => p.id === this.activePluginId);
  }

  get activeSdkPlugin(): PluginConfig | null {
    return this.sdkPlugins.find((p) => p.id === this.activePluginId) || null;
  }

  private clearRegisteredPlugins(): void {
    this.iframePlugins.forEach((p) => this.bridge.unregisterPlugin(p));
  }

  loadPlugins(): void {
    const groupName = this.userRole.selectTeam || '';
    if (!groupName) {
      this.iframePlugins = [];
      this.sdkPlugins = [];
      this.pluginsError = '';
      return;
    }

    this.pluginsLoading = true;
    this.pluginsError = '';
    this.clearRegisteredPlugins();

    this.webPluginService
      .list(groupName)
      .pipe(finalize(() => (this.pluginsLoading = false)))
      .subscribe({
        next: (data) => {
          const list = (Array.isArray(data) ? data : (data as { results?: WebPluginRecord[] })?.results ?? []) as WebPluginRecord[];
          const all = list
            .map((item) => webPluginRecordToConfig(item))
            .filter((p) => p.enabled)
            .sort((a, b) => (a.sortOrder ?? 0) - (b.sortOrder ?? 0));

          this.iframePlugins = all.filter((p) => p.mountType !== 'sdk');
          this.sdkPlugins = all.filter((p) => p.mountType === 'sdk');
          this.applyPluginList();
        },
        error: (e: unknown) => {
          console.error('[PluginHost] loadPlugins', e);
          this.iframePlugins = [];
          this.sdkPlugins = [];
          this.pluginsError = '加载插件列表失败';
        },
      });
  }

  private applyPluginList(): void {
    this.safeUrls.clear();
    this.iframePlugins.forEach((p) => {
      this.safeUrls.set(p.id, this.sanitizer.bypassSecurityTrustResourceUrl(p.url));
      this.bridge.registerPlugin(p);
    });

    const allIds = [...this.iframePlugins, ...this.sdkPlugins].map((p) => p.id);
    if (!allIds.includes(this.activePluginId)) {
      const first = allIds[0] || '';
      if (first) this.selectPlugin(first);
    } else if (this.isSdkTabActive) {
      queueMicrotask(() => this.mountSdkPlugin());
    }
  }

  selectPlugin(id: string): void {
    if (this.activePluginId === id) return;

    if (this.isSdkTabActive) {
      this.unmountSdkIfNeeded();
    }

    this.activePluginId = id;
    this.sdkError = '';

    if (this.isSdkTabActive) {
      queueMicrotask(() => this.mountSdkPlugin());
    }
  }

  onIframeLoad(plugin: PluginConfig, iframeEl: HTMLIFrameElement): void {
    const userInfo = (this.userRole.userInfo as Record<string, unknown>) || {};
    const ctx: Record<string, unknown> = {
      userId: userInfo['userId'] ?? userInfo['id'] ?? '',
      username: userInfo['username'] ?? '',
      theme: 'dark',
      groupName: this.userRole.selectTeam ?? '',
      pluginId: plugin.id,
    };
    this.bridge.sendReady(iframeEl, plugin, ctx);
  }

  trackById(_: number, p: PluginConfig): string {
    return p.id;
  }

  private async mountSdkPlugin(): Promise<void> {
    const plugin = this.activeSdkPlugin;
    if (!plugin || this.sdkMounted || this.sdkMounting) return;

    const hostEl = this.sdkHost?.nativeElement;
    if (!hostEl) {
      setTimeout(() => this.mountSdkPlugin(), 0);
      return;
    }

    this.sdkMounting = true;
    this.sdkError = '';

    try {
      await this.loadScriptOnce(plugin.url);
      const exportName = plugin.exportName || 'PluginDemoSdk';
      const sdk = (window as unknown as Record<string, PluginSdkExport | undefined>)[exportName];
      if (!sdk || typeof sdk.mount !== 'function') {
        throw new Error(`未找到全局导出 ${exportName}.mount`);
      }

      const userInfo = (this.userRole.userInfo as Record<string, unknown>) || {};
      const ctx = {
        userId: userInfo['userId'] ?? userInfo['id'] ?? '',
        username: userInfo['username'] ?? '',
        theme: 'dark',
        groupName: this.userRole.selectTeam ?? '',
        pluginId: plugin.id,
      };

      const hostContext = await this.bridge.buildSdkHostContext(plugin, ctx);
      sdk.mount(hostEl, hostContext);
      this.sdkMounted = true;
      this.mountedSdkPlugin = plugin;
    } catch (e: unknown) {
      const msg = e instanceof Error ? e.message : String(e);
      this.sdkError = msg;
      this.message.error(`${plugin.name} 加载失败：` + msg);
      console.error('[PluginHost] mountSdkPlugin', e);
    } finally {
      this.sdkMounting = false;
    }
  }

  private unmountSdkIfNeeded(): void {
    if (!this.sdkMounted || !this.mountedSdkPlugin) return;
    const exportName = this.mountedSdkPlugin.exportName || 'PluginDemoSdk';
    const sdk = (window as unknown as Record<string, PluginSdkExport | undefined>)[exportName];
    try {
      sdk?.unmount?.();
    } catch (e) {
      console.warn('[PluginHost] unmountSdk', e);
    }
    this.sdkMounted = false;
    this.mountedSdkPlugin = null;
    const hostEl = this.sdkHost?.nativeElement;
    if (hostEl) hostEl.innerHTML = '';
  }

  private loadScriptOnce(src: string): Promise<void> {
    const existing = this.scriptLoadPromises.get(src);
    if (existing) return existing;

    const promise = new Promise<void>((resolve, reject) => {
      const abs = src.startsWith('http') ? src : this.joinAssetUrl(src);
      const found = document.querySelector<HTMLScriptElement>(`script[data-plugin-sdk-src="${abs}"]`);
      if (found) {
        resolve();
        return;
      }
      const script = document.createElement('script');
      script.src = abs;
      script.async = true;
      script.dataset['pluginSdkSrc'] = abs;
      script.onload = () => resolve();
      script.onerror = () => reject(new Error('脚本加载失败: ' + abs));
      document.head.appendChild(script);
    });

    this.scriptLoadPromises.set(src, promise);
    return promise;
  }

  private joinAssetUrl(path: string): string {
    const base = document.getElementsByTagName('base')[0]?.href || window.location.origin + '/';
    try {
      return new URL(path.replace(/^\//, ''), base).href;
    } catch {
      return path;
    }
  }
}
