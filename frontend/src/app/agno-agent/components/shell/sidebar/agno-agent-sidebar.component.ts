import { Component, OnInit, OnDestroy, ChangeDetectorRef, EventEmitter, Output } from '@angular/core';
import { ActivatedRoute, Router, NavigationEnd } from '@angular/router';
import { Subject } from 'rxjs';
import { filter, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { UserService } from '../../../../services/core/user.service';
import { AgentLayoutService } from '../../../../services/preview/agent-layout.service';
import { ResourcePreviewService } from '../../../../services/preview/resource-preview.service';
import { AgentChatInputRefService } from '../../../../services/chat/agent-chat-input-ref.service';
import { UtilsService } from '../../../../services/core/utils.service';
import { VersionUpdateService } from '../../../../services/settings/version-update.service';
import { environment } from '../../../../../environments/environment';
import { getAppFeatures, getDefaultResourceSettingsTab } from '@config/app.config.helpers';
import { UserPreferenceService } from '../../../../services/user-preference/user-preference.service';
import { SettingsTabKey } from '../../../settings/settings.types';

@Component({
  selector: 'app-agno-agent-sidebar',
  templateUrl: './agno-agent-sidebar.component.html',
  styleUrls: ['./agno-agent-sidebar.component.less'],
})
export class AgnoAgentSidebarComponent implements OnInit, OnDestroy {
  @Output() openSettings = new EventEmitter<SettingsTabKey>();
  readonly features = getAppFeatures();
  newChatTooltip = '新建对话';
  activeRailKey: 'new' | 'test' | 'dw' | 'scheduled-task' | 'task-dashboard' | 'data-dashboard' | 'system-admin' | 'plugin' | null = null;
  get agentVersion(): string {
    return this.versionUpdateService.currentVersion;
  }
  hasUnviewedUpdate = false;

  state$ = this.chatState.state$;
  private destroy$ = new Subject<void>();
  endpoint = (environment.agentOsHost ?? '').replace(/\/$/, '') || 'NO ENDPOINT ADDED';
  collapsed = false;
  endpointActive = false;
  copyingToken = false;
  /** 进入系统管理前的来路（含 query），用于再次点击系统管理时返回 */
  private routeBeforeSystemAdmin: string | null = null;

  get userInfo() {
    return this.userRole.userInfo || {};
  }

  get allGroups(): Array<{
    name?: string;
    group?: { name?: string };
    id?: string | number;
  }> {
    return (
      (this.userRole.allGroups as Array<{
        name?: string;
        group?: { name?: string };
        id?: string | number;
      }>) || []
    );
  }

  get avatarInitials(): string {
    const u = this.userInfo;
    const name = u.name || u.username || u.realName || '';
    if (!name) return '?';
    const parts = String(name).trim().split(/\s+/);
    if (parts.length >= 2) {
      return (parts[0][0] + parts[1][0]).toUpperCase().slice(0, 2);
    }
    return name.slice(0, 2).toUpperCase();
  }

  get userName(): string {
    const u = this.userInfo;
    return u.lastName || u.username || u.name || u.email || '未登录';
  }

  get userSub(): string {
    const u = this.userInfo;
    return u.userRole || u.role || '';
  }

  get authTokenDisplay(): string {
    const t = this.chatState.getState().authToken;
    if (!t || !t.trim()) return 'NO TOKEN SET';
    return '*'.repeat(Math.min(t.length, 20)) + (t.length > 20 ? '...' : '');
  }

  constructor(
    private chatState: AgentChatStateService,
    private userRole: UserRoleService,
    private userService: UserService,
    private message: NzMessageService,
    private utils: UtilsService,
    private layoutService: AgentLayoutService,
    private resourcePreviewService: ResourcePreviewService,
    private router: Router,
    private route: ActivatedRoute,
    private cdr: ChangeDetectorRef,
    private inputRef: AgentChatInputRefService,
    private versionUpdateService: VersionUpdateService,
    private userPreference: UserPreferenceService,
  ) {}

  groupSelectOpen = false;
  userPanelVisible = false;

  get isSysAdmin(): boolean {
    return this.userRole.isSysAdmin();
  }

  get isRootRoute(): boolean {
    const path = this.router.url.split('?')[0];
    return path === '/' || path === '';
  }

  get selectedGroup(): string {
    const first = this.allGroups[0];
    const firstName = first?.name ?? '';
    return this.userRole.getSelectTeam() || firstName || '';
  }

  get selectedGroupLabel(): string {
    return this.selectedGroup || '未选择';
  }

  ngOnInit(): void {
    this.userPreference
      .getShortcutLabel$('new_chat')
      .pipe(takeUntil(this.destroy$))
      .subscribe(label => {
        this.newChatTooltip = label ? `新建对话 ${label}` : '新建对话';
        this.cdr.markForCheck();
      });

    this.layoutService
      .getAgentSliderCollapsed()
      .pipe(takeUntil(this.destroy$))
      .subscribe((collapsed) => {
        this.collapsed = collapsed;
      });

    this.versionUpdateService
      .getHasUnviewedUpdate()
      .pipe(takeUntil(this.destroy$))
      .subscribe((hasUpdate) => {
        this.hasUnviewedUpdate = hasUpdate;
        this.cdr.markForCheck();
      });

    this.router.events
      .pipe(
        filter((e): e is NavigationEnd => e instanceof NavigationEnd),
        takeUntil(this.destroy$)
      )
      .subscribe(() => {
        this.syncRailActiveByRoute();
        this.cdr.markForCheck();
      });
    this.userRole.userInfoChange.pipe(takeUntil(this.destroy$)).subscribe(() => this.cdr.markForCheck());
    this.checkEndpoint();
    this.syncRailActiveByRoute();
  }

  isRailActive(key: 'new' | 'test' | 'dw' | 'scheduled-task' | 'task-dashboard' | 'data-dashboard' | 'system-admin' | 'plugin'): boolean {
    return this.activeRailKey === key;
  }

  onUserPanelVisibleChange(visible: boolean): void {
    if (!visible && this.groupSelectOpen) {
      this.userPanelVisible = true;
      this.cdr.markForCheck();
      return;
    }

    this.userPanelVisible = visible;
  }

  onGroupSelectOpenChange(open: boolean): void {
    this.groupSelectOpen = open;
    this.userPanelVisible = true;
  }

  stopEvent(event: Event): void {
    event.stopPropagation();
  }

  private syncRailActiveByRoute(): void {
    const path = this.router.url.split('?')[0];
    const queryParams = this.router.parseUrl(this.router.url).queryParams;
    const hasSelectedSession = typeof queryParams['session'] === 'string' && queryParams['session'].trim().length > 0;
    if (path === '/system-admin') {
      this.activeRailKey = 'system-admin';
      return;
    }
    if (path === '/test-task-list') {
      this.activeRailKey = 'test';
      return;
    }
    if (path === '/digital-worker') {
      this.activeRailKey = 'dw';
      return;
    }
    if (path === '/scheduled-task') {
      this.activeRailKey = 'scheduled-task';
      return;
    }
    if (path === '/task-dashboard') {
      this.activeRailKey = 'task-dashboard';
      return;
    }
    if (path === '/data-dashboard') {
      this.activeRailKey = 'data-dashboard';
      return;
    }
    if (this.features.webPlugin && path === '/plugin') {
      this.activeRailKey = 'plugin';
      return;
    }
    if (path === '/' || path === '') {
      this.activeRailKey = hasSelectedSession ? null : 'new';
    }
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  toggleCollapsed(): void {
    this.layoutService.setAgentSliderCollapsed(!this.collapsed);
  }

  newChat(): void {
    this.activeRailKey = 'new';
    this.resourcePreviewService.closePreview();

    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    this.inputRef.resetForNewChat();
    this.inputRef.inputMessage = '';
    const currentParams = { ...this.route.snapshot.queryParams };
    delete currentParams.session;
    this.router.navigate(['/'], {
      queryParams: currentParams,
      replaceUrl: true,
    });
  }

  openTestTaskList(): void {
    this.activeRailKey = 'test';
    this.router.navigate(['/test-task-list']);
  }

  openDigitalWorker(): void {
    this.activeRailKey = 'dw';
    this.resourcePreviewService.closePreview();
    this.router.navigate(['/digital-worker']);
  }

  openScheduledTask(): void {
    this.activeRailKey = 'scheduled-task';
    this.resourcePreviewService.closePreview();
    this.router.navigate(['/scheduled-task']);
  }

  openTaskDashboard(): void {
    this.activeRailKey = 'task-dashboard';
    this.resourcePreviewService.closePreview();
    this.router.navigate(['/task-dashboard']);
  }

  openDataDashboard(): void {
    this.activeRailKey = 'data-dashboard';
    this.resourcePreviewService.closePreview();
    this.router.navigate(['/data-dashboard']);
  }

  openPlugin(): void {
    this.activeRailKey = 'plugin';
    this.resourcePreviewService.closePreview();
    this.router.navigate(['/plugin']);
  }

  openSystemAdmin(): void {
    const currentPath = this.router.url.split('?')[0];
    // 已在系统管理页 → 切换返回进入前的来路
    if (currentPath === '/system-admin') {
      const target = this.routeBeforeSystemAdmin || '/';
      this.routeBeforeSystemAdmin = null;
      this.router.navigateByUrl(target);
      return;
    }
    // 进入系统管理 → 记住当前来路（含 query 参数）
    this.routeBeforeSystemAdmin = this.router.url;
    this.activeRailKey = 'system-admin';
    this.router.navigate(['/system-admin']);
  }

  checkEndpoint(): void {
    this.endpointActive = true;
    // this.agentOs.getStatus().subscribe({
    //   next: () => (this.endpointActive = true),
    //   error: () => (this.endpointActive = false)
    // });
  }

  openResourceCenter(): void {
    const tab = getDefaultResourceSettingsTab();
    if (!tab) {
      return;
    }
    this.openSettings.emit(tab);
  }

  onResourceClick(key: 'settings' | 'skills' | 'kb' | 'tools' | 'kbpilot'): void {
    const keyMap: Record<'settings' | 'skills' | 'kb' | 'tools' | 'kbpilot', 'basic' | 'skills' | 'kb' | 'tools' | 'kbpilot'> = {
      settings: 'basic',
      skills: 'skills',
      kb: 'kb',
      tools: 'tools',
      kbpilot: 'kbpilot',
    };
    this.openSettings.emit(keyMap[key]);
  }

  onGroupSelectChange(value: string): void {
    if (!value) {
      return;
    }
    this.userRole.changeSelectTeam(value);
  }

  getGroupLabel(g: { name?: string; group?: { name?: string }; id?: string | number }): string {
    return g.name ?? g.group?.name ?? (g.id != null ? String(g.id) : '');
  }

  logout(): void {
    this.userService.logout();
  }

  copyToken(): void {
    if (this.copyingToken) {
      return;
    }

    this.copyingToken = true;
    this.userService
      .getUserToken()
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: async (token) => {
          if (!token) {
            this.message.error('复制失败');
            this.copyingToken = false;
            return;
          }

          const copied = await this.utils.copyText(token);
          this.message[copied ? 'success' : 'error'](copied ? '复制成功' : '复制失败');
          this.copyingToken = false;
        },
        error: () => {
          this.message.error('复制失败');
          this.copyingToken = false;
        },
      });
  }

  refreshEndpoint(): void {
    this.checkEndpoint();
  }
}
