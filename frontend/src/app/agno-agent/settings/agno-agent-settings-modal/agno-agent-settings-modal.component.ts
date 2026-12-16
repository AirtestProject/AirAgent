import { Component, EventEmitter, HostListener, Input, OnChanges, OnDestroy, OnInit, Output, SimpleChanges } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { BehaviorSubject, Subject, interval, of } from 'rxjs';
import { catchError, distinctUntilChanged, filter, map, switchMap, take, takeUntil, tap, timeout } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { MermaidAPI } from 'ngx-markdown';
import { AgentSkillsService, EnabledDocset, EnabledSkill, KbDocset } from '../../../services/settings/agent-skills.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { GlobalStateService } from '../../../services/core/globalState.service';
import { AgentHelpDocService, HelpDocTabKey } from '../../../services/chat/agent-help-doc.service';
import { AgentChatInputRefService } from '../../../services/chat/agent-chat-input-ref.service';
import { AgentChatStateService } from '../../../services/chat/agent-chat-state.service';
import { WebSocketService } from '../../../services/core/web-socket.service';
import { UtilsService } from '../../../services/core/utils.service';
import { DigitalWorkerService } from '../../../services/digital-worker/digital-worker.service';
import {
  EXTERNAL_URLS,
  getImProductName,
  hasConfiguredUrl,
  isAppFeatureEnabled,
  isProjectConfigPageEnabled,
  isResourceSettingsTabEnabled,
  openExternalUrl,
} from '@config/app.config.helpers';
import {
  DEFAULT_MOUNT_SKILLS_GLOBAL_KEY,
  DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY,
  MANUAL_SKILLS_GLOBAL_KEY,
  MANUAL_DOCSETS_GLOBAL_KEY,
  SUGGEST_WORKERS_GLOBAL_KEY,
} from '@domain/mount';
import { HelpCenterNavKey, SettingsTabKey } from '../settings.types';

export type { SettingsTabKey } from '../settings.types';

/** 帮助文档 Markdown 查看器涉及的文档 key（由首页快捷入口深链打开） */
const HELP_DOC_VIEWER_KEYS: HelpDocTabKey[] = [
  'spec-analysis',
  'knowledge-transform',
  'testcase-gen',
  'test-agent',
  'bug-agent',
  'dev-guide',
  'integration-doc',
];

export type SettingsGroupKey = 'resource' | 'help';
export type SkillFilterTab = 'all' | 'default_mount' | 'manual' | 'disabled';
export type KbFilterTab = 'all' | 'default_mount' | 'manual' | 'disabled';
/** 项目配置子 tab */
export type ProjectConfigSubTab = 'hitl' | 'webhook' | 'monitor' | 'web-plugin' | 'redmine';
/** 系统配置子 tab */
export type SystemConfigSubTab = 'model';

/** tab 所属抽屉分组：资源中心 / 帮助 */
const TAB_GROUP_MAP: Record<SettingsTabKey, SettingsGroupKey> = {
  skills: 'resource',
  kb: 'resource',
  kbpilot: 'resource',
  connector: 'resource',
  'im-bot': 'resource',
  'project-config': 'resource',
  'system-config': 'resource',
  device: 'resource',
  tools: 'help',
  basic: 'help',
};

const SKILL_CATEGORIES: { value: string; label: string; icon: string; iconColor: string; bgColor: string }[] = [
  { value: '', label: '全部', icon: 'appstore', iconColor: '#3c83f6', bgColor: '#eff6ff' },
  { value: 'tools', label: '工具', icon: 'tool', iconColor: '#f59e0b', bgColor: '#fffbeb' },
  { value: 'development', label: '开发', icon: 'code', iconColor: '#629bfd', bgColor: '#eff6ff' },
  { value: 'data-ai', label: '数据 & AI', icon: 'bar-chart', iconColor: '#8b5cf6', bgColor: '#f5f3ff' },
  { value: 'business', label: '商业', icon: 'shop', iconColor: '#10b981', bgColor: '#ecfdf5' },
  { value: 'devops', label: 'DevOps', icon: 'rocket', iconColor: '#ec4899', bgColor: '#fdf2f8' },
  { value: 'testing-security', label: '测试 & 安全', icon: 'safety-certificate', iconColor: '#ef4444', bgColor: '#fef2f2' },
  { value: 'documentation', label: '文档', icon: 'file-text', iconColor: '#6366f1', bgColor: '#eef2ff' },
  { value: 'content-media', label: '内容 & 媒体', icon: 'picture', iconColor: '#14b8a6', bgColor: '#f0fdfa' },
  { value: 'research', label: '研究', icon: 'experiment', iconColor: '#f97316', bgColor: '#fff7ed' },
  { value: 'database', label: '数据库', icon: 'database', iconColor: '#14a5e9', bgColor: '#f0f9ff' },
  { value: 'planning', label: '规划', icon: 'calendar', iconColor: '#a855f7', bgColor: '#faf5ff' },
  { value: 'other', label: '其他', icon: 'folder', iconColor: '#6b7280', bgColor: '#f9fafb' },
];

interface ResourceTree {
  rootFiles: ResourceFile[];
  folders: ResourceFolder[];
}

interface ResourceFile {
  key: string;
  name: string;
}

interface ResourceFolder {
  name: string;
  path: string;
  files: ResourceFile[];
  folders: ResourceFolder[];
}

interface KbCardViewModel {
  docsetKey: string;
  docsetId: string;
  name: string;
  description: string;
  env: string;
  envLabel: string;
  iconUrl: string;
  showIconImage: boolean;
  labels: string[];
  enabled: boolean;
  defaultMount: boolean;
  enabledId: number;
  enableLoading: boolean;
  mountLoading: boolean;
  source: KbDocset;
}

@Component({
  selector: 'app-agno-agent-settings-modal',
  templateUrl: './agno-agent-settings-modal.component.html',
  styleUrls: ['./agno-agent-settings-modal.component.less'],
})
export class AgnoAgentSettingsModalComponent implements OnInit, OnChanges, OnDestroy {
  @Input() visible = false;
  @Input() activeTab: SettingsTabKey = 'basic';
  @Input() activeHelpDocTab: HelpDocTabKey = 'qa-platform-intro';
  /** 帮助中心导航项深链（`?help=<key>`），null = 按 activeTab 推导 */
  @Input() helpCenterNav: HelpCenterNavKey | null = null;
  @Input() deeplinkProjectId: number | null = null;
  @Input() deeplinkSessionId: string | null = null;

  @Output() visibleChange = new EventEmitter<boolean>();
  @Output() activeTabChange = new EventEmitter<SettingsTabKey>();

  readonly WEB_PLUGIN_ENABLED = isAppFeatureEnabled('webPlugin');

  readonly tabs: { key: SettingsTabKey; label: string }[] = [
    { key: 'skills', label: '技能管理' },
    { key: 'kb', label: '知识库数据集' },
    { key: 'connector', label: '连接器' },
    { key: 'kbpilot', label: 'KBPilot 配置' },
    { key: 'device', label: '设备管理' },
    { key: 'im-bot', label: `${getImProductName()}机器人` },
    { key: 'project-config', label: '项目配置' },
    { key: 'system-config', label: '系统配置' },
    { key: 'tools', label: '更新日志' },
    { key: 'basic', label: '帮助文档' },
  ];
  /** 资源中心 Tab：配置开关过滤后，再叠加系统管理员判定 */
  resourceVisibleTabs: { key: SettingsTabKey; label: string }[] = [];
  readonly tabIconMap: Record<SettingsTabKey, string> = {
    basic: 'setting',
    skills: 'appstore',
    kb: 'book',
    connector: 'api',
    kbpilot: 'align-left',
    'im-bot': 'robot',
    'project-config': 'project',
    'system-config': 'setting',
    device: 'mobile',
    tools: 'tool',
  };
  /** 项目配置子 tab；web-plugin 随 features.webPlugin，需求管理系统等随 projectConfigPages */
  readonly visibleProjectConfigSubTabs: { key: ProjectConfigSubTab; label: string }[] = (
    [
      { key: 'hitl', label: 'HITL配置' },
      { key: 'webhook', label: 'Webhook规则' },
      { key: 'monitor', label: '超时及监控配置' },
      { key: 'redmine', label: 'Redmine配置' },
      { key: 'web-plugin', label: 'Web 插件' },
    ] as { key: ProjectConfigSubTab; label: string }[]
  ).filter((tab) => {
    if (tab.key === 'web-plugin') {
      return this.WEB_PLUGIN_ENABLED;
    }
    return isProjectConfigPageEnabled(tab.key);
  });
  activeProjectConfigSubTab: ProjectConfigSubTab = this.visibleProjectConfigSubTabs[0]?.key ?? 'hitl';
  /** 系统配置子 tab */
  readonly systemConfigSubTabs: { key: SystemConfigSubTab; label: string }[] = [
    { key: 'model', label: 'Model设置' },
  ];
  activeSystemConfigSubTab: SystemConfigSubTab = 'model';
  readonly helpDocTabs: { key: HelpDocTabKey; label: string }[] = [
    { key: 'qa-platform-intro', label: 'QA Agent平台介绍' },
    { key: 'spec-analysis', label: 'Spec文档分析' },
    { key: 'knowledge-transform', label: '知识库转化' },
    { key: 'testcase-gen', label: '测试用例生成' },
    { key: 'test-agent', label: 'TestAgent' },
    { key: 'bug-agent', label: 'BugAgent' },
    { key: 'dev-guide', label: '开发指南' },
    { key: 'integration-doc', label: '接入文档' },
  ];
  readonly categories = SKILL_CATEGORIES;
  activeHelpDoc: HelpDocTabKey = 'qa-platform-intro';
  /** 帮助文档正文（已按配置解析联系人 / 示例账号占位符） */
  helpDocMarkdown = '';
  helpDocLoadState: 'idle' | 'loading' | 'ready' | 'error' = 'idle';
  /** 帮助文档加载请求；null = 尚未请求 */
  private readonly helpDocRequest$ = new BehaviorSubject<HelpDocTabKey | null>(null);

  /** 当前激活 tab 所属的抽屉分组 */
  get activeGroup(): SettingsGroupKey {
    return TAB_GROUP_MAP[this.activeTab];
  }

  /** 抽屉标题 */
  get drawerTitle(): string {
    return this.activeGroup === 'resource' ? '资源中心' : '帮助中心';
  }

  /** 帮助分组下：当前是否展示帮助文档 Markdown 查看器（由首页快捷入口深链触发） */
  get isHelpDocViewerMode(): boolean {
    return this.activeGroup === 'help' && HELP_DOC_VIEWER_KEYS.includes(this.activeHelpDoc);
  }

  /** 帮助分组下：当前是否展示新版「帮助中心」两栏布局 */
  get isHelpCenterMode(): boolean {
    return this.activeGroup === 'help' && !this.isHelpDocViewerMode;
  }

  /** 帮助中心左侧导航的初始项：深链指定 > 更新日志 tab → changelog > 平台介绍 */
  get helpCenterInitialNav(): HelpCenterNavKey {
    return this.helpCenterNav ?? (this.activeTab === 'tools' ? 'changelog' : 'platform-intro');
  }

  /** 帮助文档 Mermaid 渲染配置，与浅色文档背景协调 */
  readonly helpDocsMermaidOptions: MermaidAPI.Config = {
    theme: MermaidAPI.Theme.Default,
    securityLevel: MermaidAPI.SecurityLevel.Strict,
    flowchart: {
      useMaxWidth: true,
      htmlLabels: true,
    },
    sequence: { useMaxWidth: true },
  };

  searchValue = '';
  pageIndex = 1;
  pageSize = 12;
  count = 0;
  loading = false;
  enabledSkillsLoading = false;

  /** 技能过滤 Tab：全部 | 默认挂载 | 手动调用 | 未开启 */
  skillFilterTab: SkillFilterTab = 'all';
  readonly skillFilterTabs: { key: SkillFilterTab; label: string }[] = [
    { key: 'all', label: '全部' },
    { key: 'default_mount', label: '默认挂载' },
    { key: 'manual', label: '手动调用' },
    { key: 'disabled', label: '未开启' },
  ];

  skillList: any[] = [];
  /** skillId → { enabledId, defaultMount } */
  enabledSkillMap: Record<string, { enabledId: number; defaultMount: boolean }> = {};
  skillToggleLoadingMap: Record<string, boolean> = {};
  mountToggleLoadingMap: Record<string, boolean> = {};

  kbList: KbDocset[] = [];
  kbCardList: KbCardViewModel[] = [];
  kbLoading = false;
  kbSearchValue = '';
  kbEnv: 'office' | 'idc' | null = 'idc';
  kbPageIndex = 1;
  kbPageSize = 12;
  kbTotal = 0;
  enabledDocsetsLoading = false;
  /** docsetKey → { enabledId, defaultMount } */
  enabledDocsetMap: Record<string, { enabledId: number; defaultMount: boolean }> = {};
  docsetToggleLoadingMap: Record<string, boolean> = {};
  docsetMountToggleLoadingMap: Record<string, boolean> = {};
  /** 知识库过滤 Tab：全部 | 默认挂载 | 手动调用 | 未开启 */
  kbFilterTab: KbFilterTab = 'all';
  readonly kbFilterTabs: { key: KbFilterTab; label: string }[] = [
    { key: 'all', label: '全部' },
    { key: 'default_mount', label: '默认挂载' },
    { key: 'manual', label: '手动调用' },
    { key: 'disabled', label: '未开启' },
  ];

  previewVisible = false;
  previewLoading = false;
  previewSkill: any = null;
  previewDrawerWidth = 900;
  /** 抽屉是否全屏铺满 */
  isFullscreen = false;
  selectedResourceFile = 'SKILL.md';
  resourceFoldersOpen: Record<string, boolean> = {};
  resourceTree: ResourceTree = { rootFiles: [], folders: [] };
  resourceFileCount = 0;

  private destroy$ = new Subject<void>();
  private currentGroupName = '';
  private previewDrawerResizing = false;
  private previewDrawerResizeStartX = 0;
  private previewDrawerResizeStartWidth = 900;

  constructor(
    private agentSkillsService: AgentSkillsService,
    private userRole: UserRoleService,
    private msg: NzMessageService,
    private globalState: GlobalStateService,
    private inputRef: AgentChatInputRefService,
    private chatState: AgentChatStateService,
    private route: ActivatedRoute,
    private router: Router,
    private webSocketService: WebSocketService,
    private utilsService: UtilsService,
    private digitalWorkerService: DigitalWorkerService,
    private helpDocService: AgentHelpDocService
  ) {
    this.refreshResourceVisibleTabs();
  }

  ngOnInit(): void {
    this.refreshResourceVisibleTabs();
    this.currentGroupName = this.getGroupName();
    this.globalState.register(MANUAL_SKILLS_GLOBAL_KEY, []);
    this.globalState.register(DEFAULT_MOUNT_SKILLS_GLOBAL_KEY, []);
    this.globalState.register(MANUAL_DOCSETS_GLOBAL_KEY, []);
    this.globalState.register(DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY, []);
    this.globalState.register(SUGGEST_WORKERS_GLOBAL_KEY, []);
    this.loadEnabledDocsets();
    this.refreshSuggestWorkersGlobalState();
    this.userRole.userInfoChange
      .pipe(takeUntil(this.destroy$))
      .subscribe(() => {
        this.refreshResourceVisibleTabs();
        this.ensureActiveResourceTab();
      });
    this.userRole.selectTeamChange
      .pipe(
        map((groupName) => (groupName ?? '').trim()),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe((groupName: string) => {
        this.currentGroupName = groupName;
        this.pageIndex = 1;
        this.kbPageIndex = 1;
        this.closeSkillPreview();
        this.loadEnabledDocsets();
        this.refreshSuggestWorkersGlobalState();
        this.loadSkillsData();
        this.loadKbList();
      });

    this.helpDocRequest$
      .pipe(
        filter((tab): tab is HelpDocTabKey => tab !== null),
        tap(() => {
          this.helpDocMarkdown = '';
          this.helpDocLoadState = 'loading';
        }),
        switchMap((tab) =>
          this.helpDocService.loadMarkdown(tab).pipe(
            map((markdown) => ({ markdown, failed: false })),
            catchError(() => of({ markdown: '', failed: true }))
          )
        ),
        takeUntil(this.destroy$)
      )
      .subscribe(({ markdown, failed }) => {
        this.helpDocMarkdown = markdown;
        this.helpDocLoadState = failed ? 'error' : 'ready';
      });
  }

  ngOnChanges(changes: SimpleChanges): void {
    const visibleChanged = changes['visible'];
    const tabChanged = changes['activeTab'];
    const helpDocChanged = changes['activeHelpDocTab'];

    this.refreshResourceVisibleTabs();
    this.ensureActiveResourceTab();

    if (visibleChanged && !this.visible) {
      this.closeSkillPreview();
      return;
    }

    if (visibleChanged && this.visible) {
      if (this.activeTab === 'skills') {
        this.loadSkillsData();
      } else if (this.activeTab === 'kb') {
        this.loadKbData();
      }
      this.requestHelpDocMarkdown();
    }

    if (tabChanged && this.activeTab !== 'skills') {
      this.closeSkillPreview();
    }

    if ((helpDocChanged || tabChanged) && this.activeTab === 'basic') {
      this.syncActiveHelpDoc();
      this.requestHelpDocMarkdown();
    }
  }

  ngOnDestroy(): void {
    this.stopPreviewDrawerResize();
    this.destroy$.next();
    this.destroy$.complete();
  }

  closeModal(): void {
    this.visibleChange.emit(false);
    this.stopPreviewDrawerResize();
    this.closeSkillPreview();
  }

  toggleFullscreen(): void {
    this.isFullscreen = !this.isFullscreen;
  }

  trySpecAnalysis(): void {
    const targetGroup = '_demo';
    const prompt = '/sepc-analyze-skill-demo 帮我分析下Redmine单号42785的spec文档';
    const currentGroup = (this.userRole.getSelectTeam() ?? '').trim();

    if (currentGroup === targetGroup) {
      this.startNewSessionAndSubmit(prompt);
      return;
    }

    this.userRole.selectTeamChange
      .pipe(
        map((groupName) => String(groupName ?? '').trim()),
        filter((groupName) => groupName === targetGroup),
        take(1)
      )
      .subscribe(() => {
        this.waitWsConnectedThenStart(prompt);
      });

    this.userRole.changeSelectTeam(targetGroup);
  }

  tryKnowledgeTransform(): void {
    const targetGroup = '_demo';
    const prompt = '/top-real-knowledge-manage 帮我对远程知识库进行知识转化';
    const currentGroup = (this.userRole.getSelectTeam() ?? '').trim();

    if (currentGroup === targetGroup) {
      this.startNewSessionAndSubmit(prompt);
      return;
    }

    this.userRole.selectTeamChange
      .pipe(
        map((groupName) => String(groupName ?? '').trim()),
        filter((groupName) => groupName === targetGroup),
        take(1)
      )
      .subscribe(() => {
        this.waitWsConnectedThenStart(prompt);
      });

    this.userRole.changeSelectTeam(targetGroup);
  }

  tryTestAgent(): void {
    if (!hasConfiguredUrl(EXTERNAL_URLS.testAgent.origin)) {
      return;
    }
    openExternalUrl(EXTERNAL_URLS.testAgent.origin);
  }

  tryBugAgent(): void {
    const targetGroup = '_demo';
    const prompt = '检查TestAgent测试任务session为b5a87c20的全部测试用例是否通过';
    const currentGroup = (this.userRole.getSelectTeam() ?? '').trim();

    if (currentGroup === targetGroup) {
      this.startNewSessionAndSubmit(prompt);
      return;
    }

    this.userRole.selectTeamChange
      .pipe(
        map((groupName) => String(groupName ?? '').trim()),
        filter((groupName) => groupName === targetGroup),
        take(1)
      )
      .subscribe(() => {
        this.waitWsConnectedThenStart(prompt);
      });

    this.userRole.changeSelectTeam(targetGroup);
  }

  private fillAndClose(prompt: string): void {
    this.inputRef.inputMessage = prompt;
    this.inputRef.notifyUserInput(prompt);
    this.closeModal();
    requestAnimationFrame(() => {
      const editor = document.querySelector('.agno-input__field') as HTMLDivElement | null;
      if (!editor) {
        return;
      }
      editor.focus();
      const selection = window.getSelection();
      if (!selection) {
        return;
      }
      const range = document.createRange();
      range.selectNodeContents(editor);
      range.collapse(false);
      selection.removeAllRanges();
      selection.addRange(range);
    });
  }

  private startNewSessionAndSubmit(prompt: string): void {
    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    const currentParams = { ...this.route.snapshot.queryParams };
    delete currentParams.session;
    this.router.navigate(['/'], {
      queryParams: currentParams,
      replaceUrl: true,
    });

    this.inputRef.inputMessage = prompt;
    this.inputRef.notifyUserInput(prompt);
    this.closeModal();

    requestAnimationFrame(() => {
      const editor = document.querySelector('.agno-input__field') as HTMLDivElement | null;
      if (!editor) {
        return;
      }
      editor.focus();
      const selection = window.getSelection();
      if (!selection) {
        return;
      }
      const range = document.createRange();
      range.selectNodeContents(editor);
      range.collapse(false);
      selection.removeAllRanges();
      selection.addRange(range);
      this.submitWhenReady();
    });
  }

  private submitWhenReady(): void {
    interval(120)
      .pipe(
        filter(() => this.webSocketService.isConnected('chat') && this.inputRef.getCanSend()),
        take(1),
        timeout(8000),
        takeUntil(this.destroy$)
      )
      .subscribe({
        next: () => this.inputRef.submit(),
        error: () => this.msg.warning('自动发送失败，请点击发送按钮重试'),
      });
  }

  private waitWsConnectedThenStart(prompt: string): void {
    interval(150)
      .pipe(
        filter(() => this.webSocketService.isConnected('chat')),
        take(1),
        timeout(10000),
        takeUntil(this.destroy$)
      )
      .subscribe({
        next: () => this.startNewSessionAndSubmit(prompt),
        error: () => this.msg.warning('切换组后等待 WS 连接超时，请稍后重试'),
      });
  }

  private refreshResourceVisibleTabs(): void {
    const isAdmin = this.userRole.isSysAdmin();
    this.resourceVisibleTabs = this.tabs.filter((tab) => {
      if (TAB_GROUP_MAP[tab.key] !== 'resource') {
        return false;
      }
      if (!isResourceSettingsTabEnabled(tab.key)) {
        return false;
      }
      if (tab.key === 'system-config' && !isAdmin) {
        return false;
      }
      return true;
    });
  }

  private ensureActiveResourceTab(): void {
    if (TAB_GROUP_MAP[this.activeTab] !== 'resource') {
      return;
    }
    if (this.resourceVisibleTabs.some((tab) => tab.key === this.activeTab)) {
      return;
    }
    const fallback = this.resourceVisibleTabs[0]?.key;
    if (!fallback) {
      return;
    }
    this.activeTab = fallback;
    this.activeTabChange.emit(fallback);
  }

  setActiveTab(tab: SettingsTabKey): void {
    if (TAB_GROUP_MAP[tab] === 'resource' && !this.resourceVisibleTabs.some((item) => item.key === tab)) {
      return;
    }
    if (this.activeTab === tab) {
      return;
    }

    this.activeTab = tab;
    this.activeTabChange.emit(tab);

    if (tab === 'basic') {
      this.syncActiveHelpDoc();
      this.closeSkillPreview();
      return;
    }

    if (tab === 'skills' && this.visible) {
      this.loadSkillsData();
      return;
    }

    if (tab === 'kb' && this.visible) {
      this.loadKbData();
      return;
    }

    this.closeSkillPreview();
  }

  setProjectConfigSubTab(subTab: ProjectConfigSubTab): void {
    if (!this.visibleProjectConfigSubTabs.some((item) => item.key === subTab)) {
      return;
    }
    this.activeProjectConfigSubTab = subTab;
  }

  setSystemConfigSubTab(subTab: SystemConfigSubTab): void {
    this.activeSystemConfigSubTab = subTab;
  }

  setActiveHelpDocTab(tab: HelpDocTabKey): void {
    if (this.activeHelpDoc === tab) {
      if (this.helpDocLoadState === 'error') {
        this.requestHelpDocMarkdown();
      }
      return;
    }

    this.activeHelpDoc = tab;
    this.requestHelpDocMarkdown();
  }

  /** 帮助文档查看器模式下按当前 Tab 加载 Markdown（配置为空时整行不展示） */
  private requestHelpDocMarkdown(): void {
    if (!this.isHelpDocViewerMode) {
      return;
    }
    this.helpDocRequest$.next(this.activeHelpDoc);
  }

  onSkillSearch(): void {
    this.pageIndex = 1;
    this.loadSkills();
  }

  onPageChange(page: number): void {
    this.pageIndex = page;
    this.loadSkills();
  }

  get hasSkillMarkdownFile(): boolean {
    const content = this.previewSkill?.contentCn ?? this.previewSkill?.content;
    return typeof content === 'string' && content.length > 0;
  }

  onKbSearch(): void {
    this.kbPageIndex = 1;
    this.loadKbList();
  }

  onKbEnvChange(): void {
    this.kbPageIndex = 1;
    this.loadKbList();
  }

  onKbPageChange(page: number): void {
    this.kbPageIndex = page;
    this.loadKbList();
  }

  onKbFilterTabChange(tab: KbFilterTab): void {
    if (this.kbFilterTab === tab) return;
    this.kbFilterTab = tab;
    this.kbPageIndex = 1;
    this.loadKbList();
  }

  onKbEnabledSwitchChange(card: KbCardViewModel, enabled: boolean): void {
    this.setDocsetEnabled(card, enabled);
  }

  onKbMountModeChange(card: KbCardViewModel, defaultMount: boolean): void {
    const info = this.lookupEnabledDocsetInfo(card.docsetId, card.source);
    const enabledId = info?.enabledId ?? card.enabledId;
    if (!enabledId) return;
    if ((info?.defaultMount ?? card.defaultMount) === defaultMount) return;

    const groupName = this.getGroupName();
    if (!groupName) return;

    this.docsetMountToggleLoadingMap = { ...this.docsetMountToggleLoadingMap, [card.docsetKey]: true };
    this.rebuildKbCardList();

    this.agentSkillsService.updateDocsetEnabledMount(enabledId, { defaultMount, groupName }).subscribe({
      next: (res: any) => {
        this.docsetMountToggleLoadingMap = { ...this.docsetMountToggleLoadingMap, [card.docsetKey]: false };
        this.enabledDocsetMap = {
          ...this.enabledDocsetMap,
          [card.docsetKey]: { enabledId, defaultMount },
        };
        if (res?.warning) {
          this.msg.warning(res.warning);
        }
        this.loadEnabledDocsets();
        if (this.kbFilterTab !== 'all') {
          this.loadKbList();
        } else {
          this.rebuildKbCardList();
        }
      },
      error: () => {
        this.docsetMountToggleLoadingMap = { ...this.docsetMountToggleLoadingMap, [card.docsetKey]: false };
        this.rebuildKbCardList();
        this.msg.error('切换挂载方式失败');
      },
    });
  }

  copyDocsetId(card: KbCardViewModel, event: Event): void {
    event.stopPropagation();
    event.preventDefault();
    if (!card.docsetId) return;
    this.utilsService.copyText(card.docsetId).then((ok) => {
      if (ok) {
        this.msg.success('已复制 ID');
      } else {
        this.msg.error('复制失败');
      }
    });
  }

  isSkillEnabled(item: any): boolean {
    const id = this.getItemSkillId(item);
    return !!id && !!this.enabledSkillMap[id];
  }

  getSkillMountLabel(item: any): string {
    const id = this.getItemSkillId(item);
    const info = id ? this.enabledSkillMap[id] : null;
    return info?.defaultMount ? '默认挂载' : '手动调用';
  }

  isSkillDefaultMount(item: any): boolean {
    const id = this.getItemSkillId(item);
    return !!id && !!this.enabledSkillMap[id]?.defaultMount;
  }

  isMountToggleLoading(item: any): boolean {
    const id = this.getItemSkillId(item);
    return !!id && !!this.mountToggleLoadingMap[id];
  }

  onMountModeChange(item: any, defaultMount: boolean): void {
    const skillId = this.getItemSkillId(item);
    if (!skillId) return;
    const info = this.enabledSkillMap[skillId];
    if (!info?.enabledId) return;
    if (info.defaultMount === defaultMount) return;

    const groupName = this.getGroupName();
    if (!groupName) return;

    this.mountToggleLoadingMap = { ...this.mountToggleLoadingMap, [skillId]: true };

    this.agentSkillsService.updateSkillEnabledMount(info.enabledId, { defaultMount, groupName }).subscribe({
      next: (res: any) => {
        this.mountToggleLoadingMap = { ...this.mountToggleLoadingMap, [skillId]: false };
        this.enabledSkillMap = {
          ...this.enabledSkillMap,
          [skillId]: { ...info, defaultMount },
        };
        if (res?.warning) {
          this.msg.warning(res.warning);
        }
        // 重新加载启用列表以同步 GlobalState（手动调用/默认挂载列表）
        this.loadEnabledSkills();
        if (this.skillFilterTab !== 'all') {
          this.loadSkills();
        }
      },
      error: () => {
        this.mountToggleLoadingMap = { ...this.mountToggleLoadingMap, [skillId]: false };
        this.msg.error('切换挂载方式失败');
      },
    });
  }

  onSkillFilterTabChange(tab: SkillFilterTab): void {
    if (this.skillFilterTab === tab) return;
    this.skillFilterTab = tab;
    this.pageIndex = 1;
    this.loadSkills();
  }

  isSkillToggleLoading(item: any): boolean {
    const id = this.getItemSkillId(item);
    return !!id && !!this.skillToggleLoadingMap[id];
  }

  onSkillEnabledSwitchChange(item: any, enabled: boolean): void {
    this.setSkillEnabled(item, enabled);
  }

  toggleCardSkillEnabled(item: any, event: MouseEvent): void {
    event.preventDefault();
    event.stopPropagation();

    this.setSkillEnabled(item, !this.isSkillEnabled(item));
  }

  private setSkillEnabled(item: any, enabled: boolean): void {
    const groupName = this.getGroupName();
    const skillId = this.getItemSkillId(item);
    if (!groupName || !skillId || this.skillToggleLoadingMap[skillId]) {
      return;
    }

    const isEnabled = !!this.enabledSkillMap[skillId];
    if (isEnabled === enabled) {
      return;
    }

    this.skillToggleLoadingMap = { ...this.skillToggleLoadingMap, [skillId]: true };

    const action$ = enabled
      ? this.agentSkillsService.enableSkill({
          skillId,
          skillName: item?.name ?? skillId,
          displayName: this.getSkillName(item),
          groupName,
          description: item?.description ?? '',
          currentVersion: item?.currentVersion ?? item?.current_version ?? '',
          category: item?.category ?? '',
        })
      : this.agentSkillsService.disableSkills({
          groupName,
          skillIds: [skillId],
        });

    action$.subscribe({
      next: (res: any) => {
        this.skillToggleLoadingMap = { ...this.skillToggleLoadingMap, [skillId]: false };
        const nextEnabledMap = { ...this.enabledSkillMap };
        if (enabled) {
          const enabledId = res?.id ?? 0;
          const defaultMount = !!res?.defaultMount;
          nextEnabledMap[skillId] = { enabledId, defaultMount };
          this.msg.success('技能已启用');
          if (res?.warning) {
            this.msg.warning(res.warning);
          }
        } else {
          delete nextEnabledMap[skillId];
          this.msg.error('技能已关闭');
        }
        this.enabledSkillMap = nextEnabledMap;
        // 重新加载启用列表以同步 GlobalState（手动调用/默认挂载列表）
        this.loadEnabledSkills();
        if (this.skillFilterTab !== 'all') {
          this.loadSkills();
        }
      },
      error: () => {
        this.skillToggleLoadingMap = { ...this.skillToggleLoadingMap, [skillId]: false };
        this.msg.error(enabled ? '启用技能失败' : '取消启用失败');
      },
    });
  }

  openSkillPreview(item: any, event?: Event): void {
    event?.preventDefault();
    event?.stopPropagation();

    const skillId = this.getItemSkillId(item);
    if (!skillId) {
      return;
    }

    this.previewVisible = true;
    this.previewLoading = true;
    this.previewSkill = null;
    this.selectedResourceFile = '';
    this.resourceFoldersOpen = {};
    this.resourceTree = { rootFiles: [], folders: [] };
    this.resourceFileCount = 0;

    this.agentSkillsService.getSkillDetail(skillId).subscribe({
      next: (res) => {
        this.previewSkill = res;
        this.resourceTree = this.buildResourceTree();
        const keys = this.getAllResourceKeys();
        this.resourceFileCount = keys.length;
        this.selectedResourceFile = this.getDefaultResourceKey(keys);
        this.previewLoading = false;
      },
      error: () => {
        this.previewLoading = false;
        this.previewSkill = null;
        this.msg.error('技能详情加载失败');
      },
    });
  }

  closeSkillPreview(): void {
    this.stopPreviewDrawerResize();
    this.previewVisible = false;
    this.previewLoading = false;
    this.previewSkill = null;
    this.selectedResourceFile = '';
    this.resourceFoldersOpen = {};
    this.resourceTree = { rootFiles: [], folders: [] };
    this.resourceFileCount = 0;
  }

  onPreviewDrawerResizeStart(event: MouseEvent): void {
    if (!this.previewVisible || this.isMobileLayout()) {
      return;
    }

    event.preventDefault();
    event.stopPropagation();

    this.previewDrawerResizing = true;
    this.previewDrawerResizeStartX = event.clientX;
    this.previewDrawerResizeStartWidth = this.previewDrawerWidth;
    document.body.classList.add('agno-resize-drawer-active');
  }

  @HostListener('document:mousemove', ['$event'])
  onDocumentMouseMove(event: MouseEvent): void {
    if (!this.previewDrawerResizing) {
      return;
    }

    const delta = this.previewDrawerResizeStartX - event.clientX;
    const nextWidth = this.previewDrawerResizeStartWidth + delta;
    this.previewDrawerWidth = this.clampPreviewDrawerWidth(nextWidth);
  }

  @HostListener('document:mouseup')
  onDocumentMouseUp(): void {
    this.stopPreviewDrawerResize();
  }

  getPreviewDrawerStyle(): { [key: string]: string | number } {
    if (this.isMobileLayout()) {
      return {};
    }

    return {
      '--skill-preview-drawer-width': `${this.previewDrawerWidth}px`,
    };
  }

  selectResourceFile(key: string): void {
    if (!key) {
      return;
    }

    if (!this.getAllResourceKeys().includes(key)) {
      return;
    }

    this.selectedResourceFile = key;
  }

  isFolderOpen(folderName: string): boolean {
    return this.resourceFoldersOpen[folderName] !== false;
  }

  toggleFolder(folderName: string): void {
    this.resourceFoldersOpen[folderName] = !this.isFolderOpen(folderName);
  }

  getSelectedResourceFrontmatterAndBody(): { frontmatter: { key: string; value: string }[]; body: string } {
    const raw = this.normalizeMarkdownDocument(this.getSelectedResourceRaw());
    const match = raw.match(/^---\s*\n([\s\S]*?)\n---\s*\n?/);
    const body = match ? raw.slice(match[0].length).trim() : raw;
    const frontmatter: { key: string; value: string }[] = [];

    if (match) {
      const block = match[1].trim();
      for (const line of block.split(/\n/)) {
        const colon = line.indexOf(':');
        if (colon > 0) {
          frontmatter.push({
            key: line.slice(0, colon).trim(),
            value: line
              .slice(colon + 1)
              .trim()
              .replace(/^['"]|['"]$/g, ''),
          });
        }
      }
    }

    return { frontmatter, body };
  }

  onHelpDocLinkClick(event: MouseEvent): void {
    const anchor = (event.target as HTMLElement).closest('a');
    if (!anchor) return;
    const href = anchor.getAttribute('href');
    if (!href || href.startsWith('#')) return;
    event.preventDefault();
    window.open(href, '_blank', 'noopener,noreferrer');
  }

  onResourcePreviewClick(event: MouseEvent): void {
    const anchor = (event.target as HTMLElement).closest('a');
    if (!anchor) {
      return;
    }

    const href = anchor.getAttribute('href');
    const key = this.getResourceKeyByHref(href ?? '');
    if (!key) {
      return;
    }

    event.preventDefault();
    event.stopPropagation();

    this.selectResourceFile(key);
    if (key.includes('/')) {
      const folderName = key.replace(/\/[^/]+$/, '');
      if (this.resourceFoldersOpen[folderName] === false) {
        this.resourceFoldersOpen[folderName] = true;
      }
    }
  }

  getTabIcon(tab: SettingsTabKey): string {
    return this.tabIconMap[tab] ?? 'setting';
  }

  getSkillName(item: any): string {
    return item?.displayName ?? item?.name ?? item?.title ?? '未命名';
  }

  getSkillDesc(item: any): string {
    return item?.descriptionCn ?? item?.description ?? item?.summary ?? '暂无描述';
  }

  hasSkillLogo(item: any): boolean {
    const logo = item?.logo;
    return typeof logo === 'string' && logo.trim().length > 0;
  }

  getSkillCategoryLabel(item: any): string {
    return this.getCategoryMeta(item?.category).label;
  }

  getSkillCategoryIcon(item: any): string {
    return this.getCategoryMeta(item?.category).icon;
  }

  getSkillCategoryIconColor(item: any): string {
    return this.getCategoryMeta(item?.category).iconColor;
  }

  getSkillCategoryBgColor(item: any): string {
    return this.getCategoryMeta(item?.category).bgColor;
  }

  getSkillUpdatedAt(item: any): string {
    const value = item?.updatedAt ?? item?.createdAt;
    if (!value) {
      return '未知时间';
    }

    const date = typeof value === 'number' ? new Date(value < 1e12 ? value * 1000 : value) : new Date(value);
    if (Number.isNaN(date.getTime())) {
      return '未知时间';
    }

    const month = `${date.getMonth() + 1}`.padStart(2, '0');
    const day = `${date.getDate()}`.padStart(2, '0');
    return `${date.getFullYear()}-${month}-${day}`;
  }

  getSkillVersion(item: any): string {
    return item?.currentVersion ?? item?.version ?? '1.0.0';
  }

  copySkillId(item: any, event: Event): void {
    event.stopPropagation();
    event.preventDefault();
    const id = this.getItemSkillId(item);
    if (!id) {
      return;
    }
    this.utilsService.copyText(id).then((ok) => {
      if (ok) {
        this.msg.success('已复制 ID');
      } else {
        this.msg.error('复制失败');
      }
    });
  }

  private loadKbData(): void {
    this.loadKbList();
    this.loadEnabledDocsets();
  }

  private setDocsetEnabled(card: KbCardViewModel, enabled: boolean): void {
    const groupName = this.getGroupName();
    const docsetId = card.docsetId;
    if (!groupName || !docsetId || this.docsetToggleLoadingMap[card.docsetKey]) {
      return;
    }

    const currentlyEnabled = this.isKbDocsetEnabled(docsetId);
    if (currentlyEnabled === enabled) {
      return;
    }

    this.docsetToggleLoadingMap = { ...this.docsetToggleLoadingMap, [card.docsetKey]: true };
    this.rebuildKbCardList();

    const labels = card.labels;
    const action$ = enabled
      ? this.agentSkillsService.enableDocset({
          docsetId,
          name: card.name,
          groupName,
          description: card.description,
          hierarchicalLabels: labels,
          env: card.env,
        })
      : this.agentSkillsService.disableDocsets({
          groupName,
          docsetIds: [docsetId],
        });

    action$.subscribe({
      next: (res: any) => {
        this.docsetToggleLoadingMap = { ...this.docsetToggleLoadingMap, [card.docsetKey]: false };
        const nextEnabledMap = { ...this.enabledDocsetMap };
        if (enabled) {
          const enabledId = res?.id ?? 0;
          const defaultMount = !!res?.defaultMount;
          nextEnabledMap[card.docsetKey] = { enabledId, defaultMount };
          this.patchKbListDocsetEnabled(docsetId, { enabled: true, enabledId, defaultMount });
          this.msg.success('知识库已启用');
          if (res?.warning) {
            this.msg.warning(res.warning);
          }
        } else {
          this.removeEnabledDocsetMapEntries(nextEnabledMap, docsetId, card.source);
          this.patchKbListDocsetEnabled(docsetId, { enabled: false, enabledId: null, defaultMount: false });
          this.msg.error('知识库已关闭');
        }
        this.enabledDocsetMap = nextEnabledMap;
        this.rebuildKbCardList();
        this.loadEnabledDocsets();
        if (this.kbFilterTab !== 'all') {
          this.loadKbList();
        }
      },
      error: () => {
        this.docsetToggleLoadingMap = { ...this.docsetToggleLoadingMap, [card.docsetKey]: false };
        this.rebuildKbCardList();
        this.msg.error(enabled ? '启用知识库失败' : '取消启用失败');
      },
    });
  }

  private loadKbList(): void {
    const groupName = this.getGroupName();
    if (!groupName) {
      this.kbList = [];
      this.kbTotal = 0;
      this.kbLoading = false;
      return;
    }

    const params: {
      group_name: string;
      env?: 'office' | 'idc';
      search?: string;
      limit: number;
      offset: number;
      enabled?: boolean;
      default_mount?: boolean;
    } = {
      group_name: groupName,
      search: this.kbSearchValue.trim(),
      limit: this.kbPageSize,
      offset: (this.kbPageIndex - 1) * this.kbPageSize,
    };

    if (this.kbEnv) {
      params.env = this.kbEnv;
    }

    switch (this.kbFilterTab) {
      case 'default_mount':
        params.default_mount = true;
        params.enabled = true;
        break;
      case 'manual':
        params.default_mount = false;
        params.enabled = true;
        break;
      case 'disabled':
        params.enabled = false;
        break;
    }

    this.kbLoading = true;
    this.agentSkillsService.getKbDocsets(params).subscribe({
      next: (res) => {
        const items = Array.isArray(res) ? res : (res?.items ?? []);
        this.kbList = items;
        this.kbTotal = Array.isArray(res) ? items.length : (res?.total ?? res?.count ?? items.length);
        this.kbLoading = false;
        this.rebuildKbCardList();
      },
      error: () => {
        this.kbList = [];
        this.kbTotal = 0;
        this.kbCardList = [];
        this.kbLoading = false;
      },
    });
  }

  private loadEnabledDocsets(): void {
    const groupName = this.getGroupName();
    if (!groupName) {
      this.enabledDocsetMap = {};
      this.enabledDocsetsLoading = false;
      this.notifyDocsetGlobalState([]);
      return;
    }

    this.enabledDocsetsLoading = true;
    this.agentSkillsService.getEnabledDocsets({ groupName }).subscribe({
      next: (docsets) => {
        const allDocsets = docsets ?? [];
        const map: Record<string, { enabledId: number; defaultMount: boolean }> = {};
        allDocsets.forEach((docset) => {
          const docsetId = this.getEnabledDocsetItemId(docset);
          if (!docsetId) return;
          map[docsetId] = {
            enabledId: docset.id ?? 0,
            defaultMount: !!docset.defaultMount,
          };
        });
        this.enabledDocsetMap = map;
        this.enabledDocsetsLoading = false;
        this.notifyDocsetGlobalState(allDocsets);
        this.rebuildKbCardList();
      },
      error: () => {
        this.enabledDocsetsLoading = false;
      },
    });
  }

  private notifyDocsetGlobalState(docsets: EnabledDocset[]): void {
    const manual = docsets.filter((d) => !d.defaultMount);
    const defaultMount = docsets.filter((d) => !!d.defaultMount);
    this.globalState.notify(MANUAL_DOCSETS_GLOBAL_KEY, manual);
    this.globalState.notify(DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY, defaultMount);
  }

  private rebuildKbCardList(): void {
    this.kbCardList = this.kbList.map((kb) => this.toKbCardViewModel(kb));
  }

  private toKbCardViewModel(kb: KbDocset): KbCardViewModel {
    const docsetId = this.getKbListDocsetId(kb);
    const env = String(kb.env ?? this.kbEnv ?? '').trim();
    const docsetKey = this.getDocsetKey(env, docsetId);
    const enabledInfo = this.lookupEnabledDocsetInfo(docsetId, kb);
    const rawIcon = kb.icon ?? kb.icon_url ?? kb.logo;
    const iconUrl = typeof rawIcon === 'string' ? rawIcon.trim() : '';
    const labels = kb.hierarchicalLabels ?? kb.hierarchical_labels ?? [];
    const listEnabledId = typeof kb.docsetEnabledId === 'number' ? kb.docsetEnabledId : 0;
    const enabledFromList = !!kb.enabled && listEnabledId > 0;
    const enabledId = enabledInfo?.enabledId ?? (enabledFromList ? listEnabledId : 0);

    return {
      docsetKey,
      docsetId,
      name: kb.name ?? '未命名',
      description: kb.description ?? '暂无描述',
      env,
      envLabel: env || '未知环境',
      iconUrl,
      showIconImage: iconUrl.length > 0,
      labels: Array.isArray(labels) ? labels.map((label) => String(label)).filter(Boolean) : [],
      enabled: this.isKbDocsetEnabled(docsetId),
      defaultMount: enabledInfo?.defaultMount ?? !!kb.defaultMount,
      enabledId,
      enableLoading: !!this.docsetToggleLoadingMap[docsetKey],
      mountLoading: !!this.docsetMountToggleLoadingMap[docsetKey],
      source: kb,
    };
  }

  private isKbDocsetEnabled(docsetId: string): boolean {
    if (!docsetId) return false;
    if (this.lookupEnabledDocsetInfo(docsetId)) return true;
    const kb = this.findKbListItemByDocsetId(docsetId);
    if (!kb) return false;
    if (kb.enabled) return true;
    const listEnabledId = typeof kb.docsetEnabledId === 'number' ? kb.docsetEnabledId : 0;
    return listEnabledId > 0;
  }

  private patchKbListDocsetEnabled(docsetId: string, patch: { enabled: boolean; enabledId?: number | null; defaultMount?: boolean }): void {
    this.kbList = this.kbList.map((kb) => {
      if (!this.matchesKbDocsetId(kb, docsetId)) return kb;
      return {
        ...kb,
        enabled: patch.enabled,
        docsetEnabledId: patch.enabled ? (patch.enabledId ?? kb.docsetEnabledId ?? null) : null,
        ...(patch.defaultMount !== undefined ? { defaultMount: patch.defaultMount } : {}),
      };
    });
  }

  /** 默认挂载 / 手动调用 Tab：优先 id；全部 / 未启用 Tab：优先 code */
  private getKbListDocsetId(kb: KbDocset): string {
    const preferIdField = this.kbFilterTab === 'default_mount' || this.kbFilterTab === 'manual';
    if (preferIdField) {
      const raw = kb.id ?? kb.docsetId ?? kb.docset_id ?? kb.code;
      return raw == null ? '' : String(raw).trim();
    }
    const raw = kb.code ?? kb.docsetId ?? kb.docset_id ?? kb.id;
    return raw == null ? '' : String(raw).trim();
  }

  private getEnabledDocsetItemId(docset: EnabledDocset): string {
    const raw = docset.docsetId ?? (docset as { docset_id?: string }).docset_id;
    return raw == null ? '' : String(raw).trim();
  }

  private getKbDocsetIdAliases(kb: KbDocset): string[] {
    return [
      ...new Set(
        [kb.id, kb.code, kb.docsetId, kb.docset_id]
          .filter((value) => value != null && String(value).trim())
          .map((value) => String(value).trim())
      ),
    ];
  }

  private findKbListItemByDocsetId(docsetId: string): KbDocset | undefined {
    return this.kbList.find((item) => this.matchesKbDocsetId(item, docsetId));
  }

  private matchesKbDocsetId(kb: KbDocset, docsetId: string): boolean {
    if (!docsetId) return false;
    return this.getKbDocsetIdAliases(kb).includes(docsetId);
  }

  private lookupEnabledDocsetInfo(docsetId: string, kb?: KbDocset): { enabledId: number; defaultMount: boolean } | undefined {
    const candidates = kb ? [...new Set([docsetId, ...this.getKbDocsetIdAliases(kb)].filter(Boolean))] : [docsetId];
    for (const key of candidates) {
      const info = this.enabledDocsetMap[key];
      if (info) return info;
    }
    return undefined;
  }

  private removeEnabledDocsetMapEntries(
    map: Record<string, { enabledId: number; defaultMount: boolean }>,
    docsetId: string,
    kb?: KbDocset
  ): void {
    const keys = kb ? [...new Set([docsetId, ...this.getKbDocsetIdAliases(kb)].filter(Boolean))] : [docsetId];
    keys.forEach((key) => delete map[key]);
  }

  private getDocsetKey(_env: string, docsetId: string): string {
    return docsetId;
  }

  private loadSkillsData(): void {
    this.loadSkills();
    this.loadEnabledSkills();
  }

  /** 刷新推荐数字员工列表并推送到 GlobalState */
  private refreshSuggestWorkersGlobalState(): void {
    const groupName = this.getGroupName();
    if (!groupName) {
      this.globalState.notify(SUGGEST_WORKERS_GLOBAL_KEY, []);
      return;
    }

    this.digitalWorkerService.getSuggestWorkersWithSchema(groupName).subscribe({
      next: (workers) => {
        this.globalState.notify(SUGGEST_WORKERS_GLOBAL_KEY, workers ?? []);
      },
      error: () => {
        this.globalState.notify(SUGGEST_WORKERS_GLOBAL_KEY, []);
      },
    });
  }

  private loadSkills(): void {
    const groupName = this.getGroupName();
    if (!groupName) {
      this.skillList = [];
      this.count = 0;
      this.loading = false;
      return;
    }

    this.loading = true;

    const params: Record<string, any> = {
      limit: this.pageSize,
      offset: (this.pageIndex - 1) * this.pageSize,
      group_name: groupName,
    };

    if (this.searchValue.trim()) {
      params['search'] = this.searchValue.trim();
    }

    // 根据过滤 Tab 添加接口参数
    switch (this.skillFilterTab) {
      case 'default_mount':
        params['default_mount'] = true;
        break;
      case 'manual':
        params['default_mount'] = false;
        break;
      case 'disabled':
        params['enabled'] = false;
        break;
      // 'all' 不加额外过滤
    }

    this.agentSkillsService.getSkillList(params).subscribe({
      next: (res) => {
        this.count = res.total ?? res.count ?? 0;
        this.skillList = res.items ?? [];
        this.loading = false;
      },
      error: () => {
        this.loading = false;
      },
    });
  }

  private loadEnabledSkills(): void {
    const groupName = this.getGroupName();
    if (!groupName) {
      this.enabledSkillMap = {};
      this.enabledSkillsLoading = false;
      this.notifySkillGlobalState([]);
      return;
    }

    this.enabledSkillsLoading = true;
    this.agentSkillsService.getEnabledSkills({ groupName }).subscribe({
      next: (skills) => {
        const allSkills = skills ?? [];
        const map: Record<string, { enabledId: number; defaultMount: boolean }> = {};
        allSkills.forEach((skill) => {
          if (skill?.skillId != null) {
            map[String(skill.skillId)] = {
              enabledId: skill.id ?? 0,
              defaultMount: !!skill.defaultMount,
            };
          }
        });
        this.enabledSkillMap = map;
        this.enabledSkillsLoading = false;
        this.notifySkillGlobalState(allSkills);
      },
      error: () => {
        this.enabledSkillsLoading = false;
      },
    });
  }

  /** 将启用的 skill 按挂载方式拆分，通知 GlobalState 供聊天窗口消费 */
  private notifySkillGlobalState(skills: EnabledSkill[]): void {
    const manual = skills.filter((s) => !s.defaultMount);
    const defaultMount = skills.filter((s) => !!s.defaultMount);
    this.globalState.notify(MANUAL_SKILLS_GLOBAL_KEY, manual);
    this.globalState.notify(DEFAULT_MOUNT_SKILLS_GLOBAL_KEY, defaultMount);
  }

  private getGroupName(): string {
    return (this.currentGroupName || this.userRole.getSelectTeam() || '').trim();
  }

  private syncActiveHelpDoc(): void {
    this.activeHelpDoc = this.activeHelpDocTab;
  }

  getItemSkillId(item: any): string {
    const raw = item?.id ?? item?.skillId;
    return raw == null ? '' : String(raw);
  }

  private getCategoryMeta(categoryValue: string | null | undefined): {
    value: string;
    label: string;
    icon: string;
    iconColor: string;
    bgColor: string;
  } {
    const normalized = typeof categoryValue === 'string' && categoryValue.trim() ? categoryValue : 'other';
    const fallback = {
      value: 'other',
      label: '其他',
      icon: 'folder',
      iconColor: '#6b7280',
      bgColor: '#f9fafb',
    };
    return this.categories.find((item) => item.value === normalized) ?? fallback;
  }

  private buildResourceTree(): ResourceTree {
    const resources = this.previewSkill?.resources;
    const root: ResourceFolder = {
      name: '',
      path: '',
      files: [],
      folders: [],
    };

    if (!resources || typeof resources !== 'object') {
      return { rootFiles: [], folders: [] };
    }

    for (const key of Object.keys(resources)) {
      const content = resources[key];
      if (content === null || content === undefined) {
        continue;
      }

      const rawKey = key.trim();
      if (!rawKey) {
        continue;
      }

      const parts = rawKey.split('/').filter(Boolean);
      if (!parts.length) {
        continue;
      }

      const fileName = parts.pop();
      if (!fileName) {
        continue;
      }

      let currentFolder = root;
      let currentPath = '';
      for (const segment of parts) {
        currentPath = currentPath ? `${currentPath}/${segment}` : segment;
        let nextFolder = currentFolder.folders.find((folder) => folder.name === segment);
        if (!nextFolder) {
          nextFolder = {
            name: segment,
            path: currentPath,
            files: [],
            folders: [],
          };
          currentFolder.folders.push(nextFolder);
        }
        currentFolder = nextFolder;
      }

      currentFolder.files.push({ key: rawKey, name: fileName });
    }

    root.files.sort((a, b) => a.name.localeCompare(b.name));
    this.sortResourceFolders(root.folders);

    return { rootFiles: root.files, folders: root.folders };
  }

  private sortResourceFolders(folders: ResourceFolder[]): void {
    folders.sort((a, b) => a.name.localeCompare(b.name));
    folders.forEach((folder) => {
      folder.files.sort((a, b) => a.name.localeCompare(b.name));
      this.sortResourceFolders(folder.folders);
    });
  }

  private getSelectedResourceRaw(): string {
    if (this.selectedResourceFile === 'SKILL.md') {
      return (this.previewSkill?.contentCn ?? this.previewSkill?.content ?? '') as string;
    }

    const resources = this.previewSkill?.resources;
    if (!resources || typeof resources !== 'object') {
      return '';
    }

    const content = resources[this.selectedResourceFile];
    return typeof content === 'string' ? content : '';
  }

  private getAllResourceKeys(): string[] {
    const keys: string[] = [];
    if (this.hasSkillMarkdownFile) {
      keys.push('SKILL.md');
    }
    keys.push(...this.resourceTree.rootFiles.map((file) => file.key));
    this.resourceTree.folders.forEach((folder) => {
      keys.push(...folder.files.map((file) => file.key));
    });
    return keys;
  }

  private getDefaultResourceKey(keys: string[]): string {
    if (keys.includes('SKILL.md')) {
      return 'SKILL.md';
    }
    return keys[0] ?? '';
  }

  private getResourceKeyByHref(href: string): string | null {
    if (!href || typeof href !== 'string') {
      return null;
    }

    const raw = href.replace(/#.*$/, '').trim();
    if (!raw || /^https?:\/\//i.test(raw) || raw.startsWith('//') || raw.startsWith('mailto:')) {
      return null;
    }

    const path = raw.replace(/^\.\//, '');
    const keys = this.getAllResourceKeys();
    if (keys.includes(path)) {
      return path;
    }

    const current = this.selectedResourceFile;
    const dir = current.includes('/') ? current.replace(/\/[^/]+$/, '/') : '';
    const candidate = path.startsWith('/') ? path.slice(1) : dir + path;

    if (keys.includes(candidate)) {
      return candidate;
    }

    return null;
  }

  private normalizeMarkdownDocument(raw: string): string {
    const normalized = this.normalizeIndentedFencedCodeBlocks(
      this.ensureFencedCodeBlockBoundaries(this.decodeEscapedMarkdownContent((raw ?? '').replace(/^\uFEFF/, '').replace(/\r\n/g, '\n')))
    );
    const lines = normalized.split('\n');
    const nonEmptyLines = lines.filter((line) => line.trim().length > 0);

    if (!nonEmptyLines.length) {
      return normalized.trim();
    }

    const commonIndent = nonEmptyLines.reduce((minIndent, line) => {
      const indentLength = (line.match(/^[ \t]*/) ?? [''])[0].length;
      return Math.min(minIndent, indentLength);
    }, Number.POSITIVE_INFINITY);

    if (!Number.isFinite(commonIndent) || commonIndent <= 0) {
      return normalized.trim();
    }

    return lines
      .map((line) => {
        if (!line.trim()) {
          return '';
        }

        return line.slice(commonIndent);
      })
      .join('\n')
      .trim();
  }

  private decodeEscapedMarkdownContent(raw: string): string {
    const hasEscapedNewline = /\\n|\\\\n/.test(raw);
    const hasMarkdownEscapedPattern = /```[a-zA-Z0-9_-]*\\n|\\n```|\\n#{1,6}\s|\\n[-*+]\s|\\n\d+\.\s|\\n---\\n/.test(raw);
    const shouldDecodeEscaped = hasEscapedNewline && (!raw.includes('\n') || hasMarkdownEscapedPattern);

    if (!shouldDecodeEscaped) {
      return raw;
    }

    return raw
      .replace(/\\\\r\\\\n/g, '\n')
      .replace(/\\\\n/g, '\n')
      .replace(/\\\\r/g, '\n')
      .replace(/\\r\\n/g, '\n')
      .replace(/\\n/g, '\n')
      .replace(/\\r/g, '\n')
      .replace(/\\t/g, '\t')
      .replace(/\\`/g, '`')
      .replace(/&#96;/g, '`')
      .replace(/\\"/g, '"')
      .replace(/\\\\/g, '\\');
  }

  private ensureFencedCodeBlockBoundaries(raw: string): string {
    const lines = raw.split('\n');
    const result: string[] = [];
    let inFence = false;
    let fenceMarker = '';

    for (let i = 0; i < lines.length; i++) {
      const line = lines[i];
      const trimmed = line.trim();
      const openMatch = trimmed.match(/^(`{3,}|~{3,})(.*)$/);
      const closeMatch = trimmed.match(/^(`{3,}|~{3,})\s*$/);

      if (!inFence && openMatch) {
        if (result.length && result[result.length - 1].trim() !== '') {
          result.push('');
        }

        result.push(line);
        inFence = true;
        fenceMarker = openMatch[1][0];
        continue;
      }

      if (inFence && closeMatch && closeMatch[1][0] === fenceMarker) {
        result.push(line);
        inFence = false;
        fenceMarker = '';

        const hasNextLine = i + 1 < lines.length;
        if (hasNextLine && lines[i + 1].trim() !== '') {
          result.push('');
        }
        continue;
      }

      result.push(line);
    }

    return result.join('\n');
  }

  private normalizeIndentedFencedCodeBlocks(raw: string): string {
    const lines = raw.split('\n');
    const result: string[] = [];
    let fenceMarker = '';
    let fenceIndent = 0;
    let inFence = false;

    for (const line of lines) {
      if (!inFence) {
        const openingMatch = line.match(/^([ \t\u00A0\u3000]*)(`{3,}|~{3,})(.*)$/);
        if (openingMatch) {
          fenceIndent = openingMatch[1].length;
          fenceMarker = openingMatch[2][0];
          inFence = true;
          result.push(`${openingMatch[2]}${openingMatch[3]}`);
          continue;
        }

        result.push(line);
        continue;
      }

      const closingMatch = line.match(/^([ \t\u00A0\u3000]*)(`{3,}|~{3,})\s*$/);
      if (closingMatch && closingMatch[2][0] === fenceMarker) {
        inFence = false;
        result.push(closingMatch[2]);
        fenceMarker = '';
        fenceIndent = 0;
        continue;
      }

      result.push(line.slice(Math.min(fenceIndent, line.length)));
    }

    return result.join('\n');
  }

  private stopPreviewDrawerResize(): void {
    if (!this.previewDrawerResizing) {
      return;
    }

    this.previewDrawerResizing = false;
    document.body.classList.remove('agno-resize-drawer-active');
  }

  private clampPreviewDrawerWidth(width: number): number {
    const minWidth = 420;
    const maxWidth = this.getPreviewDrawerMaxWidth();

    if (width < minWidth) {
      return minWidth;
    }

    if (width > maxWidth) {
      return maxWidth;
    }

    return Math.round(width);
  }

  private getPreviewDrawerMaxWidth(): number {
    const viewport = typeof window !== 'undefined' ? window.innerWidth : 1440;
    const hardLimit = 920;
    const viewportLimit = Math.floor(viewport * 0.82);
    return Math.max(420, Math.min(hardLimit, viewportLimit));
  }

  private isMobileLayout(): boolean {
    return typeof window !== 'undefined' && window.innerWidth <= 900;
  }
}
