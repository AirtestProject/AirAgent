import { Component, ViewChild, ElementRef, OnInit, OnDestroy } from '@angular/core';
import { Router } from '@angular/router';
import { Subject, Subscription } from 'rxjs';
import { takeUntil, map, distinctUntilChanged } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { AgentChatStateService, AvailableSkill, SelectedBmDocset } from '../../../../services/chat/agent-chat-state.service';
import { LlmModelService, LlmModel } from '../../../../services/settings/llm-model.service';
import { AgentChatInputRefService } from '../../../../services/chat/agent-chat-input-ref.service';
import { EnabledDocset, EnabledSkill } from '../../../../services/settings/agent-skills.service';
import { parseSkillPrefix, rebuildSkillPrefix } from '../../../../services/chat/skill-prefix.util';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { AgentWsStreamService } from '../../../../services/chat/agent-ws-stream.service';
import { GlobalStateService } from '../../../../services/core/globalState.service';
import {
  MANUAL_SKILLS_GLOBAL_KEY,
  MANUAL_DOCSETS_GLOBAL_KEY,
  SUGGEST_WORKERS_GLOBAL_KEY,
  DEFAULT_MOUNT_SKILLS_GLOBAL_KEY,
  DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY,
  EVAL_MODULE_ENABLED,
  EVAL_RULE_SKILL,
} from '@domain/mount';
import { DigitalWorkerStateService, toSummonedWorker } from '../../../../services/digital-worker/digital-worker-state.service';
import { DigitalWorkerGroupService } from '../../../../services/digital-worker/digital-worker-group.service';
import { DigitalWorker } from '@domain/digital-worker';
import { InputSchemaFormStateService } from '../../../../services/chat/input-schema-form-state.service';
import { isResourcePageEnabled, shouldDisableFrontendSkillInject } from '@config/app.config.helpers';

interface SkillOption {
  skillId: string;
  skillName: string;
  displayName: string;
  sessionOnly?: boolean;
}

/** 数字员工组下拉项：只保留菜单用到的字段，成员数和选中态预计算 */
interface WorkerGroupOption {
  id: number;
  teamId: string;
  title: string;
  description: string;
  _memberCount: number;
  _selected: boolean;
}

interface BmDocsetOption {
  env: string;
  name: string;
  docsetId: string;
  hierarchicalLabels: string[];
  meta: string;
}

@Component({
  selector: 'app-agno-agent-chat-input-bar',
  templateUrl: './agno-agent-chat-input-bar.component.html',
  styleUrls: ['./agno-agent-chat-input-bar.component.less'],
})
export class AgnoAgentChatInputBarComponent implements OnInit, OnDestroy {
  @ViewChild('fileInput') fileInputRef!: ElementRef<HTMLInputElement>;
  state$ = this.chatState.state$;
  schemaFormActive$ = this.schemaFormState.isActive$;
  /** Agno Agent 左侧 slider（会话栏）收起时，输入条左侧工具图标竖排 */
  agentSliderCollapsed = false;
  entityMenuVisible = false;
  modeMenuVisible = false;
  readonly canManageSkills = isResourcePageEnabled('skills');
  readonly canManageKb = isResourcePageEnabled('kb');

  // Skill-related state
  skillMenuVisible = false;
  skillSearchTerm = '';
  skillOptions: SkillOption[] = [];

  // 大模型选择
  llmModels: LlmModel[] = [];
  selectedLlmModelId = '';
  selectedLlmModelName = 'Auto';
  selectedLlmModelIconUrl = '';
  llmMenuVisible = false;
  shortcutMenuVisible = false;
  readonly sendShortcutOptions: Array<{ value: 'enter' | 'ctrlEnter'; label: string }> = [
    { value: 'enter', label: 'Enter 发送' },
    { value: 'ctrlEnter', label: 'Ctrl + Enter 发送' },
  ];

  // @ Worker-related state
  atMenuVisible = false;
  atSearchTerm = '';
  atWorkerOptions: DigitalWorker[] = [];
  private suggestWorkersSub: Subscription | null = null;

  // 数字员工组下拉（多选，召唤整组成员）
  groupMenuVisible = false;
  groupSearchTerm = '';
  groupOptions: WorkerGroupOption[] = [];
  /** 搜索过滤后的展示列表（预计算，模板不做 filter） */
  visibleGroups: WorkerGroupOption[] = [];
  groupOptionsLoading = false;
  groupOptionsError = false;
  private groupsSub?: Subscription;
  private groupsLoaded = false;

  // PostHook（单选数字员工）
  postHookMenuVisible = false;
  postHookSearchTerm = '';

  // 知识库下拉（仅手动调用）
  bmMenuVisible = false;
  bmSearchTerm = '';
  manualBmOptions: BmDocsetOption[] = [];
  filteredBmDocsets: BmDocsetOption[] = [];
  /** 右上角：手动勾选数量 */
  manualBmBadgeCount = 0;
  /** 右下角：默认挂载数量 */
  defaultMountBmBadgeCount = 0;

  private destroy$ = new Subject<void>();
  private currentGroupName = '';
  private manualSkillOptions: SkillOption[] = [];
  private defaultMountSkillOptions: SkillOption[] = [];
  private _syncingFromSkills = false;
  private manualSkillsSub?: Subscription;
  private defaultMountSkillsSub?: Subscription;
  private manualDocsetsSub?: Subscription;
  private defaultMountDocsetsSub?: Subscription;
  private defaultMountDocsetCount = 0;

  /** 已召唤专家数量 */
  summonedWorkerCount = 0;

  constructor(
    private chatState: AgentChatStateService,
    public inputRef: AgentChatInputRefService,
    private stream: AgentWsStreamService,
    private userRole: UserRoleService,
    private globalState: GlobalStateService,
    private dwState: DigitalWorkerStateService,
    private groupService: DigitalWorkerGroupService,
    private llmModelService: LlmModelService,
    private router: Router,
    private schemaFormState: InputSchemaFormStateService,
    private message: NzMessageService
  ) {}

  ngOnInit(): void {
    this.currentGroupName = (this.userRole.getSelectTeam() || '').trim();
    this.manualSkillsSub = this.globalState.subscribe(MANUAL_SKILLS_GLOBAL_KEY, (skills: EnabledSkill[]) => {
      this.manualSkillOptions = (skills ?? []).map((s) => this.mapEnabledSkill(s));
      this.mergeSkillOptions();
    });
    this.defaultMountSkillsSub = this.globalState.subscribe(DEFAULT_MOUNT_SKILLS_GLOBAL_KEY, (skills: EnabledSkill[]) => {
      this.defaultMountSkillOptions = (skills ?? []).map((s) => this.mapEnabledSkill(s));
    });

    this.suggestWorkersSub = this.globalState.subscribe(SUGGEST_WORKERS_GLOBAL_KEY, (workers: DigitalWorker[]) => {
      this.atWorkerOptions = workers ?? [];
    });

    this.manualDocsetsSub = this.globalState.subscribe(MANUAL_DOCSETS_GLOBAL_KEY, (docsets: EnabledDocset[]) => {
      this.manualBmOptions = (docsets ?? [])
        .map((d) => this.mapEnabledDocset(d))
        .filter((d): d is BmDocsetOption => !!d);
      this.pruneSelectedBmDocsets();
      this.updateFilteredBmDocsets();
    });

    this.defaultMountDocsetsSub = this.globalState.subscribe(DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY, (docsets: EnabledDocset[]) => {
      this.defaultMountDocsetCount = (docsets ?? []).filter((d) => !!d.docsetId).length;
      this.refreshKbBadges();
    });

    this.userRole.selectTeamChange
      .pipe(
        map((groupName: string) => (groupName ?? '').trim()),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe((groupName: string) => {
        const previousGroupName = this.currentGroupName;
        this.currentGroupName = groupName;
        if (previousGroupName && previousGroupName !== groupName) {
          this.chatState.setSelectedSkillIds([]);
          this.chatState.setSelectedBmDocsets([]);
          this.refreshKbBadges();
          // 员工组按项目组隔离：切组后重新拉取
          this.groupOptions = [];
          this.visibleGroups = [];
          this.groupSearchTerm = '';
          this.groupsLoaded = false;
          this.inputRef.expertTeams = [];
        }
      });

    this.chatState.state$
      .pipe(
        map((state) => state.selectedBmDocsets?.length ?? 0),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe(() => this.refreshKbBadges());

    this.chatState.state$
      .pipe(
        map((state) => (state.messages?.length ?? 0) === 0),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe((isEmptyState) => {
        if (!isEmptyState) return;
        if (!this.inputRef.inputMessage) return;
        this.inputRef.inputMessage = '';
        this.syncSkillsFromInput('');
      });

    this.inputRef.userInputChange$.pipe(takeUntil(this.destroy$)).subscribe((text) => {
      this.syncSkillsFromInput(text);
    });

    // 流式开始时清空已召唤的 worker chip（队列项不支持 @worker）与 PostHook
    this.chatState.state$
      .pipe(
        map((state) => state.isStreaming),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe((isStreaming) => {
        if (isStreaming) {
          this.dwState.clear();
          this.inputRef.clearPostHookWorker();
          this.refreshVisibleGroups();
        }
      });

    // 切会话会清空已选员工组，同步勾选态
    this.chatState.state$
      .pipe(
        map((state) => state.sessionId),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe(() => this.refreshVisibleGroups());

    // 监听已召唤专家数量变化
    this.dwState.summonedWorkers$.pipe(takeUntil(this.destroy$)).subscribe((workers) => {
      this.summonedWorkerCount = workers.length;
    });

    // 初始化时加载大模型列表（只请求一次）
    this.llmModelService
      .getModels()
      .pipe(takeUntil(this.destroy$))
      .subscribe((models) => {
        this.llmModels = models;
      });
  }

  ngOnDestroy(): void {
    this.manualSkillsSub?.unsubscribe();
    this.defaultMountSkillsSub?.unsubscribe();
    this.manualDocsetsSub?.unsubscribe();
    this.defaultMountDocsetsSub?.unsubscribe();
    this.suggestWorkersSub?.unsubscribe();
    this.groupsSub?.unsubscribe();
    this.destroy$.next();
    this.destroy$.complete();
  }

  get filteredSkills(): SkillOption[] {
    const term = (this.skillSearchTerm ?? '').trim().toLowerCase();
    if (!term) return this.skillOptions;
    return this.skillOptions.filter(
      (s) =>
        (s.displayName ?? '').toLowerCase().includes(term) ||
        (s.skillName ?? '').toLowerCase().includes(term) ||
        (s.skillId ?? '').toLowerCase().includes(term)
    );
  }

  get selectedSkillCount(): number {
    return this.chatState.getState().selectedSkillIds?.length ?? 0;
  }

  onLlmModelChange(value: string, event?: MouseEvent): void {
    event?.stopPropagation();
    const modelId = value === '' ? null : value;
    const matched = value === '' ? null : (this.llmModels.find((m) => m.id === value) ?? null);
    this.selectedLlmModelId = value;
    this.selectedLlmModelName = matched?.name ?? 'Auto';
    this.selectedLlmModelIconUrl = matched?.iconUrl ?? '';
    this.chatState.setSelectedLlmModel(modelId, matched?.name ?? null);
    this.llmMenuVisible = false;
  }

  get selectedSendShortcutLabel(): string {
    return this.inputRef.sendShortcut === 'ctrlEnter' ? 'Ctrl + Enter' : 'Enter';
  }

  onSendClick(): void {
    if (!this.inputRef.getCanSend()) {
      this.message.warning('请输入要执行的任务描述');
      return;
    }
    this.inputRef.submit();
  }

  onSendShortcutChange(value: 'enter' | 'ctrlEnter', event?: MouseEvent): void {    event?.stopPropagation();
    this.inputRef.setSendShortcut(value);
    this.shortcutMenuVisible = false;
  }

  onSkillMenuVisibleChange(visible: boolean): void {
    this.skillMenuVisible = visible;
    if (!visible) {
      this.skillSearchTerm = '';
    }
  }

  /** 点击底部栏"管理技能"按钮，通知 page 打开设置弹窗 skills 标签页 */
  onSkillBarManageClick(): void {
    if (!this.canManageSkills) {
      return;
    }
    this.globalState.notify('agno.openSettings', 'skills');
    this.skillMenuVisible = false;
  }

  /** 点击 @ worker 下拉底部栏按钮，跳转数字员工页面 */
  navigateToDigitalWorker(): void {
    this.atMenuVisible = false;
    this.router.navigate(['/digital-worker']);
  }

  navigateToDigitalWorkerGroup(): void {
    this.onGroupMenuVisibleChange(false);
    this.router.navigate(['/digital-worker'], { queryParams: { tab: 'group' } });
  }

  /** 点击知识库下拉底部栏，打开资源中心知识库 Tab */
  onKbBarManageClick(): void {
    if (!this.canManageKb) {
      return;
    }
    this.globalState.notify('agno.openSettings', 'kb');
    this.bmMenuVisible = false;
  }

  onBmMenuVisibleChange(visible: boolean): void {
    this.bmMenuVisible = visible;
    if (!visible) {
      this.bmSearchTerm = '';
      this.updateFilteredBmDocsets();
    }
  }

  onBmSearchTermChange(): void {
    this.updateFilteredBmDocsets();
  }

  stopBmMenuEvent(event: Event): void {
    event.stopPropagation();
  }

  isBmDocsetSelected(docset: BmDocsetOption): boolean {
    const selected = this.chatState.getState().selectedBmDocsets ?? [];
    return selected.some((item) => this.getBmDocsetKey(item) === this.getBmDocsetKey(docset));
  }

  toggleBmDocset(docset: BmDocsetOption, event?: Event): void {
    if (event) event.stopPropagation();
    const current = this.chatState.getState().selectedBmDocsets ?? [];
    const key = this.getBmDocsetKey(docset);
    const hasSelected = current.some((item) => this.getBmDocsetKey(item) === key);
    const next = hasSelected
      ? current.filter((item) => this.getBmDocsetKey(item) !== key)
      : [...current, this.toSelectedBmDocset(docset)];
    this.chatState.setSelectedBmDocsets(next);
    this.refreshKbBadges();
  }

  stopSkillMenuEvent(event: Event): void {
    event.stopPropagation();
  }

  isSkillSelected(skillId: string): boolean {
    return (this.chatState.getState().selectedSkillIds ?? []).includes(skillId);
  }

  toggleSkill(skillId: string, event?: Event): void {
    if (event) event.stopPropagation();
    const current = this.chatState.getState().selectedSkillIds ?? [];
    if (current.includes(skillId)) {
      this.chatState.setSelectedSkillIds(current.filter((id) => id !== skillId));
    } else {
      this.chatState.setSelectedSkillIds([...current, skillId]);
    }
    this.syncInputPrefixFromSkills();
  }

  private mergeSkillOptions(): void {
    const isDemoGroup = this.currentGroupName === '_demo';
    // 开源对外登录（auth + 非 OIDC）：不注入，完全以后端已启用列表为准
    const skipFrontendInject = shouldDisableFrontendSkillInject();
    // 对齐 _demo 默认 skill 注入；评测 skill 受 EVAL_MODULE_ENABLED 控制
    const defaultSkills: SkillOption[] = skipFrontendInject
      ? []
      : [
          ...(isDemoGroup
            ? [
                { skillId: 'skill_0d912af1fdf5', skillName: 'sepc-analyze-skill-demo', displayName: 'demo-spec-review' },
                { skillId: 'skill_4ee28f2c382c', skillName: 'top-real-knowledge-manage', displayName: '知识库转化' },
              ]
            : []),
          ...(EVAL_MODULE_ENABLED
            ? [
                {
                  skillId: EVAL_RULE_SKILL.skillId,
                  skillName: EVAL_RULE_SKILL.skillName,
                  displayName: EVAL_RULE_SKILL.displayName,
                },
              ]
            : []),
        ];
    const dedupedBySkillId = new Map<string, SkillOption>();
    [...defaultSkills, ...this.manualSkillOptions].forEach((skill) => {
      if (!skill?.skillId) return;
      // 默认 skill 优先：后续同 skillId 不覆盖，避免重复展示
      if (!dedupedBySkillId.has(skill.skillId)) {
        dedupedBySkillId.set(skill.skillId, skill);
      }
    });
    this.skillOptions = Array.from(dedupedBySkillId.values());
    this.chatState.setAvailableSkills(
      this.skillOptions.map(
        (s) =>
          ({
            skillId: s.skillId,
            skillName: s.skillName,
            displayName: s.displayName,
          }) as AvailableSkill
      )
    );
    this.syncSkillsFromInput(this.inputRef.inputMessage);
  }

  private syncSkillsFromInput(text: string): void {
    if (this._syncingFromSkills) return;
    const ids = parseSkillPrefix(text, this.skillOptions).selectedSkillIds;
    const current = this.chatState.getState().selectedSkillIds ?? [];
    if (ids.join(',') !== current.join(',')) {
      this.chatState.setSelectedSkillIds(ids);
    }
  }

  private syncInputPrefixFromSkills(): void {
    this._syncingFromSkills = true;
    try {
      const selectedIds = this.chatState.getState().selectedSkillIds ?? [];
      const newText = rebuildSkillPrefix(this.inputRef.inputMessage, selectedIds, this.skillOptions);
      if (this.inputRef.inputMessage !== newText) {
        this.inputRef.inputMessage = newText;
      }
    } finally {
      this._syncingFromSkills = false;
    }
  }

  private mapEnabledSkill(skill: EnabledSkill): SkillOption {
    return {
      skillId: skill.skillId,
      skillName: skill.skillName ?? skill.skillId,
      displayName: skill.displayName ?? skill.skillName ?? skill.skillId,
    };
  }

  private mapEnabledDocset(docset: EnabledDocset): BmDocsetOption | null {
    const docsetId = String(docset.docsetId ?? '').trim();
    const name = String(docset.name ?? '').trim();
    if (!docsetId || !name) {
      return null;
    }
    const env = String(docset.env ?? '').trim();
    const labels = Array.isArray(docset.hierarchicalLabels) ? docset.hierarchicalLabels.map((l) => String(l)).filter(Boolean) : [];
    return {
      env,
      name,
      docsetId,
      hierarchicalLabels: labels,
      meta: [env, docsetId].filter(Boolean).join(' · '),
    };
  }

  private pruneSelectedBmDocsets(): void {
    const optionKeys = new Set(this.manualBmOptions.map((item) => this.getBmDocsetKey(item)));
    const current = this.chatState.getState().selectedBmDocsets ?? [];
    const valid = current.filter((item) => optionKeys.has(this.getBmDocsetKey(item)));
    if (valid.length !== current.length) {
      this.chatState.setSelectedBmDocsets(valid);
    }
    this.refreshKbBadges();
  }

  private updateFilteredBmDocsets(): void {
    const term = (this.bmSearchTerm ?? '').trim().toLowerCase();
    if (!term) {
      this.filteredBmDocsets = [...this.manualBmOptions];
      return;
    }
    this.filteredBmDocsets = this.manualBmOptions.filter((docset) => {
      const labelsText = (docset.hierarchicalLabels ?? []).join(' ').toLowerCase();
      return (
        (docset.name ?? '').toLowerCase().includes(term) ||
        (docset.docsetId ?? '').toLowerCase().includes(term) ||
        (docset.env ?? '').toLowerCase().includes(term) ||
        labelsText.includes(term)
      );
    });
  }

  private refreshKbBadges(): void {
    this.manualBmBadgeCount = this.chatState.getState().selectedBmDocsets?.length ?? 0;
    this.defaultMountBmBadgeCount = this.defaultMountDocsetCount;
  }

  private getBmDocsetKey(docset: Pick<SelectedBmDocset, 'env' | 'docsetId'>): string {
    return `${docset.env ?? ''}::${docset.docsetId}`;
  }

  private toSelectedBmDocset(docset: BmDocsetOption): SelectedBmDocset {
    return {
      env: docset.env,
      name: docset.name,
      docsetId: docset.docsetId,
      hierarchicalLabels: [...(docset.hierarchicalLabels ?? [])],
    };
  }

  // ─── @ Worker dropdown ───

  onAtMenuVisibleChange(visible: boolean): void {
    this.atMenuVisible = visible;
    if (!visible) {
      this.atSearchTerm = '';
    }
  }

  get filteredAtWorkers(): DigitalWorker[] {
    return this.filterOnlineWorkers(this.atWorkerOptions, this.atSearchTerm);
  }

  /** 判断 @ 按钮下拉列表中某项前是否显示分隔线（第一个 others section 之前） */
  showAtWorkerDividerBefore(index: number): boolean {
    return this.showWorkerSectionDivider(this.filteredAtWorkers, index);
  }

  // ─── PostHook dropdown（单选）───

  onPostHookMenuVisibleChange(visible: boolean): void {
    this.postHookMenuVisible = visible;
    if (!visible) {
      this.postHookSearchTerm = '';
    }
  }

  get filteredPostHookWorkers(): DigitalWorker[] {
    return this.filterOnlineWorkers(this.atWorkerOptions, this.postHookSearchTerm);
  }

  showPostHookDividerBefore(index: number): boolean {
    return this.showWorkerSectionDivider(this.filteredPostHookWorkers, index);
  }

  isPostHookSelected(workerId: number): boolean {
    return this.inputRef.postHookWorker?.id === workerId;
  }

  togglePostHookWorker(worker: DigitalWorker, event?: Event): void {
    if (event) event.stopPropagation();
    if (this.isPostHookSelected(worker.id)) {
      this.inputRef.clearPostHookWorker();
      this.postHookMenuVisible = false;
      return;
    }
    const name = (worker.name || '').trim();
    if (!name) {
      this.message.warning('该数字员工缺少 name，无法设为 PostHook');
      return;
    }
    this.inputRef.postHookWorker = {
      id: worker.id,
      name,
      displayName: worker.displayName || name,
    };
    this.postHookMenuVisible = false;
  }

  private filterOnlineWorkers(options: DigitalWorker[], searchTerm: string): DigitalWorker[] {
    const term = (searchTerm ?? '').trim().toLowerCase();
    let list = options.filter((w) => w.isOnline !== false);
    if (term) {
      list = list.filter(
        (w) =>
          (w.displayName ?? '').toLowerCase().includes(term) ||
          (w.name ?? '').toLowerCase().includes(term) ||
          (w.description ?? '').toLowerCase().includes(term)
      );
    }
    return list;
  }

  private showWorkerSectionDivider(list: DigitalWorker[], index: number): boolean {
    if (index === 0) return false;
    const current = list[index];
    const prev = list[index - 1];
    return current?.section === 'others' && prev?.section !== 'others';
  }

  isWorkerSummoned(workerId: number): boolean {
    const schemaState = this.schemaFormState.snapshot;
    if (schemaState.active && schemaState.worker?.id === workerId) {
      return true;
    }
    return this.dwState.isSummoned(workerId);
  }

  toggleAtWorker(worker: DigitalWorker, event?: Event): void {
    if (event) event.stopPropagation();

    // 如果当前 schema form 正在展示该员工，点击取消
    const schemaState = this.schemaFormState.snapshot;
    if (schemaState.active && schemaState.worker?.id === worker.id) {
      this.schemaFormState.deactivate();
      return;
    }

    // 取消选中（已召唤的员工）— 同步，不需要接口
    const isSummoned = this.dwState.isSummoned(worker.id);
    if (isSummoned) {
      this.dwState.suppressResync = true;
      this.dwState.remove(worker.id);
      this.removeWorkerFromInput(worker.displayName);
      this.dwState.suppressResync = false;
      return;
    }

    // 选中：从列表中已有的 agentDetail.inputSchema 判断类型
    const inputSchema = worker.agentDetail?.inputSchema;
    if (inputSchema && typeof inputSchema === 'object' && Object.keys(inputSchema).length > 0) {
      // schema 类型员工
      if (this.dwState.snapshot.length > 0) {
        this.message.warning('该数字员工只能单独召唤');
        return;
      }
      this.schemaFormState.activate(
        { id: worker.id, name: worker.name, displayName: worker.displayName, avatar: worker.avatar || '' },
        inputSchema
      );
      this.atMenuVisible = false;
    } else {
      // 普通员工，召唤
      this.dwState.summon(toSummonedWorker(worker));
      this.addWorkerToInput(worker.displayName);
      this.atMenuVisible = false;
    }
  }

  // ─── 数字员工组 dropdown（多选，召唤整组成员）───

  onGroupMenuVisibleChange(visible: boolean): void {
    this.groupMenuVisible = visible;
    if (!visible) {
      this.groupSearchTerm = '';
      this.refreshVisibleGroups();
      return;
    }
    this.refreshVisibleGroups();
    if (!this.groupsLoaded) {
      this.loadGroupOptions();
    }
  }

  onGroupSearchTermChange(term: string): void {
    this.groupSearchTerm = term ?? '';
    this.refreshVisibleGroups();
  }

  retryLoadGroups(): void {
    this.loadGroupOptions();
  }

  trackByGroupId(_: number, group: WorkerGroupOption): number {
    return group.id;
  }

  toggleGroup(group: WorkerGroupOption, event?: Event): void {
    if (event) event.stopPropagation();
    if (!group.teamId) return;

    const selected = this.inputRef.expertTeams.some((team) => team.teamId === group.teamId);
    if (selected) {
      this.inputRef.expertTeams = this.inputRef.expertTeams.filter((team) => team.teamId !== group.teamId);
      this.removeTeamTokenFromInput(group.title);
    } else {
      this.inputRef.expertTeams = [
        ...this.inputRef.expertTeams,
        { id: group.id, teamId: group.teamId, title: group.title },
      ];
      // 注册组名，让 `@组名` 在编辑器里按已知 token 渲染成 chip
      this.dwState.registerKnownDisplayNames([group.title]);
      this.addTeamTokenToInput(group.title);
    }
    this.refreshVisibleGroups();
  }

  /** 按搜索词和已选员工组重建展示列表与勾选态 */
  private refreshVisibleGroups(): void {
    const selectedIds = new Set(this.inputRef.expertTeams.map((team) => team.teamId));
    for (const group of this.groupOptions) {
      group._selected = !!group.teamId && selectedIds.has(group.teamId);
    }
    const term = (this.groupSearchTerm ?? '').trim().toLowerCase();
    if (!term) {
      this.visibleGroups = this.groupOptions;
      return;
    }
    this.visibleGroups = this.groupOptions.filter(
      (group) =>
        (group.title ?? '').toLowerCase().includes(term) || (group.description ?? '').toLowerCase().includes(term),
    );
  }

  /** 在正文前插入 `@组名 ` */
  private addTeamTokenToInput(title: string): void {
    const token = `@${title}`;
    const current = this.inputRef.inputMessage || '';
    if (current.startsWith(token)) return;
    this.inputRef.inputMessage = current ? `${token} ${current}` : `${token} `;
  }

  /** 从正文移除 `@组名` */
  private removeTeamTokenFromInput(title: string): void {
    const escaped = `@${title}`.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const current = this.inputRef.inputMessage || '';
    const next = current.replace(new RegExp(`(^|\\s)${escaped}(?=\\s|$)`, 'g'), ' ');
    this.inputRef.inputMessage = next.replace(/\s{2,}/g, ' ').trim();
  }

  private loadGroupOptions(): void {
    const groupName = (this.currentGroupName || '').trim();
    this.groupsSub?.unsubscribe();
    this.groupOptionsLoading = true;
    this.groupOptionsError = false;
    this.groupsSub = this.groupService
      .getAllGroups(groupName)
      .subscribe({
        next: (groups) => {
          this.groupOptions = (groups ?? []).map((group) => ({
            id: group.id,
            teamId: group.teamId,
            title: group.title,
            description: group.description ?? '',
            _memberCount: (group.members ?? []).length,
            _selected: false,
          }));
          this.refreshVisibleGroups();
          this.groupsLoaded = true;
          this.groupOptionsLoading = false;
        },
        error: () => {
          this.groupOptionsError = true;
          this.groupOptionsLoading = false;
        },
      });
  }

  /**
   * 根据 dwState 最新状态重建输入框中的 @worker 前缀。
   * 调用方已先执行 dwState.summon()，此处仅同步文本。
   */
  private addWorkerToInput(_displayName: string): void {
    this.rebuildWorkerPrefixInInput();
  }

  /**
   * 根据 dwState 最新状态重建输入框中的 @worker 前缀。
   * 调用方已先执行 dwState.remove()，此处仅同步文本。
   */
  private removeWorkerFromInput(_displayName: string): void {
    this.rebuildWorkerPrefixInInput();
  }

  /** 从 dwState 重建所有 @worker 前缀，保留 /skill、已选 @员工组 和正文 */
  private rebuildWorkerPrefixInInput(): void {
    const current = this.inputRef.inputMessage || '';
    const { preservedPrefix, body } = this.splitPrefixTokens(current);
    const allSummoned = this.dwState.snapshot;
    const workerPrefix = allSummoned.map((w) => `@${w.displayName} `).join('');
    this.inputRef.inputMessage = preservedPrefix + workerPrefix + body;
  }

  /**
   * 拆分文本前缀：保留 /skill 与已选 @员工组，剥离 @worker（稍后按 dwState 重写），返回剩余正文。
   * 未识别的 @Token 仍剥离，用来清掉刚刚取消召唤的员工。
   */
  private splitPrefixTokens(text: string): { preservedPrefix: string; body: string } {
    const workerNames = this.dwState.snapshot
      .map((w) => w.displayName)
      .filter((name) => !!name)
      .sort((a, b) => b.length - a.length);
    const teamTitles = this.inputRef.expertTeams
      .map((team) => team.title)
      .filter((title) => !!title)
      .sort((a, b) => b.length - a.length);
    let remaining = text;
    let preservedPrefix = '';
    let matched = true;
    while (matched && remaining.length > 0) {
      matched = false;
      const skillMatch = /^\/[^\s@\/]+\s*/.exec(remaining);
      if (skillMatch) {
        preservedPrefix += skillMatch[0];
        remaining = remaining.slice(skillMatch[0].length);
        matched = true;
        continue;
      }
      if (remaining.startsWith('@')) {
        const workerHit = this.takeLeadingAtToken(remaining, workerNames);
        if (workerHit) {
          remaining = workerHit.rest;
          matched = true;
          continue;
        }
        const teamHit = this.takeLeadingAtToken(remaining, teamTitles);
        if (teamHit) {
          const raw = teamHit.raw.endsWith(' ') || teamHit.raw.endsWith('\n') ? teamHit.raw : `${teamHit.raw} `;
          preservedPrefix += raw;
          remaining = teamHit.rest;
          matched = true;
          continue;
        }
        const fallback = /^@[^\s@\/]+\s*/.exec(remaining);
        if (fallback) {
          remaining = remaining.slice(fallback[0].length);
          matched = true;
          continue;
        }
      }
    }
    return { preservedPrefix, body: remaining };
  }

  /** 按已知名称（长名称优先）匹配开头的 @Token；名称后必须是空白或文本结束 */
  private takeLeadingAtToken(text: string, names: string[]): { raw: string; rest: string } | null {
    if (!text.startsWith('@')) return null;
    const afterAt = text.slice(1);
    for (const name of names) {
      if (!afterAt.startsWith(name)) continue;
      const afterName = afterAt.slice(name.length);
      if (afterName.length !== 0 && !/^\s/.test(afterName)) continue;
      const ws = afterName.match(/^\s+/)?.[0] ?? '';
      return { raw: `@${name}${ws}`, rest: afterName.slice(ws.length) };
    }
    return null;
  }

  private escapeRegex(str: string): string {
    return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  }

  cancelRun(): void {
    this.stream.cancelRun();
  }

  triggerFileSelect(): void {
    this.fileInputRef?.nativeElement.click();
  }

  onFileSelected(event: Event): void {
    const input = event.target as HTMLInputElement;
    if (input.files && input.files.length > 0) {
      this.inputRef.addFiles(input.files);
      // 重置 input，允许重复选择同一文件
      input.value = '';
    }
  }

  chooseMode(mode: 'agent' | 'team'): void {
    this.setMode(mode);
    this.modeMenuVisible = false;
  }

  chooseEntity(id: string): void {
    this.onSelectEntity(id);
    this.entityMenuVisible = false;
  }

  get entities(): { id: string; name: string; dbId?: string }[] {
    const s = this.chatState.getState();
    const list = s.mode === 'team' ? s.teams : s.agents;
    return (list || []).map((e: { id: string; name?: string; dbId?: string }) => ({
      id: e.id,
      name: e.name || e.id,
      dbId: e.dbId,
    }));
  }

  get currentValue(): string | null {
    const s = this.chatState.getState();
    return s.mode === 'team' ? s.teamId : s.agentId;
  }

  get currentLabel(): string {
    const id = this.currentValue;
    if (!id) return this.chatState.getState().mode === 'team' ? 'Select Team' : 'Select Agent';
    const e = this.entities.find((x) => x.id === id);
    return e?.name ?? id;
  }

  get modelLabel(): string {
    const s = this.chatState.getState();
    if (s.mode === 'agent' && s.agentId && s.agents?.length) {
      const a = s.agents.find((x) => x.id === s.agentId);
      return a?.model?.model ?? a?.model?.name ?? '';
    }
    if (s.mode === 'team' && s.teamId && s.teams?.length) {
      const t = s.teams.find((x) => x.id === s.teamId);
      return t?.model?.model ?? t?.model?.name ?? '';
    }
    return '';
  }

  getAgentIconType(id: string): number {
    let hash = 0;
    for (let i = 0; i < id.length; i++) {
      hash = (hash << 5) - hash + id.charCodeAt(i);
      hash = hash & hash;
    }
    return Math.abs(hash) % 2;
  }

  setMode(mode: 'agent' | 'team'): void {
    const current = this.chatState.getState().mode;
    if (mode === current) return;
    this.chatState.setMode(mode);
    this.chatState.setAgentId(null);
    this.chatState.setTeamId(null);
    this.chatState.setDbId(null);
    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    this.chatState.setSessions(null);
    const s = this.chatState.getState();
    if (mode === 'agent' && s.agents?.length) {
      const a = s.agents[0];
      this.chatState.setAgentId(a.id);
      this.chatState.setDbId(a.dbId ?? null);
    } else if (mode === 'team' && s.teams?.length) {
      const t = s.teams[0];
      this.chatState.setTeamId(t.id);
      this.chatState.setDbId(t.dbId ?? null);
    }
  }

  onSelectEntity(id: string | null): void {
    const entity = id ? this.entities.find((e) => e.id === id) : null;
    const s = this.chatState.getState();
    if (s.mode === 'team') {
      this.chatState.setTeamId(id);
      this.chatState.setAgentId(null);
    } else {
      this.chatState.setAgentId(id);
      this.chatState.setTeamId(null);
    }
    this.chatState.setDbId(entity?.dbId ?? null);
    this.chatState.setMessages([]);
    this.chatState.setSessionId(null);
    this.chatState.setSessions(null);
  }
}
