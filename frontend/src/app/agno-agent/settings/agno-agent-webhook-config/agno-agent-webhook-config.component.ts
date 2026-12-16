import { Component, OnDestroy, OnInit, TemplateRef, ViewChild } from '@angular/core';
import { Subject, takeUntil, debounceTime, distinctUntilChanged } from 'rxjs';
import { NzModalService, NzModalRef } from 'ng-zorro-antd/modal';
import { NzMessageService } from 'ng-zorro-antd/message';
import { WebhookRuleService, WebhookOperator, WebhookPresetTemplate, WebhookRuleCreateBody } from '../../../services/settings/webhook-rule.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { DigitalWorkerService } from '../../../services/digital-worker/digital-worker.service';
import { DigitalWorkerGroupService } from '../../../services/digital-worker/digital-worker-group.service';
import { DigitalWorker, DwWorkerGroup } from '@domain/digital-worker';
import { NotifyApiConfig } from '../task-notify-config/task-notify-config.component';
import { EXTERNAL_URLS, hasConfiguredUrl, isProjectConfigPageEnabled } from '@config/app.config.helpers';

interface ConditionRow {
  field: string;
  operator: string;
  value: string;
}

interface ConditionGroup {
  logic: 'and' | 'or';
  rows: ConditionRow[];
}

export interface WebhookRuleDraft {
  id?: number;
  name: string;
  enabled: boolean;
  sourceType: 'template' | 'custom' | 'nature';
  sourceTemplate: string;
  customJson: string;
  /** 自然语言规则描述（sourceType='nature' 时使用） */
  natureRule: string;
  fieldPaths: string[];
  rootLogic: 'and' | 'or';
  conditions: ConditionGroup[];
  selectedAgentIds: string[];
  /** 已选数字员工组（保存时展开为成员 target） */
  selectedTeamIds: string[];
  notifyConfig: NotifyApiConfig;
}

const OPERATORS: { value: string; label: string; hidesValue: boolean }[] = [
  { value: 'eq', label: '等于', hidesValue: false },
  { value: 'ne', label: '不等于', hidesValue: false },
  { value: 'gt', label: '大于', hidesValue: false },
  { value: 'gte', label: '≥', hidesValue: false },
  { value: 'lt', label: '小于', hidesValue: false },
  { value: 'lte', label: '≤', hidesValue: false },
  { value: 'contains', label: '包含', hidesValue: false },
  { value: 'not_contains', label: '不包含', hidesValue: false },
  { value: 'starts_with', label: '以...开头', hidesValue: false },
  { value: 'ends_with', label: '以...结尾', hidesValue: false },
  { value: 'regex', label: '正则匹配', hidesValue: false },
  { value: 'exists', label: '字段存在', hidesValue: true },
  { value: 'not_exists', label: '字段不存在', hidesValue: true },
  { value: 'is_empty', label: '值为空', hidesValue: true },
  { value: 'is_not_empty', label: '值非空', hidesValue: true },
];

const SOURCE_TEMPLATES = [
  { value: 'tapd_story', label: 'TAPD 需求变更' },
  { value: 'gitlab_mr', label: 'GitLab MR 事件' },
  { value: 'jenkins_build', label: 'Jenkins 构建结果' },
  { value: 'dingtalk_approval', label: '钉钉审批回调' },
];

const MOCK_AGENTS = [
  { id: 'agent-1', name: 'Bug 分析 Agent', type: 'agent' as const },
  { id: 'agent-2', name: '代码审查 Agent', type: 'agent' as const },
  { id: 'agent-3', name: '文档生成 Agent', type: 'agent' as const },
  { id: 'agent-4', name: '测试用例生成', type: 'agent' as const },
];

@Component({
  selector: 'app-agno-agent-webhook-config',
  templateUrl: './agno-agent-webhook-config.component.html',
  styleUrls: ['./agno-agent-webhook-config.component.less'],
})
export class AgnoAgentWebhookConfigComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();

  // ─── View state ───
  currentView: 'list' | 'edit' = 'list';
  loading = false;
  errorText = '';
  readonly webhookNamePlaceholder = isProjectConfigPageEnabled('redmine')
    ? '如：Redmine单子已完成触发报告'
    : '如：需求单已完成触发报告';
  readonly presetTemplateDesc = isProjectConfigPageEnabled('redmine')
    ? '平台维护的固定字段结构（如Redmine)'
    : '平台维护的通用字段结构';

  // ─── List ───
  pageIndex = 1;
  pageSize = 10;
  total = 0;
  rules: any[] = [];
  // ─── Webhook 地址弹窗 ───
  showCallbackModal = false;
  callbackUrls: { key: 'redmine' | 'gitlab' | 'custom'; label: string; url: string; desc: string }[] = (
    [
      {
        key: 'redmine',
        label: 'Redmine',
        url: EXTERNAL_URLS.webhook.redmineFallback,
        desc: 'Redmine系统事件回调地址，用于需求/缺陷/任务状态变更等事件推送',
      },
      {
        key: 'gitlab',
        label: 'GitLab',
        url: EXTERNAL_URLS.webhook.gitlabFallback,
        desc: 'GitLab Webhook 地址，用于 Push / MR / Pipeline 等事件推送',
      },
      {
        key: 'custom',
        label: '自定义 JSON',
        url: EXTERNAL_URLS.webhook.customFallback,
        desc: '通用 JSON 事件接收地址，适用于任意自建系统的 webhook 回调',
      },
    ] as { key: 'redmine' | 'gitlab' | 'custom'; label: string; url: string; desc: string }[]
  ).filter((item) => hasConfiguredUrl(item.url));
  activeCallbackTab: 'redmine' | 'gitlab' | 'custom' = this.callbackUrls[0]?.key ?? 'redmine';

  get activeCallbackUrl(): string {
    return this.callbackUrls.find((c) => c.key === this.activeCallbackTab)?.url ?? '';
  }
  get activeCallbackDesc(): string {
    return this.callbackUrls.find((c) => c.key === this.activeCallbackTab)?.desc ?? '';
  }

  // ─── Edit ───
  draft: WebhookRuleDraft = this.createEmptyDraft();
  operators: { value: string; label: string; hidesValue: boolean }[] = OPERATORS;
  sourceTemplates: { value: string; label: string }[] = SOURCE_TEMPLATES;
  presetTemplateMap = new Map<string, WebhookPresetTemplate>();
  /** 预置模板字段中文名（API: field_labels） */
  presetFieldLabelsMap = new Map<string, Record<string, string>>();

  // ─── Digital worker list ───
  workerList: DigitalWorker[] = [];
  workerListLoading = false;
  workerListTotal = 0;
  workerListOffset = 0;
  readonly workerPageSize = 16;
  workerSearchText = '';
  private workerSearch$ = new Subject<string>();

  // key = worker.id (number as string), value = prompt text
  agentPrompts: Record<string, string> = {};
  promptErrors: Record<string, boolean> = {};

  // ─── Digital worker group list ───
  teamList: DwWorkerGroup[] = [];
  teamListLoading = false;
  teamSearchText = '';
  /** key = team.teamId，值 = 组提示词 */
  teamPrompts: Record<string, string> = {};
  teamPromptErrors: Record<string, boolean> = {};

  // ─── Condition reset confirm ───
  private pendingAction: (() => void) | null = null;
  private conditionResetConfirmRef: NzModalRef | null = null;
  @ViewChild('conditionResetConfirmTpl') conditionResetConfirmTpl!: TemplateRef<void>;
  // ─── Delete confirm ───
  deleteRuleConfirmTarget = '';
  @ViewChild('deleteRuleConfirmTpl') deleteRuleConfirmTpl!: TemplateRef<void>;
  nameErrorText = '';
  jsonErrorText = '';
  natureRuleErrorText = '';

  // ─── Sandbox ───
  showSandbox = false;

  constructor(
    private webhookRuleService: WebhookRuleService,
    private userRole: UserRoleService,
    private digitalWorkerService: DigitalWorkerService,
    private groupService: DigitalWorkerGroupService,
    private modal: NzModalService,
    private message: NzMessageService,
  ) { }

  get groupName(): string {
    return this.userRole.selectTeam || '';
  }

  ngOnInit(): void {
    this.loadRules();
    this.loadSetting();
    this.loadCallbackUrls();
    // 搜索防抖
    this.workerSearch$
      .pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe(() => {
        this.workerListOffset = 0;
        this.workerList = [];
        this.loadWorkers();
      });
  }

  private loadCallbackUrls(): void {
    this.webhookRuleService.getUrls(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (urls) => {
          this.callbackUrls = [
            { key: 'redmine', label: 'Redmine', url: urls.redmine ?? '', desc: 'Redmine系统事件回调地址，用于需求/缺陷/任务状态变更等事件推送' },
            { key: 'gitlab', label: 'GitLab', url: urls.gitlab ?? '', desc: 'GitLab Webhook 地址，用于 Push / MR / Pipeline 等事件推送' },
            { key: 'custom', label: '自定义 JSON', url: urls.custom ?? '', desc: '通用 JSON 事件接收地址，适用于任意自建系统的 webhook 回调' },
          ];
        },
        error: () => { /* 静默失败，保留默认占位 */ },
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  private createEmptyDraft(): WebhookRuleDraft {
    return {
      name: '',
      enabled: true,
      sourceType: 'template',
      sourceTemplate: '',
      customJson: '',
      natureRule: '',
      fieldPaths: [],
      rootLogic: 'and',
      conditions: [{ logic: 'and', rows: [{ field: '', operator: '', value: '' }] }],
      selectedAgentIds: [],
      selectedTeamIds: [],
      notifyConfig: {
        notifyMode: 'follow_global',
      }
    };
  }

  // ─── Setting API ───
  private loadSetting(): void {
    this.webhookRuleService
      .getSetting(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (setting) => {
          if (setting.operators?.length) {
            this.operators = setting.operators.map((op: any) => ({
              value: op.value,
              label: op.label,
              hidesValue: !op.need_value,
            }));
          }
          if (setting.preset_templates?.length) {
            this.sourceTemplates = setting.preset_templates.map((tpl: any) => ({
              value: tpl.id,
              label: tpl.name,
            }));
            this.presetTemplateMap.clear();
            this.presetFieldLabelsMap.clear();
            setting.preset_templates.forEach((tpl: any) => {
              this.presetTemplateMap.set(tpl.id, tpl);
              this.presetFieldLabelsMap.set(tpl.id, tpl.field_labels ?? {});
            });
          }
          // setting 加载完后，若当前处于编辑页且为模板类型，重新解析字段路径
          if (this.currentView === 'edit' && this.draft.sourceType === 'template' && this.draft.sourceTemplate) {
            this.onTemplateChange(this.draft.sourceTemplate, true);
          }
        },
        error: () => { /* 静默失败，使用默认 mock 数据 */ },
      });
  }

  // ─── Digital worker list ───
  private resetWorkerList(): void {
    this.workerList = [];
    this.workerListOffset = 0;
    this.workerListTotal = 0;
    this.workerSearchText = '';
    this.workerListLoading = false;
    this.loadWorkers();
  }

  loadWorkers(): void {
    if (this.workerListLoading) return;
    this.workerListLoading = true;
    const params: Record<string, any> = {
      groupName: this.groupName,
      isAvailable: true,
      limit: this.workerPageSize,
      offset: this.workerListOffset,
    };
    const q = this.workerSearchText.trim();
    if (q) params['search'] = q;

    this.digitalWorkerService.getWorkers(params as any)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res: any) => {
          const items: DigitalWorker[] = res.results ?? res.items ?? res ?? [];
          this.workerList = this.workerListOffset === 0 ? items : [...this.workerList, ...items];
          this.workerListTotal = res.count ?? res.total ?? items.length;
          this.workerListOffset += items.length;
          this.workerListLoading = false;
        },
        error: () => { this.workerListLoading = false; },
      });
  }

  onWorkerSearch(): void {
    this.workerSearch$.next(this.workerSearchText);
  }

  onWorkerListScroll(event: Event): void {
    const el = event.target as HTMLElement;
    if (el.scrollTop + el.clientHeight >= el.scrollHeight - 40) {
      // 还有更多数据时加载
      if (!this.workerListLoading && this.workerList.length < this.workerListTotal) {
        this.loadWorkers();
      }
    }
  }

  // ─── Digital worker groups ───

  loadTeams(): void {
    this.teamList = [];
    this.teamListLoading = true;
    this.groupService
      .getAllGroups(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (groups) => {
          this.teamList = groups ?? [];
          this.teamListLoading = false;
        },
        error: () => {
          this.teamListLoading = false;
        },
      });
  }

  get filteredTeamList(): DwWorkerGroup[] {
    const q = this.teamSearchText.trim().toLowerCase();
    if (!q) return this.teamList;
    return this.teamList.filter(
      (team) => (team.title || '').toLowerCase().includes(q) || (team.description || '').toLowerCase().includes(q),
    );
  }

  isTeamSelected(teamId: string): boolean {
    return this.draft.selectedTeamIds.includes(teamId);
  }

  toggleTeam(team: DwWorkerGroup): void {
    const teamId = team.teamId;
    if (!teamId) return;
    if (this.isTeamSelected(teamId)) {
      this.draft = { ...this.draft, selectedTeamIds: this.draft.selectedTeamIds.filter((id) => id !== teamId) };
      delete this.teamPrompts[teamId];
      delete this.teamPromptErrors[teamId];
      return;
    }
    this.draft = { ...this.draft, selectedTeamIds: [...this.draft.selectedTeamIds, teamId] };
  }

  isTeamPromptError(teamId: string): boolean {
    return !!this.teamPromptErrors[teamId];
  }

  trackByTeamId(_: number, team: DwWorkerGroup): string {
    return team.teamId;
  }

  /** 选择预置模板后自动解析 sample 字段路径，并重置条件 */
  onTemplateChange(templateId: string, skipResetConditions = false): void {
    const doChange = () => {
      const tpl = this.presetTemplateMap.get(templateId);
      if (tpl?.sample) {
        this.draft.fieldPaths = this.flattenKeys(tpl.sample);
      } else {
        this.draft.fieldPaths = [];
      }
      this.resetConditions();
    };
    if (skipResetConditions) {
      const tpl = this.presetTemplateMap.get(templateId);
      this.draft.fieldPaths = tpl?.sample ? this.flattenKeys(tpl.sample) : [];
    } else {
      this.confirmResetConditions(doChange);
    }
  }

  private get hasNonEmptyConditions(): boolean {
    return this.draft.conditions.some((g) => g.rows.some((r) => r.field || r.operator || r.value));
  }

  private confirmResetConditions(action: () => void): void {
    if (!this.hasNonEmptyConditions) {
      action();
      return;
    }
    this.pendingAction = action;
    this.conditionResetConfirmRef = this.modal.create({
      nzContent: this.conditionResetConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.conditionResetConfirmRef.afterClose.pipe(takeUntil(this.destroy$)).subscribe((confirmed: unknown) => {
      this.conditionResetConfirmRef = null;
      if (confirmed === true && this.pendingAction) {
        this.pendingAction();
      }
      this.pendingAction = null;
    });
  }

  confirmConditionReset(): void {
    this.conditionResetConfirmRef?.close(true);
  }

  cancelConditionReset(): void {
    this.conditionResetConfirmRef?.close(false);
  }

  private resetConditions(): void {
    this.draft = {
      ...this.draft,
      rootLogic: 'and',
      conditions: [{ logic: 'and', rows: [{ field: '', operator: '', value: '' }] }],
    };
  }

  private flattenKeys(obj: Record<string, unknown>, prefix = '', depth = 0): string[] {
    if (depth > 2) return [];
    const paths: string[] = [];
    for (const key of Object.keys(obj)) {
      const path = prefix ? `${prefix}.${key}` : key;
      paths.push(path);
      const val = obj[key];
      if (val && typeof val === 'object' && !Array.isArray(val) && depth < 1) {
        paths.push(...this.flattenKeys(val as Record<string, unknown>, path, depth + 1));
      }
    }
    return paths;
  }

  parseCustomJson(): void {
    this.jsonErrorText = '';
    const doParseAndReset = () => {
      try {
        const parsed = JSON.parse(this.draft.customJson);
        if (typeof parsed === 'object' && parsed !== null) {
          this.draft.fieldPaths = this.flattenKeys(parsed as Record<string, unknown>);
          this.resetConditions();
        } else {
          this.jsonErrorText = 'JSON 必须是对象格式';
        }
      } catch {
        this.jsonErrorText = 'JSON 格式错误，请检查';
      }
    };
    this.confirmResetConditions(doParseAndReset);
  }

  // ─── Mock data ───
  loadRules(): void {
    this.loading = true;
    this.errorText = '';
    const offset = (this.pageIndex - 1) * this.pageSize;
    this.webhookRuleService.getRules(this.groupName, offset, this.pageSize)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          // 组的触发目标在 expert_targets 里，合并进 targets 供列表统一展示
          this.rules = (res.results ?? []).map((rule: any) => {
            const teams = (rule.expert_targets ?? []).map((team: any) => ({
              id: team.id,
              name: team.name || team.team_id,
              prompt: team.prompt ?? '',
              _isTeam: true,
            }));
            return { ...rule, targets: [...(rule.targets ?? []), ...teams] };
          });
          this.total = res.count ?? 0;
          this.loading = false;
        },
        error: () => {
          this.errorText = '加载规则列表失败，请稍后重试。';
          this.loading = false;
        },
      });
  }

  onPageChange(page: number): void {
    this.pageIndex = page;
    this.loadRules();
  }

  trackByRuleId = (_: number, item: any): number => item.id;
  trackByConditionRow = (i: number): number => i;

  expandedTargetRuleIds = new Set<number>();

  /** 根据 source_type + source_template_key 解析来源标签 */
  resolveSourceLabel(rule: any): string {
    if (rule.nature_rule) return '自然语言规则';
    if (rule.source_type === 'custom_json') return '自定义 JSON';
    const key = rule.source_template_key;
    if (key === 'redmine') return 'Redmine';
    if (key === 'gitlab') return 'GitLab';
    return key ?? rule.source_type ?? '—';
  }

  isSourceCustom(rule: any): boolean {
    return !rule.nature_rule && rule.source_type === 'custom_json';
  }

  isSourceNature(rule: any): boolean {
    return !!rule.nature_rule;
  }

  toggleTargetExpand(ruleId: number): void {
    if (this.expandedTargetRuleIds.has(ruleId)) {
      this.expandedTargetRuleIds.delete(ruleId);
    } else {
      this.expandedTargetRuleIds.add(ruleId);
    }
  }

  isTargetExpanded(ruleId: number): boolean {
    return this.expandedTargetRuleIds.has(ruleId);
  }

  // ─── Navigation ───
  goToList(): void {
    this.currentView = 'list';
    this.showSandbox = false;
    this.loadRules();
  }

  openCreate(): void {
    this.draft = this.createEmptyDraft();
    this.nameErrorText = '';
    this.jsonErrorText = '';
    this.natureRuleErrorText = '';
    this.agentPrompts = {};
    this.promptErrors = {};
    this.teamPrompts = {};
    this.teamPromptErrors = {};
    this.resetWorkerList();
    this.loadTeams();
    this.currentView = 'edit';
  }

  openEdit(rule: any): void {
    this.agentPrompts = {};
    this.promptErrors = {};
    this.teamPrompts = {};
    this.teamPromptErrors = {};
    this.nameErrorText = '';
    this.jsonErrorText = '';
    this.natureRuleErrorText = '';
    this.resetWorkerList();
    this.loadTeams();
    this.loading = true;

    this.webhookRuleService.getRule(rule.id, this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (raw) => {
          this.loading = false;
          this.draft = this.mapRuleDetailToDraft(raw);
          // 若为模板类型，自动解析字段路径（跳过条件重置，条件已从 API 回填）
          if (this.draft.sourceType === 'template' && this.draft.sourceTemplate) {
            this.onTemplateChange(this.draft.sourceTemplate, true);
          }
          // 若为自定义 JSON 类型，自动解析 sample_json 字段路径
          if (this.draft.sourceType === 'custom' && this.draft.customJson) {
            try {
              const parsed = JSON.parse(this.draft.customJson);
              if (typeof parsed === 'object' && parsed !== null) {
                this.draft.fieldPaths = this.flattenKeys(parsed as Record<string, unknown>);
              }
            } catch { /* 解析失败忽略，用户可手动点解析 */ }
          }
          // 自然语言规则无需解析字段路径
          // 回填提示词：expert_targets 按 team_id 回填组提示词；targets 回填员工提示词
          for (const t of raw.expert_targets ?? []) {
            const key = String(t.team_id);
            if (key && !this.teamPrompts[key]) this.teamPrompts[key] = t.prompt ?? '';
          }
          for (const t of raw.targets ?? []) {
            this.agentPrompts[String(t.id)] = t.prompt ?? '';
          }
          this.currentView = 'edit';
        },
        error: () => {
          this.loading = false;
        },
      });
  }

  /** 将 getRaw 返回的 snake_case 规则详情映射到 draft */
  private mapRuleDetailToDraft(raw: any): WebhookRuleDraft {
    // 自然语言规则：nature_rule 有值时优先识别
    const natureRule: string = raw.nature_rule ?? raw.natureRule ?? '';
    const isNature = !!natureRule;
    const sourceType: 'template' | 'custom' | 'nature' = isNature
      ? 'nature'
      : (raw.source_type === 'template' ? 'template' : 'custom');

    // 从 condition_tree 中解析出条件组数组
    const conditions: { logic: 'and' | 'or'; rows: { field: string; operator: string; value: string }[] }[] = [];
    let rootLogic: 'and' | 'or' = raw.condition_tree?.logic ?? 'and';

    const tree = raw.condition_tree;
    if (!isNature && tree?.type === 'group' && Array.isArray(tree.children)) {
      const childGroups = tree.children.filter((c: any) => c.type === 'group');
      const directConditions = tree.children.filter((c: any) => c.type === 'condition');

      if (childGroups.length > 0) {
        rootLogic = tree.logic ?? 'and';
        for (const g of childGroups) {
          conditions.push({
            logic: g.logic ?? 'and',
            rows: (g.children ?? []).map((r: any) => ({ field: r.field ?? '', operator: r.op ?? '', value: r.value ?? '' })),
          });
        }
      } else if (directConditions.length > 0) {
        conditions.push({
          logic: tree.logic ?? 'and',
          rows: directConditions.map((r: any) => ({ field: r.field ?? '', operator: r.op ?? '', value: r.value ?? '' })),
        });
      }
    }

    if (!conditions.length) {
      conditions.push({ logic: 'and', rows: [{ field: '', operator: '', value: '' }] });
    }

    // targets = 单独选择的数字员工；expert_targets = 数字员工组
    const targetList: any[] = raw.targets ?? [];
    const expertTargetList: any[] = raw.expert_targets ?? [];
    const selectedAgentIds = targetList.map((t) => String(t.id));
    const selectedTeamIds = [...new Set(expertTargetList.map((t) => String(t.team_id)))].filter(Boolean);

    return {
      id: raw.id,
      name: raw.name ?? '',
      enabled: raw.enabled ?? true,
      sourceType,
      sourceTemplate: raw.source_template_key ?? '',
      customJson: raw.sample_json ?? '',
      natureRule,
      fieldPaths: [],
      rootLogic,
      conditions,
      selectedAgentIds,
      selectedTeamIds,
      notifyConfig: raw.notify_config ? {
        notifyMode: raw.notify_config.notify_mode,
        enabled: raw.notify_config.enabled,
        onStart: raw.notify_config.on_start,
        onSuccess: raw.notify_config.on_success,
        onFailure: raw.notify_config.on_failure,
        onTimeout: raw.notify_config.on_timeout,
        onHitl: raw.notify_config.on_hitl,
        timeoutMinutes: raw.notify_config.timeout_minutes,
        targets: (raw.notify_config.targets ?? []).map((t: any) => ({
          targetType: t.target_type,
          targetId: t.target_id,
          displayName: t.display_name,
        })),
      } : { notifyMode: 'off' },
    };
  }

  // ─── Callback Modal ───
  openCallbackModal(): void {
    this.showCallbackModal = true;
  }
  closeCallbackModal(): void {
    this.showCallbackModal = false;
  }
  switchCallbackTab(tab: 'redmine' | 'gitlab' | 'custom'): void {
    this.activeCallbackTab = tab;
  }
  copyCallbackUrl(): void {
    navigator.clipboard.writeText(this.activeCallbackUrl);
  }

  // ─── Source type ───
  switchSourceType(type: 'template' | 'custom' | 'nature'): void {
    if (this.draft.sourceType === type) return;
    this.confirmResetConditions(() => {
      this.draft.sourceType = type;
      this.resetConditions();
      this.restoreFieldPaths(type);
    });
  }

  /** 切换来源 tab 后，从已有数据恢复字段路径 */
  private restoreFieldPaths(type: 'template' | 'custom' | 'nature'): void {
    if (type === 'nature') {
      // 自然语言规则不依赖字段路径
      this.draft.fieldPaths = [];
      return;
    }
    if (type === 'template') {
      if (this.draft.sourceTemplate) {
        const tpl = this.presetTemplateMap.get(this.draft.sourceTemplate);
        this.draft.fieldPaths = tpl?.sample ? this.flattenKeys(tpl.sample) : [];
      } else {
        this.draft.fieldPaths = [];
      }
    } else {
      if (this.draft.customJson) {
        try {
          const parsed = JSON.parse(this.draft.customJson);
          this.draft.fieldPaths = (typeof parsed === 'object' && parsed !== null)
            ? this.flattenKeys(parsed as Record<string, unknown>)
            : [];
        } catch {
          this.draft.fieldPaths = [];
        }
      } else {
        this.draft.fieldPaths = [];
      }
    }
  }

  // ─── Field paths ───
  /** 当前模板下字段路径对应的中文名（来自 preset template 的 field_labels） */
  private get activeFieldLabels(): Record<string, string> {
    if (this.draft.sourceType !== 'template' || !this.draft.sourceTemplate) {
      return {};
    }
    return this.presetFieldLabelsMap.get(this.draft.sourceTemplate) ?? {};
  }

  /** 可用字段 / 条件下拉展示：有中文名时追加（中文名） */
  formatFieldPath(path: string): string {
    const label = this.activeFieldLabels[path];
    return label ? `${path}（${label}）` : path;
  }

  removeFieldPath(idx: number): void {
    this.draft.fieldPaths = this.draft.fieldPaths.filter((_, i) => i !== idx);
  }

  // ─── Conditions ───
  /** 条件组根逻辑切换 */
  toggleRootLogic(logic: 'and' | 'or'): void {
    this.draft.rootLogic = logic;
  }

  /** 条件组内逻辑切换 */
  toggleGroupLogic(groupIdx: number, logic: 'and' | 'or'): void {
    const groups = [...this.draft.conditions];
    groups[groupIdx] = { ...groups[groupIdx], logic };
    this.draft = { ...this.draft, conditions: groups };
  }

  addConditionRow(groupIdx: number): void {
    const groups = [...this.draft.conditions];
    groups[groupIdx] = {
      ...groups[groupIdx],
      rows: [...groups[groupIdx].rows, { field: '', operator: '', value: '' }],
    };
    this.draft = { ...this.draft, conditions: groups };
  }

  removeConditionRow(groupIdx: number, rowIdx: number): void {
    const groups = [...this.draft.conditions];
    const rows = groups[groupIdx].rows.filter((_, i) => i !== rowIdx);
    if (rows.length === 0) {
      this.removeConditionGroup(groupIdx);
      return;
    }
    groups[groupIdx] = { ...groups[groupIdx], rows };
    this.draft = { ...this.draft, conditions: groups };
  }

  removeConditionGroup(groupIdx: number): void {
    const groups = this.draft.conditions.filter((_, i) => i !== groupIdx);
    if (groups.length === 0) {
      // 至少保留一个空组
      this.draft = {
        ...this.draft,
        conditions: [{ logic: 'and', rows: [{ field: '', operator: '', value: '' }] }],
      };
      return;
    }
    this.draft = { ...this.draft, conditions: groups };
  }

  addConditionGroup(): void {
    this.draft = {
      ...this.draft,
      conditions: [
        ...this.draft.conditions,
        { logic: 'and' as const, rows: [{ field: '', operator: '', value: '' }] },
      ],
    };
  }

  operatorHidesValue(operator: string): boolean {
    return ['exists', 'not_exists', 'is_empty', 'is_not_empty'].includes(operator)
      || (this.operators.find((o) => o.value === operator)?.hidesValue ?? false);
  }

  /** 逻辑表达式 token 数组，用于差异化着色渲染 */
  get logicExpressionTokens(): { type: 'paren' | 'logic' | 'key' | 'op' | 'val' | 'space'; text: string }[] {
    const tokens: { type: 'paren' | 'logic' | 'key' | 'op' | 'val' | 'space'; text: string }[] = [];
    if (!this.draft.conditions.length) return tokens;

    const sp = () => tokens.push({ type: 'space', text: ' ' });
    const groups = this.draft.conditions
      .map((group) => group.rows.filter((r) => r.field));

    const hasMultipleGroups = groups.filter((g) => g.length > 0).length > 1;
    let firstGroup = true;

    for (let gi = 0; gi < this.draft.conditions.length; gi++) {
      const group = this.draft.conditions[gi];
      const rows = group.rows.filter((r) => r.field);
      if (!rows.length) continue;

      if (!firstGroup) {
        sp();
        tokens.push({ type: 'logic', text: this.draft.rootLogic.toUpperCase() });
        sp();
      }
      firstGroup = false;

      const needParen = hasMultipleGroups || rows.length > 1;
      if (needParen) tokens.push({ type: 'paren', text: '(' });

      let firstRow = true;
      for (const row of rows) {
        if (!firstRow) {
          sp();
          tokens.push({ type: 'logic', text: group.logic.toUpperCase() });
          sp();
        }
        firstRow = false;

        if (needParen) sp();
        tokens.push({ type: 'key', text: row.field });
        sp();
        const opLabel = this.operators.find((o) => o.value === row.operator)?.label ?? row.operator;
        tokens.push({ type: 'op', text: opLabel });
        if (!this.operatorHidesValue(row.operator) && row.value) {
          sp();
          tokens.push({ type: 'val', text: `"${row.value}"` });
        }
      }

      if (needParen) {
        sp();
        tokens.push({ type: 'paren', text: ')' });
      }
    }

    return tokens;
  }

  get logicExpressionPreview(): string {
    return this.logicExpressionTokens.map((t) => t.text).join('');
  }

  // ─── Targets ───
  isAgentSelected(id: number): boolean {
    return this.draft.selectedAgentIds.includes(String(id));
  }

  toggleAgent(id: number): void {
    const sid = String(id);
    if (this.isAgentSelected(id)) {
      this.draft = {
        ...this.draft,
        selectedAgentIds: this.draft.selectedAgentIds.filter((i) => i !== sid),
      };
      delete this.agentPrompts[sid];
      delete this.promptErrors[sid];
    } else {
      this.draft = { ...this.draft, selectedAgentIds: [...this.draft.selectedAgentIds, sid] };
      // 默认填充 samplePrompt
      const worker = this.workerList.find((w) => w.id === id);
      if (worker?.samplePrompt && !this.agentPrompts[sid]) {
        this.agentPrompts[sid] = worker.samplePrompt;
      }
    }
  }

  removeTargetAgent(id: string): void {
    this.draft = {
      ...this.draft,
      selectedAgentIds: this.draft.selectedAgentIds.filter((i) => i !== id),
    };
    delete this.agentPrompts[id];
    delete this.promptErrors[id];
  }

  isPromptError(id: number): boolean {
    return !!this.promptErrors[String(id)];
  }

  get selectedTargetCount(): number {
    return this.draft.selectedAgentIds.length;
  }

  getAgentName(id: string): string {
    return this.workerList.find((w) => String(w.id) === id)?.displayName
      || this.workerList.find((w) => String(w.id) === id)?.name
      || id;
  }

  // ─── Save ───
  saveRule(): void {
    this.nameErrorText = '';
    this.natureRuleErrorText = '';
    const name = this.draft.name.trim();
    if (!name) {
      this.nameErrorText = '规则名称不能为空';
      return;
    }
    if (name.length > 50) {
      this.nameErrorText = '规则名称不能超过 50 个字符';
      return;
    }

    // 自然语言规则：描述不能为空
    if (this.draft.sourceType === 'nature' && !this.draft.natureRule.trim()) {
      this.natureRuleErrorText = '自然语言规则描述不能为空';
      return;
    }

    // 校验所有选中数字员工 / 数字员工组的提示词（自然语言规则无需选择目标，跳过）
    this.promptErrors = {};
    this.teamPromptErrors = {};
    let hasPromptError = false;
    if (this.draft.sourceType !== 'nature') {
      for (const sid of this.draft.selectedAgentIds) {
        if (!this.agentPrompts[sid]?.trim()) {
          this.promptErrors[sid] = true;
          hasPromptError = true;
        }
      }
      for (const teamId of this.draft.selectedTeamIds) {
        if (!this.teamPrompts[teamId]?.trim()) {
          this.teamPromptErrors[teamId] = true;
          hasPromptError = true;
        }
      }
    }
    if (hasPromptError) {
      return;
    }

    const nc = this.draft.notifyConfig;
    if (nc?.notifyMode === 'custom' && !nc.onStart && !nc.onSuccess && !nc.onFailure && !nc.onTimeout && !nc.onHitl) {
      this.message.warning('请至少选择一个触发事件');
      return;
    }
    if (nc?.notifyMode === 'custom' && !nc.targets?.length) {
      this.message.warning('通知目标不能为空，请至少添加一个目标');
      return;
    }

    const body = this.buildRequestBody();
    const req$ = this.draft.id
      ? this.webhookRuleService.updateRule(this.draft.id, this.groupName, body)
      : this.webhookRuleService.createRule(body);

    req$.pipe(takeUntil(this.destroy$)).subscribe({
      next: () => this.goToList(),
      error: (e: any) => console.error('保存失败', e),
    });
  }

  private buildRequestBody() {
    const { draft } = this;

    const notifyConfigToSnake = (cfg: NotifyApiConfig | undefined) => {
      if (!cfg) return undefined;
      return {
        notify_mode: cfg.notifyMode,
        enabled: cfg.enabled,
        on_start: cfg.onStart,
        on_success: cfg.onSuccess,
        on_failure: cfg.onFailure,
        on_timeout: cfg.onTimeout,
        on_hitl: cfg.onHitl,
        timeout_minutes: cfg.timeoutMinutes,
        targets: (cfg.targets ?? []).map((t) => ({
          target_type: t.targetType,
          target_id: t.targetId,
          display_name: t.displayName,
        })),
      };
    };

    // 构建 condition_tree
    const buildConditionTree = (conditions: typeof draft.conditions, rootLogic: 'and' | 'or') => {
      if (!conditions.length) {
        return { type: 'group' as const, logic: rootLogic, children: [] };
      }
      const groupNodes = conditions.map((group) => ({
        type: 'group' as const,
        logic: group.logic,
        children: group.rows
          .filter((r) => r.field && r.operator)
          .map((r) => ({
            type: 'condition' as const,
            field: r.field,
            op: r.operator,
            value: r.value,
          })),
      })).filter((g) => g.children.length > 0);

      return {
        type: 'group' as const,
        logic: rootLogic,
        children: groupNodes,
      };
    };

    // 单独选中的数字员工走 targets；数字员工组走 expert_targets（一项一个组，不展开成员）
    const targets = draft.selectedAgentIds.map((sid) => {
      const worker = this.workerList.find((w) => String(w.id) === sid);
      return {
        id: sid,
        name: worker?.displayName || worker?.name || sid,
        prompt: this.agentPrompts[sid] ?? '',
      };
    });
    // draft 里是 camelCase，提交前统一转 snake_case
    const expertTargets = draft.selectedTeamIds.flatMap((teamId) => {
      const team = this.teamList.find((t) => t.teamId === teamId);
      if (!team) return [];
      return [{
        id: String(team.id),
        team_id: team.teamId,
        name: team.title,
        prompt: (this.teamPrompts[teamId] ?? '').trim(),
      }];
    });

    // 自然语言规则：nature_rule 有值，condition_tree 为空对象，targets 为空（无需数字员工）；三者互斥
    if (draft.sourceType === 'nature') {
      return {
        name: draft.name.trim(),
        group_name: this.groupName,
        source_type: 'template' as 'template' | 'custom_json',
        source_template_key: '',
        sample_json: '',
        condition_tree: {},
        nature_rule: draft.natureRule.trim(),
        targets: [],
        expert_targets: [],
        enabled: draft.enabled,
        notify_config: notifyConfigToSnake(draft.notifyConfig),
      };
    }

    return {
      name: draft.name.trim(),
      group_name: this.groupName,
      source_type: (draft.sourceType === 'template' ? 'template' : 'custom_json') as 'template' | 'custom_json',
      ...(draft.sourceType === 'template' ? { source_template_key: draft.sourceTemplate } : {}),
      ...(draft.sourceType === 'custom' ? { sample_json: draft.customJson } : {}),
      condition_tree: buildConditionTree(draft.conditions, draft.rootLogic),
      targets,
      expert_targets: expertTargets,
      enabled: draft.enabled,
      notify_config: notifyConfigToSnake(draft.notifyConfig),
    };
  }

  // ─── Delete ───
  private showDeleteRuleConfirm(ruleName: string): Promise<boolean> {
    this.deleteRuleConfirmTarget = ruleName || '';
    const ref = this.modal.create<unknown, 'confirm' | 'cancel' | undefined>({
      nzContent: this.deleteRuleConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });

    return new Promise((resolve) => {
      ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((result) => {
        resolve(result === 'confirm');
      });
    });
  }

  deleteRule(rule: { id: number; name?: string }): void {
    this.showDeleteRuleConfirm(rule.name || '').then((confirmed) => {
      if (!confirmed) return;

      this.webhookRuleService
        .deleteRule(rule.id, this.groupName)
        .pipe(takeUntil(this.destroy$))
        .subscribe({
          next: () => this.loadRules(),
          error: (e: any) => console.error('删除失败', e),
        });
    });
  }

  // ─── Toggle enabled ───
  toggleEnabled(rule: any, enabled: boolean): void {
    const prev = rule.enabled;
    rule.enabled = enabled;
    this.webhookRuleService.toggleEnabled(rule.id, this.groupName, enabled)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        error: () => { rule.enabled = prev; },
      });
  }

  // ─── Sandbox ───
  toggleSandbox(): void {
    this.showSandbox = !this.showSandbox;
  }
}
