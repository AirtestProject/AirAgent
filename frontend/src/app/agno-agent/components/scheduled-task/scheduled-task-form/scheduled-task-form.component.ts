import { Component, OnInit, OnDestroy, Input, Output, EventEmitter, ChangeDetectorRef } from '@angular/core';
import { Subject } from 'rxjs';
import { finalize, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { ScheduledTaskService, AutomatedTask, TaskFormPayload, ResultNotifyConfig, VersionDateField, VersionDateFieldsResponse } from '../../../../services/scheduled-task/scheduled-task.service';
import { AgentSkillsService, EnabledSkill, KbDocset } from '../../../../services/settings/agent-skills.service';
import { LlmModelService, LlmModel } from '../../../../services/settings/llm-model.service';
import { DigitalWorkerService } from '../../../../services/digital-worker/digital-worker.service';
import { DigitalWorkerGroupService } from '../../../../services/digital-worker/digital-worker-group.service';
import { DigitalWorker, DwWorkerGroup } from '@domain/digital-worker';
import { NotifyApiConfig } from '../../../../agno-agent/settings/task-notify-config/task-notify-config.component';
import { canOpenImClient, getImProductName, isProjectConfigPageEnabled } from '@config/app.config.helpers';

type FrequencyType = 'daily' | 'interval' | 'once' | 'version_day';

interface VersionDayTrigger {
  id: number;
  direction: 'before' | 'on' | 'after';
  days: number;
  time: Date | null;
}

interface TaskDocset {
  env: string;
  name: string;
  docsetId: string;
  hierarchicalLabels: any[];
}

interface TaskWorker {
  name: string;
  agentUrl: string;
  description: string;
  displayName: string;
}

type TaskScope = 'private' | 'project';

interface TaskForm {
  name: string;
  prompt: string;
  model: string;
  skills: string[];
  docsets: TaskDocset[];
  digitalWorkers: TaskWorker[];
  /** 已选数字员工组 team_id */
  expertTeams: string[];
  frequencyType: FrequencyType;
  execTime: string;
  intervalValue: number;
  intervalUnit: string;
  weekdays: number[];
  startDate: string;
  endDate: string;
  scope: TaskScope;
  notifyConfig: NotifyApiConfig;
  resultNotifyConfig: ResultNotifyConfig;
  disableHitl: boolean;
  versionDayFieldId: string;
  versionDayTriggers: VersionDayTrigger[];
}

@Component({
  selector: 'app-scheduled-task-form',
  templateUrl: './scheduled-task-form.component.html',
  styleUrls: ['./scheduled-task-form.component.less'],
})
export class ScheduledTaskFormComponent implements OnInit, OnDestroy {
  @Input() task: AutomatedTask | null = null;
  @Input() groupName = '_demo';
  @Output() saved = new EventEmitter<void>();
  @Output() cancelled = new EventEmitter<void>();

  private destroy$ = new Subject<void>();
  saving = false;

  form: TaskForm = this.getEmptyForm();
  /** 「版本日」频率是否可选（依赖需求管理系统配置 projectConfigPages.redmine） */
  readonly canUseVersionDay = isProjectConfigPageEnabled('redmine');
  /** 是否展示「任务结果推送」（Im 机器人配置 urls.im.openClient） */
  readonly canNotifyResult = canOpenImClient();
  readonly imName = getImProductName();

  // 生效日期区间视图模型（nz-range-picker 绑定 [Date, Date]；form.startDate/endDate 仍为 yyyy-MM-dd 字符串作为提交源）
  dateRange: [Date | null, Date | null] | null = null;

  // ── Toolbar data ──────────────────────────────────────────────
  llmModels: LlmModel[] = [];
  skillOptions: EnabledSkill[] = [];
  docsetOptions: KbDocset[] = [];
  workerOptions: DigitalWorker[] = [];
  groupOptions: DwWorkerGroup[] = [];

  filteredSkills: EnabledSkill[] = [];
  filteredDocsets: KbDocset[] = [];
  filteredWorkers: DigitalWorker[] = [];
  filteredGroups: DwWorkerGroup[] = [];

  llmVisible = false;
  skillVisible = false;
  docsetVisible = false;
  workerVisible = false;
  groupVisible = false;

  skillSearch = '';
  docsetSearch = '';
  workerSearch = '';
  groupSearch = '';

  // No-hot-method checked maps
  skillCheckedMap: Record<string, boolean> = {};
  docsetCheckedMap: Record<string, boolean> = {};
  workerCheckedMap: Record<string, boolean> = {};
  groupCheckedMap: Record<string, boolean> = {};
  weekdayCheckedMap: Record<number, boolean> = {};

  selectedModelName = 'Auto';
  selectedSkillCount = 0;
  selectedDocsetCount = 0;
  selectedWorkerCount = 0;
  selectedGroupCount = 0;

  // ── Static options ────────────────────────────────────────────
  readonly intervalUnits = [
    { label: '分钟', value: 'minutes' },
    { label: '小时', value: 'hours' },
    { label: '天', value: 'days' },
  ];

  readonly weekdayOptions = [
    { label: '周一', value: 1 },
    { label: '周二', value: 2 },
    { label: '周三', value: 3 },
    { label: '周四', value: 4 },
    { label: '周五', value: 5 },
    { label: '周六', value: 6 },
    { label: '周日', value: 7 },
  ];

  readonly versionDayDirectionOptions = [
    { label: '版本日前', value: 'before' },
    { label: '版本日当天', value: 'on' },
    { label: '版本日后', value: 'after' },
  ];

  // ── Version day fields ────────────────────────────────────────
  versionDateFields: VersionDateField[] = [];
  versionDateFieldsLoading = false;
  versionDateFieldsRefreshing = false;

  private versionDayTriggerNextId = 1;

  constructor(
    private taskService: ScheduledTaskService,
    private skillsService: AgentSkillsService,
    private llmService: LlmModelService,
    private dwService: DigitalWorkerService,
    private groupService: DigitalWorkerGroupService,
    private message: NzMessageService,
    private cdr: ChangeDetectorRef
  ) { }

  ngOnInit(): void {
    this.loadData();
    this.loadVersionDateFields();
    if (this.task) {
      this.loadTask(this.task);
    } else {
      this.refreshCheckedMaps();
    }
    this.refreshVersionDayPreview();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ── Data loading ──────────────────────────────────────────────

  loadVersionDateFields(refresh = false): void {
    if (!this.groupName) return;
    if (refresh) {
      this.versionDateFieldsRefreshing = true;
    } else {
      this.versionDateFieldsLoading = true;
    }
    this.taskService
      .getVersionDateFields(this.groupName, refresh)
      .pipe(
        finalize(() => {
          this.versionDateFieldsLoading = false;
          this.versionDateFieldsRefreshing = false;
          this.cdr.markForCheck();
        }),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: (res) => {
          this.versionDateFields = res.groups;
          this.refreshVersionDayPreview();
        },
        error: () => {
          this.message.error('获取版本日候选字段失败');
        },
      });
  }

  private loadData(): void {
    this.llmService
      .getModels()
      .pipe(takeUntil(this.destroy$))
      .subscribe((models) => {
        this.llmModels = models;
        if (this.form.model) {
          const matched = models.find((m) => m.name === this.form.model);
          this.selectedModelName = matched?.name || 'Auto';
        }
        this.cdr.markForCheck();
      });

    this.skillsService
      .getEnabledSkills({ groupName: this.groupName })
      .pipe(takeUntil(this.destroy$))
      .subscribe((skills) => {
        this.skillOptions = skills;
        this.filteredSkills = [...skills];
        this.cdr.markForCheck();
      });

    this.skillsService
      .getEnabledDocsets({ groupName: this.groupName })
      .pipe(takeUntil(this.destroy$))
      .subscribe((docsets) => {
        const items: KbDocset[] = (docsets ?? []).map((d) => ({
          env: d.env,
          name: d.name ?? '',
          docset_id: d.docsetId,
          docsetId: d.docsetId,
          hierarchical_labels: d.hierarchicalLabels ?? [],
          hierarchicalLabels: d.hierarchicalLabels ?? [],
          description: d.description,
        }));
        this.docsetOptions = items;
        this.filteredDocsets = [...items];
        this.cdr.markForCheck();
      });

    this.dwService
      .getSuggestWorkersWithSchema(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe((workers) => {
        this.workerOptions = workers;
        this.filteredWorkers = [...workers];
        this.cdr.markForCheck();
      });

    this.groupService
      .getAllGroups(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe((groups) => {
        this.groupOptions = groups;
        this.filteredGroups = [...groups];
        this.cdr.markForCheck();
      });
  }

  private loadTask(task: AutomatedTask): void {
    this.form = {
      name: task.name,
      prompt: task.prompt,
      model: task.model || '',
      skills: [...(task.skills || [])],
      docsets: (task.docsets || []).map((d) => ({
        env: d.env || '',
        name: d.name,
        docsetId: d.docsetId,
        hierarchicalLabels: d.hierarchicalLabels || [],
      })),
      digitalWorkers: (task.digitalWorkers || []).map((w) => ({ ...w })),
      expertTeams: this.resolveExpertTeamIds(task),
      scope: task.scope || 'private',
      frequencyType: this.normalizeFrequencyType(task.frequencyType),
      execTime: task.execTime || '08:30',
      intervalValue: task.intervalValue || 30,
      intervalUnit: task.intervalUnit || 'minutes',
      weekdays: [...(task.weekdays || [1, 2, 3, 4, 5])],
      startDate: task.startDate || '',
      endDate: task.endDate || '',
      notifyConfig: task.notifyConfig || { notifyMode: 'off' },
      resultNotifyConfig: task.resultNotifyConfig || { enabled: false, robot: '', targets: [], atAll: false, atUids: [] },
      disableHitl: task.disableHitl ?? false,
      versionDayFieldId: (task as any).vdConfig?.fieldKey || '',
      versionDayTriggers: ((task as any).vdConfig?.triggers || []).map((t: any, i: number) => {
        const time = (() => { const d = new Date(); const [h, m] = String(t.runTime || '09:00').split(':'); d.setHours(Number(h) || 9, Number(m) || 0, 0, 0); return d; })();
        return { id: i + 1, direction: t.offsetDirection || 'before', days: t.offsetDays ?? 1, time };
      }),
    };

    this.refreshCheckedMaps();
    this.versionDayTriggerNextId = this.form.versionDayTriggers.length + 1;

    if (task.model) {
      const foundByName = this.llmModels.find((m) => m.name === task.model);
      const foundById = this.llmModels.find((m) => m.id === task.model);
      const resolved = foundByName || foundById;
      this.selectedModelName = resolved?.name || task.model;
      this.form.model = resolved?.name || task.model;
    }

    const startDate = this.parseDate(this.form.startDate);
    const endDate = this.parseDate(this.form.endDate);
    this.dateRange = startDate && endDate ? [startDate, endDate] : null;
  }

  /** 读侧只有 expert_teams_info（含 team_id），写侧才是 team_id 数组 */
  private resolveExpertTeamIds(task: AutomatedTask): string[] {
    if (Array.isArray(task.expertTeamsInfo)) {
      return task.expertTeamsInfo.map((team) => team.teamId).filter((teamId): teamId is string => !!teamId);
    }
    return Array.isArray(task.expertTeams) ? task.expertTeams.filter(Boolean) : [];
  }

  private refreshCheckedMaps(): void {
    this.skillCheckedMap = {};
    this.form.skills.forEach((id) => (this.skillCheckedMap[id] = true));
    this.selectedSkillCount = this.form.skills.length;

    this.docsetCheckedMap = {};
    this.form.docsets.forEach((d) => (this.docsetCheckedMap[d.docsetId] = true));
    this.selectedDocsetCount = this.form.docsets.length;

    this.workerCheckedMap = {};
    this.form.digitalWorkers.forEach((w) => (this.workerCheckedMap[w.name] = true));
    this.selectedWorkerCount = this.form.digitalWorkers.length;

    this.groupCheckedMap = {};
    this.form.expertTeams.forEach((teamId) => (this.groupCheckedMap[teamId] = true));
    this.selectedGroupCount = this.form.expertTeams.length;

    this.weekdayCheckedMap = {};
    this.form.weekdays.forEach((d) => (this.weekdayCheckedMap[d] = true));
  }

  // ── Toolbar toggles ───────────────────────────────────────────

  selectModel(modelId: string, event: Event): void {
    event.stopPropagation();
    const model = this.llmModels.find((m) => m.id === modelId);
    this.form.model = model?.name || '';
    this.selectedModelName = model?.name || 'Auto';
    this.llmVisible = false;
  }

  clearModel(event: Event): void {
    event.stopPropagation();
    this.form.model = '';
    this.selectedModelName = 'Auto';
    this.llmVisible = false;
  }

  toggleSkill(skillId: string, event: Event): void {
    event.stopPropagation();
    if (this.skillCheckedMap[skillId]) {
      delete this.skillCheckedMap[skillId];
      this.form.skills = this.form.skills.filter((id) => id !== skillId);
    } else {
      this.skillCheckedMap[skillId] = true;
      this.form.skills = [...this.form.skills, skillId];
    }
    this.selectedSkillCount = this.form.skills.length;
  }

  toggleDocset(docset: KbDocset, event: Event): void {
    event.stopPropagation();
    const id = docset.docsetId || (docset as any).docset_id || (docset as any).code;
    if (this.docsetCheckedMap[id]) {
      delete this.docsetCheckedMap[id];
      this.form.docsets = this.form.docsets.filter((d) => d.docsetId !== id);
    } else {
      this.docsetCheckedMap[id] = true;
      this.form.docsets = [
        ...this.form.docsets,
        {
          env: docset.env || '',
          name: docset.name,
          docsetId: id,
          hierarchicalLabels: docset.hierarchicalLabels || (docset as any).hierarchical_labels || [],
        },
      ];
    }
    this.selectedDocsetCount = this.form.docsets.length;
  }

  toggleWorker(worker: DigitalWorker, event: Event): void {
    event.stopPropagation();
    if (this.workerCheckedMap[worker.name]) {
      delete this.workerCheckedMap[worker.name];
      this.form.digitalWorkers = this.form.digitalWorkers.filter((w) => w.name !== worker.name);
    } else {
      this.workerCheckedMap[worker.name] = true;
      this.form.digitalWorkers = [
        ...this.form.digitalWorkers,
        {
          name: worker.name,
          agentUrl: worker.agentUrl || '',
          description: worker.description || '',
          displayName: worker.displayName,
        },
      ];
    }
    this.selectedWorkerCount = this.form.digitalWorkers.length;
  }

  toggleGroupOption(group: DwWorkerGroup, event: Event): void {
    event.stopPropagation();
    const teamId = group.teamId;
    if (!teamId) return;
    if (this.groupCheckedMap[teamId]) {
      delete this.groupCheckedMap[teamId];
      this.form.expertTeams = this.form.expertTeams.filter((id) => id !== teamId);
    } else {
      this.groupCheckedMap[teamId] = true;
      this.form.expertTeams = [...this.form.expertTeams, teamId];
    }
    this.selectedGroupCount = this.form.expertTeams.length;
  }

  toggleWeekday(value: number): void {
    if (this.weekdayCheckedMap[value]) {
      delete this.weekdayCheckedMap[value];
      this.form.weekdays = this.form.weekdays.filter((d) => d !== value);
    } else {
      this.weekdayCheckedMap[value] = true;
      this.form.weekdays = [...this.form.weekdays, value].sort((a, b) => a - b);
    }
  }

  // ── Version day triggers ──────────────────────────────────────
  addVersionDayTrigger(): void {
    if (this.form.versionDayTriggers.length >= 5) return;
    const defaultTime = new Date();
    defaultTime.setHours(9, 0, 0, 0);
    this.form.versionDayTriggers = [
      ...this.form.versionDayTriggers,
      { id: this.versionDayTriggerNextId++, direction: 'before', days: 1, time: defaultTime },
    ];
    this.refreshVersionDayPreview();
  }

  removeVersionDayTrigger(id: number): void {
    this.form.versionDayTriggers = this.form.versionDayTriggers.filter((t) => t.id !== id);
    this.refreshVersionDayPreview();
  }

  onVersionDayTriggerDirectionChange(trigger: VersionDayTrigger): void {
    if (trigger.direction === 'on') {
      trigger.days = 0;
    }
    this.refreshVersionDayPreview();
  }

  trackByVersionDayTriggerId(_i: number, item: VersionDayTrigger): number {
    return item.id;
  }

  /** 点击外层容器时程序化打开原生 time picker（原生触发图标已被 CSS 隐藏） */
  openTimePicker(event: Event): void {
    const container = event.currentTarget as HTMLElement;
    const input = container.querySelector('input[type="time"]') as HTMLInputElement | null;
    if (input && typeof input.showPicker === 'function') {
      input.showPicker();
    }
  }

  // ── Search ────────────────────────────────────────────────────

  onSkillSearch(term: string): void {
    this.skillSearch = term;
    const t = term.toLowerCase();
    this.filteredSkills = t
      ? this.skillOptions.filter((s) => (s.displayName || s.skillName || '').toLowerCase().includes(t))
      : [...this.skillOptions];
  }

  onDocsetSearch(term: string): void {
    this.docsetSearch = term;
    const t = term.toLowerCase();
    this.filteredDocsets = t ? this.docsetOptions.filter((d) => d.name.toLowerCase().includes(t)) : [...this.docsetOptions];
  }

  onWorkerSearch(term: string): void {
    this.workerSearch = term;
    const t = term.toLowerCase();
    this.filteredWorkers = t
      ? this.workerOptions.filter((w) => (w.displayName || w.name).toLowerCase().includes(t))
      : [...this.workerOptions];
  }

  onGroupSearch(term: string): void {
    this.groupSearch = term;
    const t = term.toLowerCase();
    this.filteredGroups = t
      ? this.groupOptions.filter(
          (g) => (g.title || '').toLowerCase().includes(t) || (g.description || '').toLowerCase().includes(t),
        )
      : [...this.groupOptions];
  }

  // ── Save ──────────────────────────────────────────────────────

  save(): void {
    if (!this.form.name.trim()) {
      this.message.warning('请输入任务名称');
      return;
    }
    if (!this.form.prompt.trim()) {
      this.message.warning('请输入提示词');
      return;
    }

    const nc = this.form.notifyConfig;
    if (nc?.notifyMode === 'custom' && !nc.onStart && !nc.onSuccess && !nc.onFailure && !nc.onTimeout && !nc.onHitl) {
      this.message.warning('请至少选择一个触发事件');
      return;
    }
    if (nc?.notifyMode === 'custom' && !nc.targets?.length) {
      this.message.warning('通知目标不能为空，请至少添加一个目标');
      return;
    }

    if (this.form.frequencyType === 'version_day') {
      if (!this.form.versionDayFieldId) {
        this.message.warning('请选择版本日字段');
        return;
      }
      if (this.form.versionDayTriggers.length === 0) {
        this.message.warning('请至少配置一个触发时间');
        return;
      }
    }

    const payload: TaskFormPayload = {
      name: this.form.name.trim(),
      prompt: this.form.prompt.trim(),
      frequencyType: this.form.frequencyType,
      groupName: this.groupName,
      skills: this.form.skills,
      docsets: this.form.docsets,
      digitalWorkers: this.form.digitalWorkers,
      expertTeams: this.form.expertTeams,
    };

    payload.scope = this.form.scope;
    payload.notifyConfig = this.form.notifyConfig;
    payload.resultNotifyConfig = this.form.resultNotifyConfig;
    payload.disableHitl = this.form.disableHitl;
    if (this.form.model) payload.model = this.form.model;
    if (this.form.startDate) payload.startDate = this.form.startDate;
    if (this.form.endDate) payload.endDate = this.form.endDate;

    if (this.form.frequencyType === 'daily') {
      payload.execTime = this.form.execTime;
      payload.weekdays = this.form.weekdays;
    } else if (this.form.frequencyType === 'interval') {
      payload.intervalValue = this.form.intervalValue;
      payload.intervalUnit = this.form.intervalUnit;
    } else if (this.form.frequencyType === 'once') {
      payload.execTime = this.form.execTime.replace('T', ' ');
    } else if (this.form.frequencyType === 'version_day') {
      payload.vdConfig = {
        fieldKey: this.form.versionDayFieldId,
        triggers: this.form.versionDayTriggers.map((t) => ({
          offsetDirection: t.direction,
          offsetDays: t.days,
          runTime: t.time ? `${String(t.time.getHours()).padStart(2, '0')}:${String(t.time.getMinutes()).padStart(2, '0')}` : '09:00',
        })),
      };
    }

    this.saving = true;
    const req$ = this.task ? this.taskService.updateTask(this.task.id, payload) : this.taskService.createTask(payload);

    req$.pipe(takeUntil(this.destroy$)).subscribe({
      next: () => {
        this.message.success(this.task ? '任务已更新' : '任务已创建');
        this.saving = false;
        this.saved.emit();
      },
      error: () => {
        this.message.error('保存失败，请重试');
        this.saving = false;
        this.cdr.markForCheck();
      },
    });
  }

  // ── Date range ───────────────────────────────────────────────

  onDateRangeChange(range: Array<Date | null> | null): void {
    this.dateRange = range as [Date | null, Date | null] | null;
    if (!range || !range[0]) {
      this.form.startDate = '';
      this.form.endDate = '';
      return;
    }
    this.form.startDate = this.formatDate(range[0]);
    this.form.endDate = range[1] ? this.formatDate(range[1]) : '';
  }

  /** yyyy-MM-dd → Date，按本地时区解析，避免 UTC 偏移导致日期错位 */
  private parseDate(value: string): Date | null {
    if (!value) return null;
    const parts = value.split('-');
    if (parts.length !== 3) return null;
    const y = Number(parts[0]);
    const m = Number(parts[1]);
    const d = Number(parts[2]);
    if (!y || !m || !d) return null;
    const date = new Date(y, m - 1, d);
    return Number.isNaN(date.getTime()) ? null : date;
  }

  /** Date → yyyy-MM-dd，使用本地 getter，避免 toISOString 的 UTC 错位 */
  private formatDate(date: Date): string {
    const y = date.getFullYear();
    const m = String(date.getMonth() + 1).padStart(2, '0');
    const d = String(date.getDate()).padStart(2, '0');
    return `${y}-${m}-${d}`;
  }

  // ── Track fns ─────────────────────────────────────────────────

  trackBySkillId(_i: number, item: EnabledSkill): string {
    return item.skillId;
  }

  trackByDocsetId(_i: number, item: KbDocset): string {
    return item.docsetId || (item as any).docset_id || (item as any).code;
  }

  trackByWorkerId(_i: number, item: DigitalWorker): number {
    return item.id;
  }

  trackByTeamId(_i: number, item: DwWorkerGroup): string {
    return item.teamId;
  }

  // ── Version day preview ───────────────────────────────────────

  versionDayPreviewDate = '';
  versionDayPreviewLines: { label: string; datetime: string; isPast: boolean }[] = [];
  get versionDayHasAnyPast(): boolean {
    return this.versionDayPreviewLines.some((l) => l.isPast);
  }

  refreshVersionDayPreview(): void {
    const selectedField = this.versionDateFields.find((f) => f.fieldKey === this.form.versionDayFieldId);
    const effectiveDateStr = selectedField?.value ?? null;
    const baseDate = effectiveDateStr ? new Date(effectiveDateStr) : new Date();

    this.versionDayPreviewDate = effectiveDateStr
      ?? `${baseDate.getFullYear()}-${String(baseDate.getMonth() + 1).padStart(2, '0')}-${String(baseDate.getDate()).padStart(2, '0')}`;

    this.versionDayPreviewLines = this.form.versionDayTriggers.map((t) => {
      const base = new Date(baseDate);
      if (t.direction === 'before') base.setDate(base.getDate() - t.days);
      else if (t.direction === 'after') base.setDate(base.getDate() + t.days);
      const hh = t.time ? String(t.time.getHours()).padStart(2, '0') : '09';
      const mm = t.time ? String(t.time.getMinutes()).padStart(2, '0') : '00';
      const yy = base.getFullYear();
      const mo = String(base.getMonth() + 1).padStart(2, '0');
      const dd = String(base.getDate()).padStart(2, '0');
      const dirLabel =
        t.direction === 'on' ? '版本日当天' : t.direction === 'before' ? `版本日前 ${t.days} 天` : `版本日后 ${t.days} 天`;
      const datetimeStr = `${yy}-${mo}-${dd} ${hh}:${mm}`;
      const isPast = new Date(`${yy}-${mo}-${dd}T${hh}:${mm}:00`) < new Date();
      return { label: `• ${dirLabel}`, datetime: datetimeStr, isPast };
    });
  }

  onVersionDayFieldChange(fieldId: string): void {
    if (fieldId) {
      const defaultTime = new Date();
      defaultTime.setHours(9, 0, 0, 0);
      if (this.form.versionDayTriggers.length === 0) {
        this.form.versionDayTriggers = [
          { id: this.versionDayTriggerNextId++, direction: 'before', days: 3, time: defaultTime },
        ];
      } else {
        this.form.versionDayTriggers = [
          { id: this.versionDayTriggerNextId++, direction: 'before', days: 3, time: defaultTime },
        ];
      }
    } else {
      this.form.versionDayTriggers = [];
    }
    this.refreshVersionDayPreview();
  }

  /** 版本日频率不可用时回落为「每天」，避免隐藏的 Tab 与表单值不一致 */
  private normalizeFrequencyType(type: string | null | undefined): FrequencyType {
    const value = (type as FrequencyType) || 'daily';
    if (value === 'version_day' && !this.canUseVersionDay) {
      return 'daily';
    }
    return value;
  }

  private getEmptyForm(): TaskForm {
    const defaultTime = new Date();
    defaultTime.setHours(9, 0, 0, 0);
    return {
      name: '',
      prompt: '',
      model: '',
      skills: [],
      docsets: [],
      digitalWorkers: [],
      expertTeams: [],
      frequencyType: 'daily',
      execTime: '08:30',
      intervalValue: 30,
      intervalUnit: 'minutes',
      weekdays: [1, 2, 3, 4, 5],
      startDate: '',
      endDate: '',
      scope: 'private',
      notifyConfig: { notifyMode: 'follow_global' },
      resultNotifyConfig: { enabled: false, robot: '', targets: [], atAll: false, atUids: [] },
      disableHitl: false,
      versionDayFieldId: '',
      versionDayTriggers: [],
    };
  }
}
