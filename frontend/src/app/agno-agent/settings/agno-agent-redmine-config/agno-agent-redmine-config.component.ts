import { Component, OnDestroy, OnInit } from '@angular/core';
import { AbstractControl, FormArray, FormControl, FormGroup, ValidatorFn, Validators } from '@angular/forms';
import { Observable, Subject, Subscription, finalize, takeUntil, tap } from 'rxjs';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { RedmineConfigStateService } from '../../../services/core/redmine-config-state.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import {
  RedmineBugProject,
  RedmineConfig,
  RedmineIssueField,
  RedminePipelineProject,
  RedmineProject,
  RedmineTracker,
  UserService,
} from '../../../services/core/user.service';
import { RedmineDataField, RedmineFieldComponent } from '../redmine-field/redmine-field.component';

/** 管线的需求管理系统字段名默认值 */
const DEFAULT_PIPELINE_NAME = '管线';

type BugProjectGroup = FormGroup<{
  project: FormControl<string>;
  tracker: FormControl<string>;
  issueProject: FormControl<string>;
}>;

type PipelineProjectGroup = FormGroup<{
  project: FormControl<string>;
  pipelineName: FormControl<string>;
}>;

/** BUG 单每组的非表单状态：跟踪标签选项、默认字段加载态、该组已保存的默认字段 */
interface BugRowState {
  options: RedmineTracker[];
  trackerLoading: boolean;
  /** 进行中的跟踪标签请求；新请求发起前先取消，避免慢响应覆盖 */
  trackerSub: Subscription | null;
  fieldsLoading: boolean;
  extras: Record<string, unknown>;
  /** 该组是否已有默认字段（模板直接读，避免热点方法） */
  hasDefaults: boolean;
}

/** 需求管理系统项目名候选所服务的三类输入框 */
type ProjectOptionKind = 'board' | 'project' | 'pipeline';

/** 保存 / 更新共用的载荷 */
interface RedmineConfigPayload {
  host: string;
  project: string;
  tracker: string;
  extras: Record<string, unknown>;
  bugProjects: RedmineBugProject[];
  pipelineProjects: RedminePipelineProject[];
}

/** 找出项目名称（trim 后）重复的行下标；重复的所有行都会被标记 */
function findDuplicateProjectIndexes(rows: ReadonlyArray<{ project?: string | null }>): Set<number> {
  const firstSeen = new Map<string, number>();
  const duplicated = new Set<number>();
  rows.forEach((row, index) => {
    const key = (row.project ?? '').trim();
    if (!key) return;
    const first = firstSeen.get(key);
    if (first === undefined) {
      firstSeen.set(key, index);
    } else {
      duplicated.add(first);
      duplicated.add(index);
    }
  });
  return duplicated;
}

function uniqueByProject(errorKey: string): ValidatorFn {
  return (control: AbstractControl) =>
    findDuplicateProjectIndexes(control.value ?? []).size > 0 ? { [errorKey]: true } : null;
}

const uniquePipelineProjects = uniqueByProject('duplicateProject');

@Component({
  selector: 'app-agno-agent-redmine-config',
  templateUrl: './agno-agent-redmine-config.component.html',
  styleUrls: ['./agno-agent-redmine-config.component.less'],
})
export class AgnoAgentRedmineConfigComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();
  private redmineSub: Subscription | null = null;
  private projectOptionsSub: Subscription | null = null;

  /** 当前组已保存的需求管理系统配置（根路由 GlobalState 快照） */
  redmineConfig: RedmineConfig | null = null;
  loading = false;
  saving = false;

  /** 需求管理系统项目候选（GET /api/redmine/projects，展示与取值均为 name） */
  projectOptions: RedmineProject[] = [];

  /**
   * 各输入框每行的候选（随输入实时过滤）：
   * board / project 与 bugProjects 下标对齐，pipeline 与 pipelineProjects 下标对齐
   */
  optionRows: Record<ProjectOptionKind, string[][]> = { board: [[]], project: [[]], pipeline: [[]] };

  form = new FormGroup({
    host: new FormControl('', { nonNullable: true, validators: [Validators.required] }),
    bugProjects: new FormArray<BugProjectGroup>([this.createBugProjectGroup()]),
    pipelineProjects: new FormArray<PipelineProjectGroup>([this.createPipelineProjectGroup()], {
      validators: [uniquePipelineProjects],
    }),
  });

  readonly bugProjects = this.form.controls.bugProjects;
  readonly pipelineProjects = this.form.controls.pipelineProjects;

  /** BUG 单每组非表单状态，与 bugProjects 下标一一对应 */
  bugRowStates: BugRowState[] = [this.createBugRowState()];

  /** 跟踪标签选项缓存：host::project::group 组合不重复请求 */
  private trackerCache = new Map<string, RedmineTracker[]>();

  /** 项目名称重复的行下标（由 valueChanges 预计算，模板只做 O(1) 的 Set.has） */
  duplicateProjectRows = new Set<number>();

  constructor(
    private message: NzMessageService,
    private modal: NzModalService,
    private userService: UserService,
    private userRole: UserRoleService,
    private redmineConfigState: RedmineConfigStateService,
  ) { }

  ngOnInit(): void {
    this.form.valueChanges.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.syncDuplicates();
    });
    this.redmineSub = this.redmineConfigState.subscribe((config) => {
      // 保存后的快照刷新 id 不变：表单已是最新值，跳过重建避免丢失行内状态
      const unchanged = !!config && config.id === this.redmineConfig?.id;
      this.redmineConfig = config;
      if (unchanged) return;
      this.applyConfigToForm(config);
    });
    this.redmineConfigState.loading$
      .pipe(takeUntil(this.destroy$))
      .subscribe((loading) => {
        this.loading = loading;
      });
  }

  ngOnDestroy(): void {
    this.redmineSub?.unsubscribe();
    this.projectOptionsSub?.unsubscribe();
    this.bugRowStates.forEach((state) => state.trackerSub?.unsubscribe());
    this.destroy$.next();
    this.destroy$.complete();
  }

  /** 任一组已配默认字段即展示「含默认字段」徽标 */
  get defaultsConfigured(): boolean {
    return this.bugRowStates.some((state) => state.hasDefaults);
  }

  get configSaved(): boolean {
    return !!this.redmineConfig;
  }

  private get groupName(): string {
    return this.userRole.selectTeam || '';
  }

  /** 未选项目组时提示并返回 false */
  private ensureGroup(): boolean {
    if (this.groupName) return true;
    this.message.warning('请先选择项目组');
    return false;
  }

  private createBugProjectGroup(value?: Partial<RedmineBugProject>): BugProjectGroup {
    return new FormGroup({
      project: new FormControl(value?.project ?? '', { nonNullable: true, validators: [Validators.required] }),
      tracker: new FormControl(value?.tracker ?? '', { nonNullable: true, validators: [Validators.required] }),
      issueProject: new FormControl(value?.issueProject ?? '', { nonNullable: true }),
    });
  }

  private createBugRowState(extras: Record<string, unknown> = {}): BugRowState {
    return {
      options: [],
      trackerLoading: false,
      trackerSub: null,
      fieldsLoading: false,
      extras,
      hasDefaults: Object.keys(extras).length > 0,
    };
  }

  private createPipelineProjectGroup(value?: Partial<RedminePipelineProject>): PipelineProjectGroup {
    return new FormGroup({
      project: new FormControl(value?.project ?? '', { nonNullable: true, validators: [Validators.required] }),
      pipelineName: new FormControl(value?.pipelineName ?? DEFAULT_PIPELINE_NAME, {
        nonNullable: true,
        validators: [Validators.required],
      }),
    });
  }

  /** 输入时按关键字过滤该行候选（不选也可自由输入） */
  onOptionInput(kind: ProjectOptionKind, index: number, keyword: string): void {
    this.optionRows[kind][index] = this.filterProjectNames(keyword);
  }

  private filterProjectNames(keyword: string): string[] {
    const key = keyword.trim().toLowerCase();
    const names = this.projectOptions.map((item) => item.name);
    return key ? names.filter((name) => name.toLowerCase().includes(key)) : names;
  }

  /** 行数变化 / 候选刷新后，按各行当前值重算候选 */
  private syncOptionRows(): void {
    const bugs = this.bugProjects.controls;
    this.optionRows = {
      board: bugs.map((row) => this.filterProjectNames(row.controls.issueProject.value)),
      project: bugs.map((row) => this.filterProjectNames(row.controls.project.value)),
      pipeline: this.pipelineProjects.controls.map((row) => this.filterProjectNames(row.controls.project.value)),
    };
  }

  addBugProject(): void {
    this.bugProjects.push(this.createBugProjectGroup());
    this.bugRowStates = [...this.bugRowStates, this.createBugRowState()];
    this.syncOptionRows();
  }

  /** 至少保留一组 */
  removeBugProject(index: number): void {
    if (this.bugProjects.length <= 1) return;
    this.bugRowStates[index]?.trackerSub?.unsubscribe();
    this.bugProjects.removeAt(index);
    this.bugRowStates = this.bugRowStates.filter((_, i) => i !== index);
    this.syncOptionRows();
    this.bugProjects.markAsDirty();
  }

  addPipelineProject(): void {
    this.pipelineProjects.push(this.createPipelineProjectGroup());
    this.syncOptionRows();
  }

  removePipelineProject(index: number): void {
    if (this.pipelineProjects.length <= 1) return;
    this.pipelineProjects.removeAt(index);
    this.syncOptionRows();
    this.pipelineProjects.markAsDirty();
  }

  private syncDuplicates(): void {
    this.duplicateProjectRows = findDuplicateProjectIndexes(this.pipelineProjects.getRawValue());
  }

  /** 递归标记 dirty 以展示校验态（FormArray / FormGroup 的 markAsDirty 不会下传到子控件） */
  private markFormDirty(): void {
    const mark = (control: AbstractControl): void => {
      if (control instanceof FormGroup) {
        Object.values(control.controls).forEach(mark);
      } else if (control instanceof FormArray) {
        control.controls.forEach(mark);
      }
      control.markAsDirty();
      control.updateValueAndValidity();
    };
    mark(this.form);
  }

  /** 保存 / 更新共用的基础载荷；bugProjects / pipelineProjects 以数组下发 */
  private buildBasePayload(): RedmineConfigPayload {
    const { host, bugProjects, pipelineProjects } = this.form.getRawValue();
    const bugs: RedmineBugProject[] = bugProjects.map((row, index) => {
      const extras: Record<string, unknown> = this.bugRowStates[index]?.extras ?? {};
      return {
        project: row.project.trim(),
        tracker: row.tracker.trim(),
        issueProject: row.issueProject.trim(),
        extras,
      };
    });
    const first = bugs[0];
    const firstExtras: Record<string, unknown> = first?.extras ?? {};
    return {
      host: host.trim(),
      // 兼容旧字段：顶层取第一组
      project: first?.project ?? '',
      tracker: first?.tracker ?? '',
      extras: firstExtras,
      bugProjects: bugs,
      pipelineProjects: pipelineProjects.map((row) => ({
        project: row.project.trim(),
        pipelineName: row.pipelineName.trim(),
      })),
    };
  }

  /** 创建 / 更新共用：有配置 id 走 PATCH，否则 POST；成功后回写本地配置并刷新全局快照 */
  private submitConfig(payload: RedmineConfigPayload): Observable<RedmineConfig> {
    const request$ = this.redmineConfig
      ? this.userService.patchRedmineConfig(this.redmineConfig.id, this.groupName, payload)
      : this.userService.createRedmineConfig({ ...payload, groupName: this.groupName });
    return request$.pipe(
      takeUntil(this.destroy$),
      tap((res) => {
        this.redmineConfig = res ?? this.redmineConfig;
        this.refreshGlobalConfig();
      }),
    );
  }

  private resolveSaveError(err: any, fallback: string): string {
    if (err?.status === 403) return '没有权限修改Redmine配置';
    const msg = err?.error?.msg || err?.error?.detail || fallback;
    return typeof msg === 'string' ? msg : fallback;
  }

  /** 保存后刷新全局快照（供系统管理 / 后续提单共用） */
  private refreshGlobalConfig(): void {
    this.redmineConfigState.reload(this.groupName).pipe(takeUntil(this.destroy$)).subscribe();
  }

  private applyConfigToForm(config: RedmineConfig | null): void {
    this.form.reset({ host: config?.host ?? '' });

    this.trackerCache.clear();
    this.bugRowStates.forEach((state) => state.trackerSub?.unsubscribe());
    const savedBugs = this.resolveSavedBugProjects(config);
    this.bugProjects.clear();
    this.bugRowStates = [];
    savedBugs.forEach((item) => {
      this.bugProjects.push(this.createBugProjectGroup(item));
      this.bugRowStates.push(this.createBugRowState(item.extras));
    });
    // 已保存项目名直接补拉跟踪标签，避免下拉空白
    savedBugs.forEach((item, index) => {
      if (item.project) this.fetchTrackersFor(index, false);
    });

    this.pipelineProjects.clear();
    const saved = config?.pipelineProjects ?? [];
    (saved.length ? saved : [{}]).forEach((item) => {
      this.pipelineProjects.push(this.createPipelineProjectGroup(item));
    });
    this.syncDuplicates();
    this.syncOptionRows();
    this.fetchProjectOptions();
  }

  /** 后端可能还没返回 bug_projects：回退到旧的单组 project / tracker / extras */
  private resolveSavedBugProjects(config: RedmineConfig | null): Array<Partial<RedmineBugProject>> {
    if (config?.bugProjects?.length) return config.bugProjects;
    if (config?.project) {
      return [
        {
          project: config.project,
          tracker: config.tracker ?? '',
          issueProject: '',
          extras: this.extractDefaultsFromExtras(config.extras),
        },
      ];
    }
    return [{}];
  }

  /** 域名改动影响所有组的跟踪标签候选与需求管理系统项目候选 */
  onHostBlur(): void {
    this.bugProjects.controls.forEach((_, index) => this.fetchTrackersFor(index, true));
    this.fetchProjectOptions();
  }

  /** 域名 / BUG 单项目名称任一输入框失焦后触发 */
  onBugProjectBlur(index: number): void {
    this.fetchTrackersFor(index, true);
  }

  /** 拉取某组跟踪标签选项；host / project 缺一不请求；同一组合命中缓存；新请求会取消该行未完成的旧请求 */
  private fetchTrackersFor(index: number, clearInvalidSelection: boolean): void {
    const row = this.bugProjects.at(index);
    const state = this.bugRowStates[index];
    if (!row || !state) return;

    state.trackerSub?.unsubscribe();
    state.trackerSub = null;
    state.trackerLoading = false;

    const host = this.form.controls.host.value.trim();
    const project = row.controls.project.value.trim();
    if (!host || !project) {
      state.options = [];
      return;
    }

    const key = `${host}::${project}::${this.groupName}`;
    const cached = this.trackerCache.get(key);
    if (cached) {
      state.options = cached;
      if (clearInvalidSelection) this.clearInvalidTracker(row, cached);
      return;
    }

    state.trackerLoading = true;
    state.trackerSub = this.userService
      .getRedmineTrackers({ host, project, groupName: this.groupName })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          state.trackerLoading = false;
        }),
      )
      .subscribe({
        next: (trackers) => {
          const options = this.normalizeTrackers(trackers);
          this.trackerCache.set(key, options);
          state.options = options;
          if (clearInvalidSelection) this.clearInvalidTracker(row, options);
        },
        error: () => {
          this.message.error('获取跟踪标签失败，请检查域名与项目名称是否正确');
          state.options = [];
        },
      });
  }

  /** 切换项目后已选跟踪标签不在新列表里则清空 */
  private clearInvalidTracker(row: BugProjectGroup, options: RedmineTracker[]): void {
    const current = row.controls.tracker.value;
    if (current && !options.some((item) => item.name === current)) {
      row.controls.tracker.setValue('');
    }
  }

  /** 后端直接返回 [{ id, name }] 数组；过滤缺失 id/name 的脏数据 */
  private normalizeTrackers(res: unknown): RedmineTracker[] {
    const list = Array.isArray(res) ? res : [];
    return list
      .map((raw) => {
        const item = raw as Record<string, unknown>;
        return {
          id: (item['id'] ?? '') as string | number,
          name: String(item['name'] ?? ''),
        };
      })
      .filter((t) => t.id !== '' && !!t.name);
  }

  /** 拉取需求管理系统项目候选；host / group 缺一不请求；新请求会取消未完成的旧请求 */
  private fetchProjectOptions(): void {
    this.projectOptionsSub?.unsubscribe();
    this.projectOptionsSub = null;

    const host = this.form.controls.host.value.trim();
    const group = this.groupName;
    if (!host || !group) {
      this.projectOptions = [];
      this.syncOptionRows();
      return;
    }

    this.projectOptionsSub = this.userService
      .getRedmineProjects({ host, groupName: group })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (projects) => {
          this.projectOptions = Array.isArray(projects) ? projects : [];
          this.syncOptionRows();
        },
        error: () => {
          this.projectOptions = [];
          this.syncOptionRows();
          this.message.error('获取Redmine项目列表失败，请检查Redmine域名');
        },
      });
  }

  /** extras 可能是值 map，或带 default 的字段数组 */
  private extractDefaultsFromExtras(extras: unknown): Record<string, unknown> {
    if (!extras) return {};
    if (Array.isArray(extras)) {
      const map: Record<string, unknown> = {};
      for (const item of extras) {
        const row = item as Record<string, unknown>;
        const id = String(row['id'] ?? '');
        if (id) map[id] = row['default'];
      }
      return map;
    }
    if (typeof extras === 'object') {
      const obj = extras as Record<string, unknown>;
      if (JSON.stringify(obj) === '{}') return {};
      return { ...obj };
    }
    return {};
  }

  saveConfig(): void {
    this.markFormDirty();
    if (this.form.invalid) {
      this.message.warning(
        this.pipelineProjects.hasError('duplicateProject')
          ? '需求单项目名称不可重复'
          : '请填写完整的Redmine配置信息',
      );
      return;
    }
    if (!this.ensureGroup()) return;

    const isUpdate = this.configSaved;
    this.saving = true;
    this.submitConfig(this.buildBasePayload())
      .pipe(
        finalize(() => {
          this.saving = false;
        }),
      )
      .subscribe({
        next: () => {
          this.message.success(isUpdate ? '配置已更新' : '配置已保存');
        },
        error: (err) => {
          this.message.error(this.resolveSaveError(err, '保存失败，请稍后重试'));
        },
      });
  }

  /** 按组填写提单默认字段 */
  openDefaultFields(index: number): void {
    const row = this.bugProjects.at(index);
    const state = this.bugRowStates[index];
    if (!row || !state) return;

    this.markFormDirty();
    if (this.form.controls.host.invalid || row.controls.project.invalid || row.controls.tracker.invalid) {
      this.message.warning('请先填写并校验Redmine域名、BUG 单项目名称与跟踪标签');
      return;
    }
    if (!this.ensureGroup()) return;
    if (state.fieldsLoading) return;

    state.fieldsLoading = true;
    this.userService
      .getRedmineIssueFields({
        host: this.form.controls.host.value.trim(),
        project: row.controls.project.value.trim(),
        tracker: row.controls.tracker.value.trim(),
        groupName: this.groupName,
      })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          state.fieldsLoading = false;
        }),
      )
      .subscribe({
        next: (res) => {
          const fields = this.normalizeIssueFields(res);
          if (!fields.length) {
            this.message.error('无字段需要填写');
            return;
          }
          const dataFields = fields.map((f) => ({
            ...f,
            default: state.extras[f.id] !== undefined ? state.extras[f.id] : f.default,
          }));
          this.openFieldsModal(dataFields, state);
        },
        error: (err) => {
          const msg = err?.error?.msg || err?.error?.detail || err?.message || '获取提单字段失败';
          this.message.error(typeof msg === 'string' ? msg : '获取提单字段失败');
        },
      });
  }

  private openFieldsModal(dataFields: RedmineDataField[], state: BugRowState): void {
    this.modal.create({
      nzTitle: '填写提单默认字段',
      nzContent: RedmineFieldComponent,
      nzData: { dataFields, type: 'config', group: this.groupName },
      nzWidth: 840,
      nzCentered: true,
      nzClassName: 'agno-redmine-fields-modal',
      nzOkText: '保存默认字段',
      nzCancelText: '取消',
      nzMaskClosable: false,
      nzOnOk: (instance: RedmineFieldComponent) => {
        const extras = { ...(instance.redmineFieldsForm?.value ?? {}) } as Record<string, unknown>;
        return this.persistDefaultFields(state, extras);
      },
    });
  }

  /** 将某组的默认字段写回对应 bug_projects 项的 extras（整份配置需校验通过，避免把其他行的未完成数据一并落库） */
  private persistDefaultFields(state: BugRowState, extras: Record<string, unknown>): Promise<boolean> {
    if (!this.ensureGroup()) return Promise.resolve(false);

    this.markFormDirty();
    if (this.form.invalid) {
      this.message.warning(
        this.pipelineProjects.hasError('duplicateProject')
          ? '需求单项目名称不可重复'
          : '请先补全其他必填的Redmine配置，再保存默认字段',
      );
      return Promise.resolve(false);
    }

    const payload = this.buildBasePayload();
    const index = this.bugRowStates.indexOf(state);
    if (index >= 0 && payload.bugProjects[index]) {
      payload.bugProjects[index].extras = extras;
    }
    if (index === 0) {
      payload.extras = extras;
    }

    return new Promise((resolve) => {
      this.submitConfig(payload).subscribe({
        next: () => {
          state.extras = extras;
          state.hasDefaults = Object.keys(extras).length > 0;
          this.message.success('默认字段已保存');
          resolve(true);
        },
        error: (err) => {
          this.message.error(this.resolveSaveError(err, '保存默认字段失败'));
          resolve(false);
        },
      });
    });
  }

  private normalizeIssueFields(res: unknown): RedmineDataField[] {
    const list: unknown[] = Array.isArray(res)
      ? res
      : Array.isArray((res as { results?: unknown[] })?.results)
        ? (res as { results: unknown[] }).results
        : [];

    return list
      .map((raw) => {
        const item = raw as Record<string, unknown>;
        const optionsRaw = (item['options'] ?? null) as RedmineIssueField['options'] | null;
        return {
          id: String(item['id'] ?? ''),
          name: String(item['name'] ?? ''),
          format: String(item['format'] ?? 'text'),
          position: Number(item['position'] ?? 0),
          required: !!(item['required'] ?? false),
          multiple: !!(item['multiple'] ?? false),
          default: item['default'],
          options: Array.isArray(optionsRaw)
            ? optionsRaw.map((op) => ({
              id: (op as { id?: string | number }).id as string | number,
              name: String((op as { name?: string }).name ?? ''),
            }))
            : null,
        } as RedmineDataField;
      })
      .filter((f) => !!f.id)
      .sort((a, b) => a.position - b.position);
  }
}
