import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  EventEmitter,
  Input,
  OnChanges,
  OnDestroy,
  OnInit,
  Output,
  SimpleChanges,
  signal,
  computed,
} from '@angular/core';
import { Subject } from 'rxjs';
import { finalize, takeUntil } from 'rxjs/operators';
import { UserSearchItem } from '../../../services/core/user.service';
import { NotifyConfigService } from '../../../services/settings/notify-config.service';
import { canOpenImClient, getImProductName } from '@config/app.config.helpers';

export interface TaskNotifyTarget {
  type: 'task_creator' | 'related_person' | 'im_user' | 'im_group' | 'webhook';
  label: string;
}

export interface TaskNotifyConfig {
  enabled: boolean;
  mode: 'follow_global' | 'custom';
  events: string[];
  targets: TaskNotifyTarget[];
}

export interface TaskNotifyGlobalPreview {
  enabled: boolean;
  events: string[];
  targets: { type: string; label: string }[];
}

export interface NotifyApiTarget {
  targetType: 'task_creator' | 'related_person' | 'im_user' | 'im_group' | 'webhook';
  targetId?: string;
  displayName: string;
}

export interface NotifyApiConfig {
  enabled?: boolean;
  notifyMode?: 'off' | 'follow_global' | 'custom';
  onStart?: boolean;
  onSuccess?: boolean;
  onFailure?: boolean;
  onTimeout?: boolean;
  onHitl?: boolean;
  targets?: NotifyApiTarget[];
  timeoutMinutes?: number | null;
}

type NotifyEventKey = keyof Pick<NotifyApiConfig, 'onStart' | 'onSuccess' | 'onFailure' | 'onTimeout' | 'onHitl'>;

const NOTIFY_KEY_TO_EVENT: Record<NotifyEventKey, string> = {
  onStart: '任务开始',
  onSuccess: '任务成功',
  onFailure: '任务失败',
  onTimeout: '任务超时',
  onHitl: '待人工介入',
};

const NOTIFY_EVENT_TO_KEY: Record<string, NotifyEventKey> = {
  '任务开始': 'onStart',
  '任务成功': 'onSuccess',
  '任务失败': 'onFailure',
  '任务超时': 'onTimeout',
  '待人工介入': 'onHitl',
};

/** 固定角色目标：默认补齐、置前，可移除 */
type FixedTargetType = 'task_creator' | 'related_person';
const FIXED_TARGET_ORDER: readonly FixedTargetType[] = ['task_creator', 'related_person'];
const FIXED_TARGET_LABELS: Record<FixedTargetType, string> = {
  task_creator: '任务发起人',
  related_person: '任务关联人',
};

@Component({
  selector: 'app-task-notify-config',
  templateUrl: './task-notify-config.component.html',
  styleUrls: ['./task-notify-config.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class TaskNotifyConfigComponent implements OnInit, OnChanges, OnDestroy {
  private readonly destroy$ = new Subject<void>();

  @Input() label = '消息提醒';
  @Input() showModeSelector = false;
  @Input() groupName = '';
  globalPreview: TaskNotifyGlobalPreview = {
    enabled: false,
    events: [],
    targets: [],
  };
  @Input() value: NotifyApiConfig = {
    enabled: true,
    onStart: false,
    onSuccess: false,
    onFailure: true,
    onTimeout: true,
    onHitl: false,
    targets: [
      { targetType: 'task_creator', displayName: '任务发起人' },
      { targetType: 'related_person', displayName: '任务关联人' },
    ],
  };
  @Output() valueChange = new EventEmitter<NotifyApiConfig>();

  readonly NOTIFY_EVENTS = ['任务开始', '任务成功', '任务失败', '任务超时', '待人工介入'] as const;
  /** IM 个人/群通知入口是否展示（随 urls.im.openClient 配置） */
  readonly canNotifyIm = canOpenImClient();
  readonly imName = getImProductName();

  readonly enabled = signal(true);
  readonly mode = signal<'follow_global' | 'custom'>('custom');
  readonly events = signal<string[]>(['任务失败', '任务超时']);
  readonly targets = signal<TaskNotifyTarget[]>([
    { type: 'task_creator', label: '任务发起人' },
    { type: 'related_person', label: '任务关联人' },
  ]);
  /** 允许删空，由父级保存时拦截 */
  readonly targetEmpty = computed(() => this.targets().length === 0);
  readonly addMenuOpen = signal(false);
  readonly addType = signal<'im_user' | 'im_group' | 'webhook' | null>(null);
  readonly addError = signal('');
  readonly globalLoading = signal(false);
  timeoutMinutes: number | null = null;
  private globalConfig: NotifyApiConfig | null = null;

  /** 普通属性：表单输入，频繁变更但不驱动视图计算 */
  addValue = '';

  userSearchSelectedUsernames: string[] = [];

  get subLabel(): string {
    if (!this.enabled()) return '已关闭';
    if (!this.showModeSelector) return '已开启';
    return this.mode() === 'follow_global' ? '已开启 · 跟随全局配置' : '已开启 · 自定义配置';
  }

  get showCreatorMenuItem(): boolean {
    return !this.targets().some((t) => t.type === 'task_creator');
  }

  get showRelatedPersonMenuItem(): boolean {
    return !this.targets().some((t) => t.type === 'related_person');
  }

  constructor(
    private readonly cdr: ChangeDetectorRef,
    private readonly notifyConfigService: NotifyConfigService,
  ) { }

  ngOnInit(): void {
    // this.value?.notifyMode === 'follow_global' 为新建场景。
    const isStub = this.value?.notifyMode === 'follow_global' && !this.value?.targets?.length;
    const needsGlobal = this.showModeSelector && !!this.groupName;

    if (needsGlobal) {
      this.globalLoading.set(true);
      this.notifyConfigService.getGlobal(this.groupName)
        .pipe(takeUntil(this.destroy$), finalize(() => this.globalLoading.set(false)))
        .subscribe({
          next: (global) => {
            // 填充全局预览
            this.globalPreview = this.buildGlobalPreview(global);
            this.timeoutMinutes = global.timeoutMinutes ?? null;
            this.globalConfig = global;
            // stub 时同时回填表单
            if (isStub) {
              this.applyConfig({ ...global, notifyMode: 'follow_global' });
            } else {
              this.applyConfig(this.value);
            }
          },
          error: () => this.applyConfig(this.value),
        });
    } else {
      this.syncFromValue(this.value);
    }
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['value'] && !changes['value'].firstChange) {
      this.syncFromValue(changes['value'].currentValue);
    }
  }

  private syncFromValue(v: NotifyApiConfig): void {
    if (!v) return;
    const isStub = v.notifyMode === 'follow_global' && !v.targets?.length;
    if (isStub && this.showModeSelector && this.groupName) {
      // 优先使用 ngOnInit 已缓存的全局配置，避免重复请求
      if (this.globalConfig) {
        this.applyConfig({ ...this.globalConfig, notifyMode: 'follow_global' });
        return;
      }
      this.globalLoading.set(true);
      this.notifyConfigService.getGlobal(this.groupName)
        .pipe(takeUntil(this.destroy$), finalize(() => this.globalLoading.set(false)))
        .subscribe({
          next: (global) => {
            this.globalPreview = this.buildGlobalPreview(global);
            this.globalConfig = global;
            this.applyConfig({ ...global, notifyMode: 'follow_global' });
          },
          error: () => this.applyConfig(v),
        });
      return;
    }
    this.applyConfig(v);
  }

  private buildGlobalPreview(global: NotifyApiConfig): TaskNotifyGlobalPreview {
    const events = (Object.keys(NOTIFY_KEY_TO_EVENT) as NotifyEventKey[])
      .filter((k) => (global as Record<string, unknown>)[k] === true)
      .map((k) => NOTIFY_KEY_TO_EVENT[k]);
    return {
      enabled: global.enabled ?? false,
      events,
      targets: (global.targets ?? []).map((t) => ({
        type: t.targetType,
        label: t.displayName || t.targetId || t.targetType,
      })),
    };
  }

  private applyConfig(v: NotifyApiConfig): void {
    const internal = this.fromApi(v);
    this.enabled.set(internal.enabled);
    const resolvedMode = v.notifyMode
      ? internal.mode
      : (this.showModeSelector ? 'follow_global' : 'custom');
    this.mode.set(this.showModeSelector ? resolvedMode : 'custom');
    this.events.set([...internal.events]);
    this.targets.set(internal.targets.map((t) => ({ ...t })));
    this.userSearchSelectedUsernames = internal.targets
      .filter((target) => target.type === 'im_user')
      .map((target) => target.label);
    this.timeoutMinutes = v.timeoutMinutes !== undefined
      ? v.timeoutMinutes
      : (this.globalConfig?.timeoutMinutes ?? null);
    this.cdr.markForCheck();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  setEnabled(val: boolean): void {
    this.enabled.set(val);
    this.emitChange();
  }

  setMode(val: 'follow_global' | 'custom'): void {
    this.mode.set(val);
    // 当切换到自定义模式时候，如果events为空，则需要用全局配置填充
    if (val === 'custom' && !this.events().length) {
      const src = this.globalConfig;
      if (src) {
        this.applyConfig({ ...src, notifyMode: 'custom' });
      } else {
        this.targets.set([
          { type: 'task_creator', label: '任务发起人' },
          { type: 'related_person', label: '任务关联人' },
        ]);
      }
    }

    if (val === 'follow_global') {
      this.timeoutMinutes = this.globalConfig?.timeoutMinutes ?? null;
    }
    this.emitChange();
  }

  toggleEvent(ev: string): void {
    const current = this.events();
    if (current.includes(ev)) {
      this.events.set(current.filter((e) => e !== ev));
    } else {
      this.events.set([...current, ev]);
    }
    this.emitChange();
  }

  openAddMenu(): void {
    const next = !this.addMenuOpen();
    this.addMenuOpen.set(next);
    if (!next) this.resetAdd();
  }

  selectAddType(type: 'im_user' | 'im_group' | 'webhook'): void {
    this.addType.set(type);
    this.addMenuOpen.set(false);
    this.addValue = '';
    this.addError.set('');
  }

  addCreatorTarget(): void {
    this.addMenuOpen.set(false);
    this.resetAdd();
    if (!this.showCreatorMenuItem) return;
    this.targets.set([...this.targets(), { type: 'task_creator', label: FIXED_TARGET_LABELS.task_creator }]);
    this.emitChange();
  }

  addRelatedPersonTarget(): void {
    this.addMenuOpen.set(false);
    this.resetAdd();
    if (!this.showRelatedPersonMenuItem) return;
    this.targets.set([...this.targets(), { type: 'related_person', label: FIXED_TARGET_LABELS.related_person }]);
    this.emitChange();
  }

  confirmAdd(): void {
    const val = this.addValue.trim();
    const type = this.addType();
    if (!val || !type) return;
    const error = this.validateAddValue(type, val);
    if (error) {
      this.addError.set(error);
      return;
    }
    this.targets.set([
      ...this.targets(),
      { type, label: `${val}` },
    ]);
    this.addType.set(null);
    this.addValue = '';
    this.addError.set('');
    this.emitChange();
  }

  cancelAdd(): void {
    this.resetAdd();
  }

  addUserTarget(user: UserSearchItem): void {
    const label = user.email ?? user.username;
    if (this.targets().some((target) => target.type === 'im_user' && target.label === label)) {
      return;
    }
    this.targets.set([...this.targets(), { type: 'im_user', label }]);
    this.userSearchSelectedUsernames = [...this.userSearchSelectedUsernames, user.username];
    this.emitChange();
  }

  onTimeoutChange(): void {
    this.emitChange();
  }

  onAddValueChange(): void {
    if (this.addError()) {
      this.addError.set('');
    }
  }

  private validateAddValue(type: 'im_user' | 'im_group' | 'webhook', val: string): string {
    if (type === 'im_user') {
      const emailRe = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
      return emailRe.test(val) ? '' : '请输入有效的邮箱地址';
    }
    if (type === 'im_group') {
      return /^\d+$/.test(val) ? '' : `${this.imName}群号只能包含数字`;
    }
    // webhook
    try {
      const url = new URL(val);
      return (url.protocol === 'http:' || url.protocol === 'https:') ? '' : '请输入有效的 HTTP/HTTPS 网址';
    } catch {
      return '请输入有效的 Webhook 网址';
    }
  }

  private resetAdd(): void {
    this.addType.set(null);
    this.addValue = '';
    this.addError.set('');
  }

  removeTarget(index: number): void {
    this.targets.set(this.targets().filter((_, i) => i !== index));
    this.emitChange();
  }

  private emitChange(): void {
    const api = this.toApi({
      enabled: this.enabled(),
      mode: this.mode(),
      events: this.events(),
      targets: this.targets(),
    });
    api.timeoutMinutes = this.timeoutMinutes;
    api.notifyMode = !this.enabled() ? 'off'
      : this.mode() === 'follow_global' ? 'follow_global'
        : 'custom';
    this.valueChange.emit(api);
  }

  private fromApi(api: NotifyApiConfig): TaskNotifyConfig {
    let enabled: boolean;
    let mode: 'follow_global' | 'custom';
    if (api.notifyMode === 'off') {
      enabled = false;
      mode = 'follow_global';
    } else if (api.notifyMode === 'follow_global') {
      enabled = true;
      mode = 'follow_global';
    } else if (api.notifyMode === 'custom') {
      enabled = true;
      mode = 'custom';
    } else {
      // 兼容无 notifyMode 的旧数据
      enabled = api.enabled ?? false;
      mode = 'custom';
    }

    const events = (Object.keys(NOTIFY_KEY_TO_EVENT) as NotifyEventKey[])
      .filter((k) => api[k] === true)
      .map((k) => NOTIFY_KEY_TO_EVENT[k]);

    const apiTargets: TaskNotifyTarget[] = (api.targets ?? []).map((t) => ({
      type: t.targetType,
      label: t.displayName || t.targetId || t.targetType,
    }));

    // 固定角色（发起人 / 关联人）：后台 targets 为空数组视为初始化状态，补齐默认两项；
    // 否则按后台实际返回原样显示，不强行补全缺失项
    const fixed = apiTargets.length === 0
      ? FIXED_TARGET_ORDER.map((type) => ({ type, label: FIXED_TARGET_LABELS[type] }))
      : FIXED_TARGET_ORDER.map((type) => apiTargets.find((t) => t.type === type)).filter((t): t is TaskNotifyTarget => !!t);
    const rest = apiTargets.filter((t) => !(FIXED_TARGET_ORDER as readonly string[]).includes(t.type));
    const targets = [...fixed, ...rest];

    return { enabled, mode, events, targets };
  }

  private toApi(config: TaskNotifyConfig): NotifyApiConfig {
    const keys = new Set(config.events.map((ev) => NOTIFY_EVENT_TO_KEY[ev]).filter(Boolean));
    return {
      enabled: config.enabled,
      onStart: keys.has('onStart'),
      onSuccess: keys.has('onSuccess'),
      onFailure: keys.has('onFailure'),
      onTimeout: keys.has('onTimeout'),
      onHitl: keys.has('onHitl'),
      targets: config.targets.map((t) => {
        const base: NotifyApiTarget = { targetType: t.type, displayName: t.label };
        if (t.type !== 'task_creator' && t.type !== 'related_person') {
          base.targetId = t.label.includes(': ') ? t.label.split(': ').slice(1).join(': ') : t.label;
        }
        return base;
      }),
    };
  }

  /** 图标类型映射（模板热点消除：用方法返回，参数是稳定的类型字符串，O(1)） */
  private readonly ICON_MAP: Record<string, string> = {
    task_creator: 'user', related_person: 'team', im_user: 'user', im_group: 'message',
  };
  iconForType(type: string): string { return this.ICON_MAP[type] ?? 'link'; }

  /** placeholder 映射 */
  placeholderForType(type: 'im_user' | 'im_group' | 'webhook' | null): string {
    switch (type) {
      case 'im_group': return `请输入${this.imName}群号（仅数字）`;
      case 'im_user': return '请输入邮箱';
      default: return '请输入Webhook网址';
    }
  }
}
