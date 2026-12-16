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
} from '@angular/core';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { UserSearchItem } from '../../../../services/core/user.service';
import { ImWorkerService } from '../../../../services/digital-worker/im-worker.service';
import { ResultNotifyApiTarget, ResultNotifyConfig } from '../../../../services/scheduled-task/scheduled-task.service';
import { getImProductName } from '@config/app.config.helpers';

interface RobotOption {
  value: string;
  label: string;
}

const MAX_TARGETS = 20;
const DEFAULT_ROBOT: RobotOption = { value: '', label: '默认（qa-agent）' };

/**
 * 任务结果推送通知配置（独立于「任务超时提醒」）：
 * enabled 开关 + 折叠展开 + 机器人下拉 + 通知目标选择 + 任务级 @配置（@所有人 / @指定人员）。
 * @ 仅对群聊目标生效；P2P 个人不带 @。
 */
@Component({
  selector: 'app-result-notify-config',
  templateUrl: './result-notify-config.component.html',
  styleUrls: ['./result-notify-config.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ResultNotifyConfigComponent implements OnInit, OnChanges, OnDestroy {
  private readonly destroy$ = new Subject<void>();

  @Input() groupName = '';
  @Input() value: ResultNotifyConfig = {
    enabled: false, robot: '', targets: [], atAll: false, atUids: [],
  };
  @Output() valueChange = new EventEmitter<ResultNotifyConfig>();

  readonly MAX_TARGETS = MAX_TARGETS;
  readonly imName = getImProductName();

  readonly enabled = signal(false);
  readonly robot = signal('');
  readonly targets = signal<ResultNotifyApiTarget[]>([]);
  readonly atAll = signal(false);
  atUids: string[] = [];
  userSearchSelectedUsernames: string[] = [];

  readonly robotOptions = signal<RobotOption[]>([DEFAULT_ROBOT]);

  // ── 添加目标 UI ──
  readonly addMenuOpen = signal(false);
  readonly addType = signal<'im_user' | 'im_group' | null>(null);
  readonly addError = signal('');
  addValue = '';

  // ── 群聊 @指定人员搜索 ──
  atSearchKeyword = '';

  get hasGroupTarget(): boolean {
    return this.targets().some((t) => t.targetType === 'im_group');
  }

  get showCreatorMenuItem(): boolean {
    return !this.targets().some((t) => t.targetType === 'task_creator');
  }

  constructor(
    private readonly cdr: ChangeDetectorRef,
    private readonly imWorkerService: ImWorkerService,
  ) {}

  ngOnInit(): void {
    this.syncFromValue(this.value);
    this.loadRobots();
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['value'] && !changes['value'].firstChange) {
      this.syncFromValue(changes['value'].currentValue);
    }
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  private syncFromValue(v: ResultNotifyConfig | undefined): void {
    const cfg = v || { enabled: false, robot: '', targets: [], atAll: false, atUids: [] };
    this.enabled.set(!!cfg.enabled);
    this.robot.set(cfg.robot || '');
    this.targets.set((cfg.targets || []).map((t) => ({ ...t })));
    this.atAll.set(!!cfg.atAll);
    this.atUids = [...(cfg.atUids || [])];
    this.userSearchSelectedUsernames = this.targets()
      .filter((target) => target.targetType === 'im_user')
      .map((target) => target.targetId || '');
    this.cdr.markForCheck();
  }

  private loadRobots(): void {
    if (!this.groupName) return;
    this.imWorkerService
      .getPublishedRobots(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe((robots) => {
        const options: RobotOption[] = [
          DEFAULT_ROBOT,
          ...(robots || []).map((r) => ({
            value: r.robotUid,
            label: r.nickname || r.workerName || r.robotUid,
          })),
        ];
        // 已保存的机器人（robot_uid）当前不可选（解绑等）时保留其展示，避免孤立选中值；
        // 不静默改写已保存值，用户重选才更新。
        const saved = this.robot();
        if (saved && !options.some((o) => o.value === saved)) {
          options.push({ value: saved, label: '（已保存机器人，当前不可用）' });
        }
        this.robotOptions.set(options);
        this.cdr.markForCheck();
      });
  }

  setEnabled(val: boolean): void {
    this.enabled.set(val);
    if (val && !this.targets().length) {
      this.targets.set([{ targetType: 'task_creator', displayName: '任务发起人' }]);
    }
    this.emitChange();
  }

  onRobotChange(val: string): void {
    this.robot.set(val || '');
    this.emitChange();
  }

  setAtAll(val: boolean): void {
    this.atAll.set(val);
    if (val) this.atUids = [];
    this.emitChange();
  }

  addAtUidFromResult(user: UserSearchItem): void {
    this.pushAtUid(user.email ?? user.username);
  }

  createAtUid(): void {
    this.pushAtUid(this.atSearchKeyword);
  }

  removeAtUid(index: number): void {
    this.atUids = this.atUids.filter((_, i) => i !== index);
    this.emitChange();
  }

  private pushAtUid(value: string): void {
    const v = (value ?? '').trim();
    if (!v || this.atUids.includes(v)) return;
    this.atUids = [...this.atUids, v];
    this.emitChange();
  }

  // ── 目标增删 ──
  openAddMenu(): void {
    const next = !this.addMenuOpen();
    this.addMenuOpen.set(next);
    if (!next) this.resetAdd();
  }

  selectAddType(type: 'im_user' | 'im_group'): void {
    this.addMenuOpen.set(false);
    this.addType.set(type);
    this.addValue = '';
    this.addError.set('');
  }

  addCreatorTarget(): void {
    this.addMenuOpen.set(false);
    if (this.targets().some((t) => t.targetType === 'task_creator')) return;
    this.targets.set([...this.targets(), { targetType: 'task_creator', displayName: '任务发起人' }]);
    this.emitChange();
  }

  confirmAdd(): void {
    const val = this.addValue.trim();
    const type = this.addType();
    if (!val || type !== 'im_group') return;
    if (!/^\d+$/.test(val)) {
      this.addError.set(`${this.imName}群号只能包含数字`);
      return;
    }
    this.targets.set([
      ...this.targets(),
      { targetType: 'im_group', targetId: val, displayName: val },
    ]);
    this.resetAdd();
    this.emitChange();
  }

  cancelAdd(): void {
    this.resetAdd();
  }

  onAddValueChange(): void {
    if (this.addError()) this.addError.set('');
  }

  addUserTarget(user: UserSearchItem): void {
    const id = user.email ?? user.username;
    if (this.targets().some((target) => target.targetType === 'im_user' && target.targetId === id)) {
      return;
    }
    const label = user.lastName || user.username;
    this.targets.set([
      ...this.targets(),
      { targetType: 'im_user', targetId: id, displayName: label },
    ]);
    this.userSearchSelectedUsernames = [...this.userSearchSelectedUsernames, user.username];
    this.emitChange();
  }

  removeTarget(index: number): void {
    // 开启回显时至少保留一个通知目标，删到最后一个不允许再删
    if (this.targets().length <= 1) return;
    this.targets.set(this.targets().filter((_, i) => i !== index));
    this.emitChange();
  }

  private resetAdd(): void {
    this.addType.set(null);
    this.addValue = '';
    this.addError.set('');
  }

  private readonly ICON_MAP: Record<string, string> = {
    task_creator: 'user', im_user: 'user', im_group: 'message',
  };
  iconForType(type: string): string { return this.ICON_MAP[type] ?? 'link'; }

  private emitChange(): void {
    this.valueChange.emit({
      enabled: this.enabled(),
      robot: this.robot(),
      targets: this.targets().map((t) => ({ ...t })),
      atAll: this.atAll(),
      atUids: this.atAll() ? [] : [...this.atUids],
    });
  }
}
