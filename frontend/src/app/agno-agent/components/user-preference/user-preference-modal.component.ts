import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  EventEmitter,
  HostListener,
  Input,
  OnDestroy,
  Output,
} from '@angular/core';
import { NzMessageService } from 'ng-zorro-antd/message';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import {
  PreferenceItem,
  PreferenceUpdateItem,
  UserPreferenceService,
} from '../../../services/user-preference/user-preference.service';
import { ImFloatBallPreferenceService } from '../../../services/user-preference/im-float-ball-preference.service';
import { EXTERNAL_URLS, getImProductName, hasConfiguredUrl } from '@config/app.config.helpers';

interface ShortcutKey {
  display: string[];
  raw: string;
}

interface ShortcutRow {
  key: string;
  name: string;
  desc: string;
  enabled: boolean;
  currentKey: ShortcutKey;
  defaults: { key: ShortcutKey; enabled: boolean };
  pendingKey: ShortcutKey | null;
  /** 预计算展示按键，避免模板热点调用 */
  display: string[];
  recording: boolean;
  dirty: boolean;
  showWarning: boolean;
  showError: boolean;
}

const IS_MAC = (() => {
  if ((navigator as any).userAgentData?.platform) {
    return (navigator as any).userAgentData.platform.toUpperCase().includes('MAC');
  }
  return /mac/i.test(navigator.userAgent);
})();

const BROWSER_RESERVED = new Set([
  'meta+w', 'meta+t', 'meta+n', 'meta+q', 'meta+r',
  'ctrl+w', 'ctrl+t', 'ctrl+n', 'ctrl+r',
]);

const MOD_KEYS = new Set(['Meta', 'Control', 'Alt', 'Shift']);

const DISPLAY_MAP: Record<string, string> = {
  Meta: '⌘',
  Control: IS_MAC ? '⌃' : 'Ctrl',
  Alt: IS_MAC ? '⌥' : 'Alt',
  Shift: '⇧',
};

/** 快捷键偏好分类名（后端 PREFERENCE_DEFAULTS 中存在） */
const PREFERENCE_CATEGORY = 'shortcut';

export type PrefSection = 'shortcut' | 'jwt' | 'floatBall';

interface PrefNavItem {
  key: PrefSection;
  label: string;
  icon: string;
}

@Component({
  selector: 'app-user-preference-modal',
  templateUrl: './user-preference-modal.component.html',
  styleUrls: ['./user-preference-modal.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class UserPreferenceModalComponent implements OnDestroy {
  private destroy$ = new Subject<void>();

  private _visible = false;
  private _initialSection: PrefSection = 'shortcut';

  readonly hasImFloatBall = hasConfiguredUrl(EXTERNAL_URLS.im.floatBall);
  readonly imName = getImProductName();

  readonly sections: ReadonlyArray<PrefNavItem> = [
    { key: 'shortcut', label: '快捷键配置', icon: 'thunderbolt' },
    { key: 'jwt', label: 'JWT 配置', icon: 'key' },
    ...(this.hasImFloatBall
      ? [{ key: 'floatBall' as const, label: '悬浮球设置', icon: 'message' }]
      : []),
  ];
  activeSection: PrefSection = 'shortcut';
  /** JWT 面板首次进入后再挂载，切回快捷键时保留实例避免重复请求 */
  jwtMounted = false;
  /** Im 悬浮球显隐（与 localStorage / 全局球同步） */
  floatBallVisible = true;

  @Input()
  get initialSection(): PrefSection {
    return this._initialSection;
  }
  set initialSection(v: PrefSection) {
    this._initialSection = this.normalizeSection(v);
    if (this._visible) {
      this.activeSection = this._initialSection;
      this.jwtMounted = true;
      this.cdr.markForCheck();
    }
  }

  @Input()
  get visible(): boolean {
    return this._visible;
  }
  set visible(v: boolean) {
    const wasVisible = this._visible;
    this._visible = v;
    if (v) {
      this.activeSection = this.normalizeSection(this._initialSection);
      // 移动端纵向堆叠两块内容，需同时挂载；桌面提前挂载也无妨
      this.jwtMounted = true;
      this.floatBallVisible = this.imFloatBallPreference.visible;
      if (!wasVisible) {
        this.loadPreferences();
      }
    }
    if (!v) {
      this.cancelAllEdits();
      this._initialSection = 'shortcut';
      this.activeSection = 'shortcut';
      this.jwtMounted = false;
    }
  }

  @Output() visibleChange = new EventEmitter<boolean>();
  @Output() closed = new EventEmitter<void>();

  readonly isMac = IS_MAC;

  rows: ShortcutRow[] = [];
  loading = false;
  saving = false;

  private activeRow: ShortcutRow | null = null;

  constructor(
    private cdr: ChangeDetectorRef,
    private message: NzMessageService,
    private preferenceService: UserPreferenceService,
    private imFloatBallPreference: ImFloatBallPreferenceService,
  ) { }

  ngOnDestroy(): void {
    this.stopAllRecordings();
    this.destroy$.next();
    this.destroy$.complete();
  }

  onVisibleChange(visible: boolean): void {
    if (!visible) {
      this.onClose();
    }
  }

  onClose(): void {
    this.cancelAllEdits();
    this.visibleChange.emit(false);
    this.closed.emit();
  }

  selectSection(key: PrefSection): void {
    if (this.activeSection === key) return;
    if (this.activeSection === 'shortcut') {
      this.cancelAllEdits();
    }
    this.activeSection = this.normalizeSection(key);
    if (this.activeSection === 'jwt') {
      this.jwtMounted = true;
    }
    if (this.activeSection === 'shortcut' && this.rows.length === 0 && !this.loading) {
      this.loadPreferences();
    }
    this.cdr.markForCheck();
  }

  trackBySection = (_: number, item: PrefNavItem): PrefSection => item.key;

  onFloatBallVisibleChange(visible: boolean): void {
    this.floatBallVisible = visible;
    this.imFloatBallPreference.setVisible(visible);
    this.message.success(visible ? `已显示 ${this.imName} 悬浮球` : `已隐藏 ${this.imName} 悬浮球`);
    this.cdr.markForCheck();
  }

  private normalizeSection(v: PrefSection | string): PrefSection {
    if (v === 'jwt') return 'jwt';
    if (v === 'floatBall' && this.hasImFloatBall) return 'floatBall';
    return 'shortcut';
  }

  startRecording(row: ShortcutRow): void {
    if (!row.enabled || row.recording) return;
    this.stopAllRecordings();
    row.recording = true;
    this.activeRow = row;
    this.hideAlerts(row);
    this.cdr.markForCheck();
  }

  @HostListener('document:keydown', ['$event'])
  onKeyCapture(e: KeyboardEvent): void {
    const row = this.activeRow;
    if (!row || !row.recording) return;
    e.preventDefault();
    e.stopPropagation();

    if (e.key === 'Escape') {
      this.stopRecording(row);
      row.pendingKey = null;
      row.dirty = false;
      this.updateDisplay(row);
      this.hideAlerts(row);
      this.cdr.markForCheck();
      return;
    }

    if (MOD_KEYS.has(e.key)) return;

    const mods: string[] = [];
    if (e.metaKey) mods.push('Meta');
    if (e.ctrlKey) mods.push('Control');
    if (e.altKey) mods.push('Alt');
    if (e.shiftKey) mods.push('Shift');

    if (mods.length === 0) {
      this.stopRecording(row);
      row.pendingKey = null;
      row.dirty = false;
      this.updateDisplay(row);
      row.showError = true;
      this.cdr.markForCheck();
      return;
    }

    const mainKey = e.key.toUpperCase();
    const rawMods = mods.map(m => (m === 'Control' ? 'Ctrl' : m));
    const rawStr = [...rawMods, mainKey].join('+');
    const isReserved = BROWSER_RESERVED.has(rawStr.toLowerCase());

    this.stopRecording(row);
    row.pendingKey = {
      display: [...mods.map(m => DISPLAY_MAP[m]), mainKey],
      raw: rawStr,
    };
    row.dirty = true;
    this.updateDisplay(row);
    this.hideAlerts(row);
    row.showWarning = isReserved;
    this.cdr.markForCheck();
  }

  saveShortcut(row: ShortcutRow): void {
    const newKey = row.pendingKey ?? row.currentKey;
    this.persist([{ key: row.key, value: { keys: newKey.raw.split('+') }, enabled: row.enabled }], {
      onSuccess: () => {
        row.currentKey = newKey;
        row.pendingKey = null;
        row.dirty = false;
        this.updateDisplay(row);
        this.hideAlerts(row);
        this.message.success('快捷键保存成功');
      },
    });
  }

  cancelEdit(row: ShortcutRow): void {
    this.stopRecording(row);
    row.pendingKey = null;
    row.dirty = false;
    this.updateDisplay(row);
    this.hideAlerts(row);
    this.cdr.markForCheck();
  }

  onToggleChange(row: ShortcutRow, enabled: boolean): void {
    const prev = row.enabled;
    row.enabled = enabled;
    this.cdr.markForCheck();
    this.persist([{ key: row.key, enabled }], {
      onError: () => {
        row.enabled = prev;
      },
      successMsg: enabled ? '快捷键已启用' : '快捷键已关闭',
    });
  }

  resetDefault(row: ShortcutRow): void {
    const defaultKeys = row.defaults.key.raw.split('+');
    this.persist([{ key: row.key, value: { keys: defaultKeys }, enabled: row.defaults.enabled }], {
      onSuccess: () => {
        row.currentKey = { ...row.defaults.key };
        row.enabled = row.defaults.enabled;
        row.pendingKey = null;
        row.dirty = false;
        this.updateDisplay(row);
        this.stopRecording(row);
        this.hideAlerts(row);
        this.message.success('已恢复默认快捷键');
      },
    });
  }

  private persist(
    items: PreferenceUpdateItem[],
    opts: { onSuccess?: () => void; onError?: () => void; successMsg?: string } = {},
  ): void {
    if (this.saving) return;
    this.saving = true;
    this.cdr.markForCheck();

    this.preferenceService
      .updateByCategory(PREFERENCE_CATEGORY, items)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: res => {
          this.saving = false;
          opts.onSuccess?.();
          if (opts.successMsg) this.message.success(opts.successMsg);
          // 用服务端返回的完整视图同步 defaults（其他行 UI 状态保留）
          if (res?.items) {
            res.items.forEach(serverItem => {
              const row = this.rows.find(r => r.key === serverItem.key);
              if (!row) return;
              row.defaults = {
                key: this.buildKey(serverItem.defaults?.value?.keys ?? []),
                enabled: serverItem.defaults?.enabled ?? true,
              };
            });
          }
          this.cdr.markForCheck();
        },
        error: () => {
          this.saving = false;
          opts.onError?.();
          this.message.error('保存失败，请稍后重试');
          this.cdr.markForCheck();
        },
      });
  }

  private loadPreferences(): void {
    this.loading = true;
    this.rows = [];
    this.cdr.markForCheck();

    this.preferenceService
      .getByCategory(PREFERENCE_CATEGORY)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: res => {
          this.rows = (res?.items ?? []).map(item => this.toRow(item));
          this.preferenceService.syncShortcutMap(res?.items ?? []);
          this.loading = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.loading = false;
          this.message.error('偏好加载失败，请稍后重试');
          this.cdr.markForCheck();
        },
      });
  }

  private toRow(item: PreferenceItem): ShortcutRow {
    const currentKey = this.buildKey(item.value?.keys ?? []);
    const defaultKey = this.buildKey(item.defaults?.value?.keys ?? []);
    return {
      key: item.key,
      name: item.label,
      desc: item.description,
      enabled: item.enabled,
      currentKey,
      defaults: { key: defaultKey, enabled: item.defaults?.enabled ?? true },
      pendingKey: null,
      display: currentKey.display,
      recording: false,
      dirty: false,
      showWarning: false,
      showError: false,
    };
  }

  private buildKey(keys: string[]): ShortcutKey {
    return {
      display: this.toDisplayKeys(keys),
      raw: keys.join('+'),
    };
  }

  /** 后端 defaults 仅返回 Windows 按键；Mac 需把 Ctrl 映射为 ⌘（Meta） */
  private toDisplayKeys(keys: string[]): string[] {
    return keys.map(k => {
      const mapped = IS_MAC && (k === 'Ctrl' || k === 'Control') ? 'Meta' : k;
      return DISPLAY_MAP[mapped] ?? mapped;
    });
  }

  private updateDisplay(row: ShortcutRow): void {
    row.display = (row.pendingKey ?? row.currentKey).display;
  }

  private stopRecording(row: ShortcutRow): void {
    row.recording = false;
    if (this.activeRow === row) {
      this.activeRow = null;
    }
  }

  private stopAllRecordings(): void {
    this.rows.forEach(row => (row.recording = false));
    this.activeRow = null;
  }

  private cancelAllEdits(): void {
    this.stopAllRecordings();
    this.rows.forEach(row => {
      row.pendingKey = null;
      row.dirty = false;
      this.updateDisplay(row);
      this.hideAlerts(row);
    });
  }

  private hideAlerts(row: ShortcutRow): void {
    row.showWarning = false;
    row.showError = false;
  }
}
