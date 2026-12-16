import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable } from 'rxjs';
import { map, tap } from 'rxjs/operators';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';
/** 偏好值：快捷键为按键组合 */
export interface PreferenceValue {
  keys: string[];
}

/** 默认值：恢复默认时直接读取，无需再次请求 */
export interface PreferenceDefaults {
  value: PreferenceValue;
  enabled: boolean;
}

/** 单项偏好 */
export interface PreferenceItem {
  key: string;
  label: string;
  description: string;
  value: PreferenceValue;
  enabled: boolean;
  /** true：DB 无记录，返回默认清单值 */
  isDefault: boolean;
  defaults: PreferenceDefaults;
}

/** 分类偏好响应 */
export interface PreferenceCategory {
  category: string;
  items: PreferenceItem[];
}

/** PUT body 中的单项 */
export interface PreferenceUpdateItem {
  key: string;
  value?: PreferenceValue;
  enabled?: boolean;
}

/** 单条快捷键运行时状态 */
export interface ShortcutEntry {
  enabled: boolean;
  /** 原始按键字符串，如 ["Ctrl", "Shift", "O"] */
  keys: string[];
}

const BASE_URL = `${environment.serverHost}/api/user-preferences`;

const IS_MAC = (() => {
  if ((navigator as any).userAgentData?.platform) {
    return (navigator as any).userAgentData.platform.toUpperCase().includes('MAC');
  }
  return /mac/i.test(navigator.userAgent);
})();

@Injectable({ providedIn: 'root' })
export class UserPreferenceService {
  /** 快捷键缓存：key → { enabled, keys }，偏好弹窗保存后同步更新 */
  private readonly shortcutMap$ = new BehaviorSubject<Map<string, ShortcutEntry>>(new Map());

  constructor(private http: HttpClientService) {
    // 应用启动时拉取一次，确保快捷键在偏好弹窗打开前即可生效
    this.getByCategory('shortcut').subscribe({
      next: res => { if (res?.items) this.syncShortcutMap(res.items); },
      error: () => { /* 静默失败，降级为无快捷键 */ },
    });
  }

  /** 拉取分类下全部偏好 */
  getByCategory(category: string): Observable<PreferenceCategory> {
    return this.http.get(BASE_URL, { category });
  }

  /**
   * 批量 upsert 分类下偏好
   * PUT /api/user-preferences/<category>
   * 响应同 GET，返回合并后完整视图
   */
  updateByCategory(category: string, items: PreferenceUpdateItem[]): Observable<PreferenceCategory> {
    return this.http.put(`${BASE_URL}/${category}`, { items }).pipe(
      tap((res: PreferenceCategory) => {
        if (res?.items) this.syncShortcutMap(res.items);
      }),
    );
  }

  /**
   * 将服务端返回的 items 同步进快捷键缓存。
   * 由偏好弹窗在 GET/PUT 成功后调用。
   */
  syncShortcutMap(items: PreferenceItem[]): void {
    const next = new Map(this.shortcutMap$.value);
    items.forEach(item => {
      next.set(item.key, { enabled: item.enabled, keys: item.value?.keys ?? [] });
    });
    this.shortcutMap$.next(next);
  }

  /**
   * 检查某个 KeyboardEvent 是否命中指定偏好 key 的快捷键。
   * - 后端 keys 均为 Windows 格式（Ctrl/Shift/Alt + 主键）
   * - Mac 上 Ctrl 自动映射为 Meta（⌘）
   * - 返回 false 表示该快捷键已禁用或不匹配
   */
  matchShortcut(preferenceKey: string, e: KeyboardEvent): boolean {
    const entry = this.shortcutMap$.value.get(preferenceKey);
    if (!entry?.enabled || !entry.keys.length) return false;

    const keys = entry.keys.map(k => k.toLowerCase());
    const mainKey = keys[keys.length - 1];
    const mods = new Set(keys.slice(0, -1));

    const needsMeta = mods.has('meta');
    const needsCtrl = mods.has('ctrl') || mods.has('control');
    const needsAlt = mods.has('alt');
    const needsShift = mods.has('shift');

    // Mac：后端 Ctrl 映射为 Meta（⌘）
    const ctrlOrMeta = IS_MAC ? (needsCtrl || needsMeta) : needsCtrl;
    const metaOnly = IS_MAC ? false : needsMeta;

    if (ctrlOrMeta && !(IS_MAC ? e.metaKey : e.ctrlKey)) return false;
    if (metaOnly && !e.metaKey) return false;
    if (needsAlt && !e.altKey) return false;
    if (needsShift && !e.shiftKey) return false;

    // 额外修饰键检查：不允许多余修饰键触发
    const expectedMeta = IS_MAC ? (needsCtrl || needsMeta) : needsMeta;
    const expectedCtrl = IS_MAC ? false : needsCtrl;
    if (e.metaKey !== expectedMeta) return false;
    if (e.ctrlKey !== expectedCtrl) return false;
    if (e.altKey !== needsAlt) return false;
    if (e.shiftKey !== needsShift) return false;

    return e.key.toLowerCase() === mainKey || e.code.toLowerCase() === `key${mainKey}`;
  }

  /**
   * 返回指定偏好 key 的快捷键展示标签流。
   * - 禁用时返回 null
   * - 后端 Ctrl 在 Mac 上显示为 ⌘；Shift→⇧；Alt→⌥/Alt
   */
  getShortcutLabel$(preferenceKey: string): Observable<string | null> {
    return this.shortcutMap$.pipe(
      map(m => {
        const entry = m.get(preferenceKey);
        if (!entry?.enabled || !entry.keys.length) return null;
        return entry.keys
          .map(k => {
            const norm = k.toLowerCase();
            if (norm === 'ctrl' || norm === 'control') return IS_MAC ? '⌘' : 'Ctrl';
            if (norm === 'meta') return '⌘';
            if (norm === 'shift') return '⇧';
            if (norm === 'alt') return IS_MAC ? '⌥' : 'Alt';
            return k.toUpperCase();
          })
          .join(IS_MAC ? '' : '+');
      }),
    );
  }
}
