import { Injectable } from '@angular/core';
import { Subject, Subscription } from 'rxjs';
import { debounceTime } from 'rxjs/operators';
import { WebSocketService } from '../core/web-socket.service';
import { GlobalStateService } from '../core/globalState.service';
import { DigitalWorkerService } from './digital-worker.service';
import { UserRoleService } from '../core/userRole.service';

import { SUGGEST_WORKERS_GLOBAL_KEY } from '@domain/mount';

/** suggest workers 在 GlobalState 中的 key（与 Domain Facet mount 一致） */

/** 在线状态变更条目 */
export interface DwOnlineChangeItem {
  id: number;
  isOnline: boolean;
}

/** 收藏数变更条目 */
export interface DwFavoriteChangeItem {
  id: number;
  favoriteCount: number;
}

/** 后端 WS 消息中 workers 数组的原始格式 */
interface DwWorkerStatusRaw {
  event: string;
  sub_event: string;
  workers: Array<Record<string, unknown>>;
  /** 是否影响全部客户端；缺省视为旧消息，保持「始终刷新」兼容 */
  affects_all?: boolean;
  affected_group_names?: string[];
  affected_usernames?: string[];
  timestamp: string;
}

/**
 * 监听 chat 通道中 digital_worker_status 事件，
 * 将在线状态 / 收藏数变更分发给订阅方。
 *
 * 收到 online_change 时，按受影响范围决定是否 HTTP 重新拉取 suggest workers：
 * - affects_all === true → 拉取
 * - affects_all === false → 仅当当前项目组或用户名落在影响列表内才拉取
 * - 字段缺失（旧消息）→ 拉取（向后兼容）
 *
 * 订阅 WebSocketService 的 chat 通道消息流（ws/agent/{group}/chat/）。
 */
@Injectable({ providedIn: 'root' })
export class DigitalWorkerWsStreamService {
  /** 在线状态变更 */
  readonly onlineChange$ = new Subject<DwOnlineChangeItem[]>();
  /** 收藏数变更 */
  readonly favoriteChange$ = new Subject<DwFavoriteChangeItem[]>();

  private subscriptions = new Subscription();
  private isStarted = false;

  /** 用于 debounce 重新拉取 suggest workers，避免短时间内多次 WS 事件触发大量请求 */
  private refreshSuggestTrigger$ = new Subject<void>();

  constructor(
    private webSocketService: WebSocketService,
    private globalState: GlobalStateService,
    private digitalWorkerService: DigitalWorkerService,
    private userRoleService: UserRoleService
  ) {
    // 全局自动启动，不依赖页面生命周期
    this.start();

    // debounce 500ms，避免连续 WS 事件触发多次 HTTP
    this.refreshSuggestTrigger$.pipe(debounceTime(500)).subscribe(() => {
      this.refreshSuggestWorkers();
    });
  }

  /** 开始监听 WS 消息 */
  start(): void {
    if (this.isStarted) return;
    this.isStarted = true;

    this.subscriptions.add(this.webSocketService.messages('chat').subscribe((message: unknown) => this.handleMessage(message)));
  }

  /** 停止监听并清理订阅 */
  stop(): void {
    if (!this.isStarted) return;
    this.isStarted = false;

    this.subscriptions.unsubscribe();
    this.subscriptions = new Subscription();
  }

  private handleMessage(message: unknown): void {
    if (!message || typeof message !== 'object') return;

    const payload = message as DwWorkerStatusRaw;
    if (payload.event !== 'digital_worker_status') return;
    if (!Array.isArray(payload.workers) || payload.workers.length === 0) return;

    switch (payload.sub_event) {
      case 'online_change':
        this.handleOnlineChange(payload);
        break;
      case 'favorite_toggle':
        this.handleFavoriteToggle(payload.workers);
        break;
    }
  }

  private handleOnlineChange(payload: DwWorkerStatusRaw): void {
    const items: DwOnlineChangeItem[] = [];
    for (const w of payload.workers) {
      const id = typeof w.id === 'number' ? w.id : Number(w.id);
      if (!Number.isFinite(id)) continue;

      // 后端字段为 is_online
      const isOnline = w.is_online === true;
      items.push({ id, isOnline });
    }
    if (items.length === 0) return;

    this.onlineChange$.next(items);
    if (this.shouldRefreshSuggestByScope(payload)) {
      this.refreshSuggestTrigger$.next();
    }
  }

  /**
   * 按推送受影响范围决定是否重拉 suggest。
   * affects_all=true → 拉；false → 当前组或用户名命中才拉；字段缺失 → 拉（旧消息兼容）。
   */
  private shouldRefreshSuggestByScope(payload: DwWorkerStatusRaw): boolean {
    const affectsAll = this.readAffectsAll(payload);
    if (affectsAll === true) return true;
    if (affectsAll !== false) return true;

    const groups = this.readStringList(payload, 'affected_group_names', 'affectedGroupNames');
    const usernames = this.readStringList(payload, 'affected_usernames', 'affectedUsernames');

    const currentGroup = (this.userRoleService.getSelectTeam() ?? '').trim();
    if (currentGroup && groups.includes(currentGroup)) return true;

    const currentUsername = String(this.userRoleService.userInfo?.username ?? '').trim();
    if (currentUsername && usernames.includes(currentUsername)) return true;

    return false;
  }

  private readAffectsAll(payload: DwWorkerStatusRaw): boolean | undefined {
    const raw = payload as DwWorkerStatusRaw & { affectsAll?: unknown };
    if (typeof payload.affects_all === 'boolean') return payload.affects_all;
    if (typeof raw.affectsAll === 'boolean') return raw.affectsAll;
    return undefined;
  }

  private readStringList(
    payload: DwWorkerStatusRaw,
    snakeKey: 'affected_group_names' | 'affected_usernames',
    camelKey: 'affectedGroupNames' | 'affectedUsernames'
  ): string[] {
    const raw = payload as DwWorkerStatusRaw & Record<string, unknown>;
    const value = raw[snakeKey] ?? raw[camelKey];
    if (!Array.isArray(value)) return [];
    return value
      .filter((item): item is string => typeof item === 'string')
      .map((item) => item.trim())
      .filter(Boolean);
  }

  private handleFavoriteToggle(workers: Array<Record<string, unknown>>): void {
    const items: DwFavoriteChangeItem[] = [];
    for (const w of workers) {
      const id = typeof w.id === 'number' ? w.id : Number(w.id);
      if (!Number.isFinite(id)) continue;

      // 后端字段为 favorite_count
      const raw = w.favorite_count;
      const favoriteCount = typeof raw === 'number' ? raw : Number(raw);
      if (!Number.isFinite(favoriteCount)) continue;

      items.push({ id, favoriteCount });
    }
    if (items.length > 0) {
      this.favoriteChange$.next(items);
    }
  }

  /** 通过 HTTP 重新拉取 suggest workers 并更新 GlobalState */
  private refreshSuggestWorkers(): void {
    const groupName = this.userRoleService.getSelectTeam();
    if (!groupName) return;

    this.digitalWorkerService.getSuggestWorkersWithSchema(groupName).subscribe({
      next: (workers) => {
        this.globalState.notify(SUGGEST_WORKERS_GLOBAL_KEY, workers ?? []);
      },
      error: () => {},
    });
  }
}
