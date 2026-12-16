import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, of } from 'rxjs';
import { catchError, finalize, map, tap } from 'rxjs/operators';
import { REDMINE_CONFIG_GLOBAL_KEY } from '@domain/redmine';
import { GlobalStateService } from './globalState.service';
import { RedmineConfig, UserService } from './user.service';
import { UserRoleService } from './userRole.service';

/**
 * 需求管理系统配置全局态：根路由初始化后按当前组拉取，写入 GlobalState。
 * 资源中心编辑、系统管理只读、后续测试报告提单均消费此快照。
 */
@Injectable({
  providedIn: 'root',
})
export class RedmineConfigStateService {
  /** 是否正在拉取（含切组） */
  readonly loading$ = new BehaviorSubject<boolean>(false);

  private inited = false;
  private requestSeq = 0;

  constructor(
    private userService: UserService,
    private userRole: UserRoleService,
    private globalState: GlobalStateService,
  ) {
    this.globalState.register(REDMINE_CONFIG_GLOBAL_KEY, null);
  }

  /** 当前快照（未配置 / 未加载完均为 null） */
  get snapshot(): RedmineConfig | null {
    return this.globalState.getValue<RedmineConfig | null>(REDMINE_CONFIG_GLOBAL_KEY) ?? null;
  }

  /**
   * 在 App 根初始化中调用一次：监听选组变化并拉取配置。
   */
  init(): void {
    if (this.inited) return;
    this.inited = true;

    this.userRole.selectTeamChange.subscribe((team) => {
      if (!team) {
        this.setSnapshot(null);
        return;
      }
      this.reload(team).subscribe();
    });
  }

  /**
   * 重新拉取指定（或当前）组的需求管理系统配置，并写入 GlobalState。
   */
  reload(groupName?: string): Observable<RedmineConfig | null> {
    const name = (groupName ?? this.userRole.selectTeam ?? '').trim();
    if (!name) {
      this.setSnapshot(null);
      return of(null);
    }

    const seq = ++this.requestSeq;
    this.loading$.next(true);

    return this.userService.getRedmineConfigs(name).pipe(
      map((list) => (Array.isArray(list) && list.length > 0 ? list[0] : null)),
      catchError(() => of(null)),
      tap((config) => {
        // 忽略过期请求（快速切组）
        if (seq !== this.requestSeq) return;
        this.setSnapshot(config);
      }),
      finalize(() => {
        if (seq === this.requestSeq) {
          this.loading$.next(false);
        }
      }),
    );
  }

  /** 订阅 GlobalState 中的配置快照 */
  subscribe(callback: (config: RedmineConfig | null) => void) {
    return this.globalState.subscribe(REDMINE_CONFIG_GLOBAL_KEY, callback);
  }

  private setSnapshot(config: RedmineConfig | null): void {
    this.globalState.notify(REDMINE_CONFIG_GLOBAL_KEY, config);
  }
}
