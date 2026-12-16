import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, of } from 'rxjs';
import { catchError } from 'rxjs/operators';
import { ReleaseNotesService } from './release-notes.service';

const STORAGE_KEY_LOCAL_VERSION = 'localVersion';
const STORAGE_KEY_VIEW_UPDATE = 'viewUpdate';

/**
 * 版本更新检测服务。
 * 通过 localStorage 记录是否已查看，对外暴露 hasUnviewedUpdate$ 供角标消费。
 */
@Injectable({
  providedIn: 'root',
})
export class VersionUpdateService {
  /** 当前最新版本（从接口第一条取，初始为空串） */
  currentVersion = '';

  /** 是否有未查看的更新日志 */
  private hasUnviewedUpdate$ = new BehaviorSubject<boolean>(false);

  constructor(private releaseNotesService: ReleaseNotesService) {
    this.fetchLatestVersion();
  }

  /** 外部订阅角标状态 */
  getHasUnviewedUpdate(): Observable<boolean> {
    return this.hasUnviewedUpdate$.asObservable();
  }

  /** 同步获取角标状态 */
  peekHasUnviewedUpdate(): boolean {
    return this.hasUnviewedUpdate$.value;
  }

  /** 用户查看了更新日志后调用，清除角标 */
  markUpdateViewed(): void {
    this.setStorageItem(STORAGE_KEY_VIEW_UPDATE, 'true');
    this.hasUnviewedUpdate$.next(false);
  }

  /** 应用启动时拉取最新版本 */
  private fetchLatestVersion(): void {
    this.releaseNotesService
      .getList()
      .pipe(catchError(() => of(null)))
      .subscribe((resp) => {
        if (resp?.length) {
          this.currentVersion = resp[0].version;
          this.checkVersionUpdate(this.currentVersion);
        }
      });
  }

  /** 对比版本决定是否展示角标 */
  private checkVersionUpdate(latestVersion: string): void {
    if (!latestVersion) {
      this.hasUnviewedUpdate$.next(false);
      return;
    }

    const localVersion = this.getStorageItem(STORAGE_KEY_LOCAL_VERSION);

    if (!localVersion || localVersion !== latestVersion) {
      this.setStorageItem(STORAGE_KEY_LOCAL_VERSION, latestVersion);
      this.setStorageItem(STORAGE_KEY_VIEW_UPDATE, 'false');
      this.hasUnviewedUpdate$.next(true);
      return;
    }

    const viewUpdate = this.getStorageItem(STORAGE_KEY_VIEW_UPDATE);
    this.hasUnviewedUpdate$.next(viewUpdate !== 'true');
  }

  private getStorageItem(key: string): string | null {
    try {
      return localStorage.getItem(key);
    } catch {
      return null;
    }
  }

  private setStorageItem(key: string, value: string): void {
    try {
      localStorage.setItem(key, value);
    } catch {
      // localStorage 不可用时静默忽略
    }
  }
}
