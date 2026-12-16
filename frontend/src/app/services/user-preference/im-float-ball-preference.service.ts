import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable } from 'rxjs';

/** localStorage：Im 悬浮球是否显示（缺省视为显示） */
export const IM_FLOAT_BALL_VISIBLE_KEY = 'agno-agent:im-float-ball-visible';

/**
 * Im 悬浮球显隐偏好（本机 localStorage，启动即生效）。
 */
@Injectable({ providedIn: 'root' })
export class ImFloatBallPreferenceService {
  private readonly visibleSubject = new BehaviorSubject<boolean>(this.readStored());

  /** 当前是否显示 */
  readonly visible$: Observable<boolean> = this.visibleSubject.asObservable();

  get visible(): boolean {
    return this.visibleSubject.value;
  }

  /** 更新显隐并写入 localStorage */
  setVisible(visible: boolean): void {
    const next = !!visible;
    if (this.visibleSubject.value === next) {
      return;
    }
    this.visibleSubject.next(next);
    this.writeStored(next);
  }

  private readStored(): boolean {
    try {
      const raw = localStorage.getItem(IM_FLOAT_BALL_VISIBLE_KEY);
      if (raw === null || raw === '') {
        return true;
      }
      return raw !== '0' && raw.toLowerCase() !== 'false';
    } catch {
      return true;
    }
  }

  private writeStored(visible: boolean): void {
    try {
      localStorage.setItem(IM_FLOAT_BALL_VISIBLE_KEY, visible ? '1' : '0');
    } catch {
      /* 隐私模式等不可写时静默 */
    }
  }
}
