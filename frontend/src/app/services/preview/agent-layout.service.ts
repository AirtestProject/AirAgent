import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable } from 'rxjs';

@Injectable({
  providedIn: 'root'
})
export class AgentLayoutService {
  private readonly sidebarCollapsed$ = new BehaviorSubject<boolean>(false);

  getSidebarCollapsed(): Observable<boolean> {
    return this.sidebarCollapsed$.asObservable();
  }

  peekSidebarCollapsed(): boolean {
    return this.sidebarCollapsed$.value;
  }

  setSidebarCollapsed(collapsed: boolean): void {
    if (this.sidebarCollapsed$.value === collapsed) {
      return;
    }
    this.sidebarCollapsed$.next(collapsed);
  }

  /**
   * Agno Agent 左侧可收起面板（会话列表 / panel 滑块区），与 {@link setSidebarCollapsed} 同一状态。
   */
  getAgentSliderCollapsed(): Observable<boolean> {
    return this.sidebarCollapsed$.asObservable();
  }

  peekAgentSliderCollapsed(): boolean {
    return this.sidebarCollapsed$.value;
  }

  setAgentSliderCollapsed(collapsed: boolean): void {
    this.setSidebarCollapsed(collapsed);
  }
}
