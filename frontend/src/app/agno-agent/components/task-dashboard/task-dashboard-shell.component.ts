import { Component } from '@angular/core';

/**
 * 任务大盘壳组件：仅承载 <router-outlet>，子路由：
 * - '' → TaskDashboardPageComponent（任务列表，默认）
 * - 'kb-review/:id' → TaskDashboardDetailComponent（知识库入库审核详情）
 *
 * 布局由父级 AgnoAgentPageComponent 提供，本壳不重复造容器。
 */
@Component({
  selector: 'app-task-dashboard-shell',
  template: '<router-outlet></router-outlet>',
  styles: [
    `
      :host {
        display: flex;
        flex-direction: column;
        flex: 1 1 auto;
        min-height: 0;
        overflow: hidden;
      }
    `,
  ],
})
export class TaskDashboardShellComponent {}
