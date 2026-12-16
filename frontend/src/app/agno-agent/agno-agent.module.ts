import { NgModule } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule, ReactiveFormsModule } from '@angular/forms';
import { RouterModule, Routes } from '@angular/router';
import { NzDropDownModule } from 'ng-zorro-antd/dropdown';
import { NzMenuModule } from 'ng-zorro-antd/menu';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzCheckboxModule } from 'ng-zorro-antd/checkbox';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzSkeletonModule } from 'ng-zorro-antd/skeleton';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzMessageModule } from 'ng-zorro-antd/message';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { MARKED_OPTIONS, MarkdownModule } from 'ngx-markdown';
import { AgnoAgentPageComponent } from './components/shell/agno-agent-page.component';
import { AgnoAgentSidebarComponent } from './components/shell/sidebar/agno-agent-sidebar.component';
import { AgnoAgentSessionsComponent } from './components/shell/sessions/agno-agent-sessions.component';
import { AgnoAgentMobileBottomNavComponent } from './components/shell/mobile/agno-agent-mobile-bottom-nav.component';
import { AgnoAgentMobileDrawerComponent } from './components/shell/mobile/agno-agent-mobile-drawer.component';
import { FeedbackFloatComponent } from './components/shell/feedback-float/feedback-float.component';
import { SharedModule } from '../modules/shared/shared.module';
import { LoginGuard, AppFeatureGuard } from '../modules/permission.guard';

/**
 * Agno 壳 Module：
 * - 壳：侧栏 / Sessions / 页头（components/shell）
 * - Settings / Preview 首次打开时动态 createNgModule
 * - Chat 与其它业务面均为子级 loadChildren
 */
const routes: Routes = [
  {
    path: '',
    component: AgnoAgentPageComponent,
    canActivate: [LoginGuard],
    children: [
      {
        path: '',
        pathMatch: 'full',
        loadChildren: () => import('./components/chat/chat.module').then((m) => m.ChatModule),
      },
      {
        path: '',
        loadChildren: () => import('./components/dev-demo/dev-demo.module').then((m) => m.DevDemoModule),
      },
      {
        path: 'system-admin',
        canActivate: [AppFeatureGuard],
        data: { feature: 'systemAdmin' },
        loadChildren: () =>
          import('./components/system-admin/system-admin.module').then((m) => m.SystemAdminModule),
      },
      {
        path: 'digital-worker',
        canActivate: [AppFeatureGuard],
        data: { feature: 'digitalWorker' },
        loadChildren: () =>
          import('./components/digital-worker/digital-worker.module').then((m) => m.DigitalWorkerModule),
      },
      {
        path: 'scheduled-task',
        canActivate: [AppFeatureGuard],
        data: { feature: 'scheduledTask' },
        loadChildren: () =>
          import('./components/scheduled-task/scheduled-task.module').then((m) => m.ScheduledTaskModule),
      },
      {
        path: 'task-dashboard',
        canActivate: [AppFeatureGuard],
        data: { feature: 'taskDashboard' },
        loadChildren: () =>
          import('./components/task-dashboard/task-dashboard.module').then((m) => m.TaskDashboardModule),
      },
      {
        path: 'data-dashboard',
        canActivate: [AppFeatureGuard],
        data: { feature: 'dataDashboard' },
        loadChildren: () =>
          import('./components/data-dashboard/data-dashboard.module').then((m) => m.DataDashboardModule),
      },
      {
        path: 'plugin',
        canActivate: [AppFeatureGuard],
        data: { feature: 'webPlugin' },
        loadChildren: () =>
          import('./components/plugin-host/plugin-host.module').then((m) => m.PluginHostModule),
      },
    ],
  },
];

@NgModule({
  declarations: [
    AgnoAgentPageComponent,
    AgnoAgentSidebarComponent,
    AgnoAgentSessionsComponent,
    AgnoAgentMobileBottomNavComponent,
    AgnoAgentMobileDrawerComponent,
    FeedbackFloatComponent,
  ],
  imports: [
    SharedModule,
    MarkdownModule.forRoot(),
    CommonModule,
    FormsModule,
    ReactiveFormsModule,
    NzDropDownModule,
    NzMenuModule,
    NzSelectModule,
    NzCheckboxModule,
    NzModalModule,
    NzMessageModule,
    NzIconModule,
    NzSkeletonModule,
    NzSpinModule,
    NzToolTipModule,
    RouterModule.forChild(routes),
  ],
  providers: [
    {
      provide: MARKED_OPTIONS,
      useValue: {
        breaks: true,
        gfm: true,
        pedantic: false,
        async: false,
        smartLists: true,
        smartypants: false,
      },
    },
  ],
  exports: [RouterModule],
})
export class AgnoAgentModule {}
