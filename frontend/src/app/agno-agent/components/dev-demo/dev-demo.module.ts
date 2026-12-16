import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RouterModule, Routes } from '@angular/router';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzCheckboxModule } from 'ng-zorro-antd/checkbox';
import { NzDatePickerModule } from 'ng-zorro-antd/date-picker';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzPaginationModule } from 'ng-zorro-antd/pagination';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzTableModule } from 'ng-zorro-antd/table';
import { NzTagModule } from 'ng-zorro-antd/tag';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { SharedModule } from '../../../modules/shared/shared.module';
import { AppFeatureGuard } from '../../../modules/permission.guard';
import { AgnoAgentTestTaskListPageComponent } from './agno-agent-test-task-list-page/agno-agent-test-task-list-page.component';
import { AgnoAgentHistoryEventDemoPageComponent } from './historyEventsTree/agno-agent-history-event-demo-page.component';

/**
 * Dev / demo 路由 Feature：test-task-list、history-event-demo。
 * 以 path:'' loadChildren 挂到壳下，子 path 保持原 URL。
 */
const routes: Routes = [
  {
    path: 'test-task-list',
    canActivate: [AppFeatureGuard],
    data: { feature: 'testReport' },
    component: AgnoAgentTestTaskListPageComponent,
  },
  { path: 'history-event-demo', component: AgnoAgentHistoryEventDemoPageComponent },
];

@NgModule({
  declarations: [AgnoAgentTestTaskListPageComponent, AgnoAgentHistoryEventDemoPageComponent],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    NzButtonModule,
    NzCheckboxModule,
    NzDatePickerModule,
    NzIconModule,
    NzInputModule,
    NzModalModule,
    NzPaginationModule,
    NzSelectModule,
    NzSpinModule,
    NzTableModule,
    NzTagModule,
    NzToolTipModule,
    RouterModule.forChild(routes),
  ],
})
export class DevDemoModule {}
