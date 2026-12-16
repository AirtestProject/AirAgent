import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RouterModule, Routes } from '@angular/router';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzCheckboxModule } from 'ng-zorro-antd/checkbox';
import { NzDatePickerModule } from 'ng-zorro-antd/date-picker';
import { NzDropDownModule } from 'ng-zorro-antd/dropdown';
import { NzEmptyModule } from 'ng-zorro-antd/empty';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzMenuModule } from 'ng-zorro-antd/menu';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzPaginationModule } from 'ng-zorro-antd/pagination';
import { NzPopoverModule } from 'ng-zorro-antd/popover';
import { NzRadioModule } from 'ng-zorro-antd/radio';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzSkeletonModule } from 'ng-zorro-antd/skeleton';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzTableModule } from 'ng-zorro-antd/table';
import { NzTagModule } from 'ng-zorro-antd/tag';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { SharedModule } from '../../../modules/shared/shared.module';
import { TaskDashboardShellComponent } from './task-dashboard-shell.component';
import { TaskDashboardPageComponent } from './task-dashboard-page.component';
import { KbReviewDetailComponent } from './kb-review-detail.component';
import { TaskHitlPanelComponent } from './task-hitl-panel/task-hitl-panel.component';
import { TaskCompletedTableComponent } from './task-completed-table/task-completed-table.component';
import { DeviceExecutionPlanModalComponent } from './device-execution-plan-modal/device-execution-plan-modal.component';
import { MindTreeNodeComponent } from './device-execution-plan-modal/mind-tree-node/mind-tree-node.component';
import { UserFeedbackModalComponent } from './user-feedback-modal.component';

const routes: Routes = [
  {
    path: '',
    component: TaskDashboardShellComponent,
    children: [
      { path: '', component: TaskDashboardPageComponent },
      { path: 'kb-review/:id', component: KbReviewDetailComponent },
    ],
  },
];

@NgModule({
  declarations: [
    TaskDashboardShellComponent,
    TaskDashboardPageComponent,
    KbReviewDetailComponent,
    TaskHitlPanelComponent,
    TaskCompletedTableComponent,
    DeviceExecutionPlanModalComponent,
    MindTreeNodeComponent,
    UserFeedbackModalComponent,
  ],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    NzButtonModule,
    NzCheckboxModule,
    NzDatePickerModule,
    NzDropDownModule,
    NzEmptyModule,
    NzIconModule,
    NzInputModule,
    NzMenuModule,
    NzModalModule,
    NzPaginationModule,
    NzPopoverModule,
    NzRadioModule,
    NzSelectModule,
    NzSkeletonModule,
    NzSpinModule,
    NzTableModule,
    NzTagModule,
    NzToolTipModule,
    RouterModule.forChild(routes),
  ],
})
export class TaskDashboardModule {}
