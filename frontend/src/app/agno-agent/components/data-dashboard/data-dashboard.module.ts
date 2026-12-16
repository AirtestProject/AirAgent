import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RouterModule, Routes } from '@angular/router';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzCascaderModule } from 'ng-zorro-antd/cascader';
import { NzCheckboxModule } from 'ng-zorro-antd/checkbox';
import { NzTagModule } from 'ng-zorro-antd/tag';
import { NzDatePickerModule } from 'ng-zorro-antd/date-picker';
import { NzDropDownModule } from 'ng-zorro-antd/dropdown';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzMenuModule } from 'ng-zorro-antd/menu';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzRadioModule } from 'ng-zorro-antd/radio';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzTableModule } from 'ng-zorro-antd/table';
import { NzPaginationModule } from 'ng-zorro-antd/pagination';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { NzPopoverModule } from 'ng-zorro-antd/popover';
import { NgxEchartsModule } from 'ngx-echarts';
import { SharedModule } from '../../../modules/shared/shared.module';
import { DashboardGroupSwitchService } from '../../../services/data-dashboard/dashboard-group-switch.service';
import { DataDashboardPageComponent } from './data-dashboard-page.component';
import { DataDashboardOverviewComponent } from './data-dashboard-overview/data-dashboard-overview.component';
import { DataDashboardProjectComponent } from './data-dashboard-project/data-dashboard-project.component';
import { DataDashboardAgentComponent } from './data-dashboard-agent/data-dashboard-agent.component';
import { DataDashboardL3BoardComponent } from './data-dashboard-l3-board/data-dashboard-l3-board.component';
import { PipelineTicketModalComponent } from './data-dashboard-l3-board/pipeline-ticket-modal/pipeline-ticket-modal.component';
import { EvidenceClampDirective } from './data-dashboard-l3-board/evidence-clamp.directive';
import { MetricTipIconComponent } from './metric-tip-icon.component';

const routes: Routes = [{ path: '', component: DataDashboardPageComponent }];

@NgModule({
  declarations: [
    DataDashboardPageComponent,
    DataDashboardOverviewComponent,
    DataDashboardProjectComponent,
    DataDashboardAgentComponent,
    DataDashboardL3BoardComponent,
    PipelineTicketModalComponent,
    EvidenceClampDirective,
    MetricTipIconComponent,
  ],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    NzSelectModule,
    NzCheckboxModule,
    NzDropDownModule,
    NzIconModule,
    NzToolTipModule,
    NzPopoverModule,
    NzPaginationModule,
    NzModalModule,
    NzSpinModule,
    NzTableModule,
    NzDatePickerModule,
    NzTagModule,
    NzInputModule,
    NzButtonModule,
    NzRadioModule,
    NzCascaderModule,
    NzMenuModule,
    NgxEchartsModule.forRoot({ echarts: () => import('echarts') }),
    RouterModule.forChild(routes),
  ],
  providers: [DashboardGroupSwitchService],
})
export class DataDashboardModule {}
