import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RouterModule, Routes } from '@angular/router';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzDropDownModule } from 'ng-zorro-antd/dropdown';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzMenuModule } from 'ng-zorro-antd/menu';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzPaginationModule } from 'ng-zorro-antd/pagination';
import { NzRadioModule } from 'ng-zorro-antd/radio';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzSwitchModule } from 'ng-zorro-antd/switch';
import { NzTagModule } from 'ng-zorro-antd/tag';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { NzTreeModule } from 'ng-zorro-antd/tree';
import { NzPopoverModule } from 'ng-zorro-antd/popover';
import { NgxEchartsModule } from 'ngx-echarts';
import { SharedModule } from '../../../modules/shared/shared.module';
import { BindImBotModalComponent } from './bind-im-bot-modal/bind-im-bot-modal.component';
import { ImBotBindInfoModalComponent } from './im-bot-bind-info-modal/im-bot-bind-info-modal.component';
import { DigitalWorkerPageComponent } from './digital-worker-page.component';
import { WorkerFormModalComponent } from './worker-form-modal/worker-form-modal.component';
import { WorkerGroupTabComponent } from './worker-group-tab/worker-group-tab.component';
import { WorkerGroupFormModalComponent } from './worker-group-form-modal/worker-group-form-modal.component';

const routes: Routes = [{ path: '', component: DigitalWorkerPageComponent }];

@NgModule({
  declarations: [
    DigitalWorkerPageComponent,
    BindImBotModalComponent,
    ImBotBindInfoModalComponent,
    WorkerFormModalComponent,
    WorkerGroupTabComponent,
    WorkerGroupFormModalComponent,
  ],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    NzButtonModule,
    NzDropDownModule,
    NzIconModule,
    NzInputModule,
    NzMenuModule,
    NzModalModule,
    NzPaginationModule,
    NzRadioModule,
    NzSelectModule,
    NzSpinModule,
    NzSwitchModule,
    NzTagModule,
    NzToolTipModule,
    NzTreeModule,
    NzPopoverModule,
    NgxEchartsModule.forRoot({ echarts: () => import('echarts') }),
    RouterModule.forChild(routes),
  ],
})
export class DigitalWorkerModule {}
