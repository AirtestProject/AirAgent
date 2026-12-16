import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RouterModule, Routes } from '@angular/router';
import { NzBadgeModule } from 'ng-zorro-antd/badge';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzPaginationModule } from 'ng-zorro-antd/pagination';
import { NzRadioModule } from 'ng-zorro-antd/radio';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzSkeletonModule } from 'ng-zorro-antd/skeleton';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { SharedModule } from '../../../modules/shared/shared.module';
import { IncidentCasesModule } from '../incident-cases/incident-cases.module';
import { AdminConfigComponent } from './admin-config/admin-config.component';
import { AdminConfigProjectsComponent } from './admin-config/admin-config-projects/admin-config-projects.component';

const routes: Routes = [{ path: '', component: AdminConfigComponent }];

@NgModule({
  declarations: [AdminConfigComponent, AdminConfigProjectsComponent],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    NzBadgeModule,
    NzButtonModule,
    NzIconModule,
    NzInputModule,
    NzModalModule,
    NzPaginationModule,
    NzRadioModule,
    NzSelectModule,
    NzSkeletonModule,
    NzSpinModule,
    NzToolTipModule,
    IncidentCasesModule,
    RouterModule.forChild(routes),
  ],
})
export class SystemAdminModule {}
