import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RouterModule, Routes } from '@angular/router';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzDatePickerModule } from 'ng-zorro-antd/date-picker';
import { NzDropDownModule } from 'ng-zorro-antd/dropdown';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzInputNumberModule } from 'ng-zorro-antd/input-number';
import { NzMenuModule } from 'ng-zorro-antd/menu';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzPaginationModule } from 'ng-zorro-antd/pagination';
import { NzRadioModule } from 'ng-zorro-antd/radio';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzTimePickerModule } from 'ng-zorro-antd/time-picker';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzSwitchModule } from 'ng-zorro-antd/switch';
import { NzTagModule } from 'ng-zorro-antd/tag';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { SharedModule } from '../../../modules/shared/shared.module';
import { SettingsFeatureModule } from '../../settings/settings.module';
import { ScheduledTaskPageComponent } from './scheduled-task-page.component';
import { ScheduledTaskFormComponent } from './scheduled-task-form/scheduled-task-form.component';
import { ResultNotifyConfigComponent } from './result-notify-config/result-notify-config.component';

const routes: Routes = [{ path: '', component: ScheduledTaskPageComponent }];

@NgModule({
  declarations: [ScheduledTaskPageComponent, ScheduledTaskFormComponent, ResultNotifyConfigComponent],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    SettingsFeatureModule,
    NzButtonModule,
    NzDatePickerModule,
    NzDropDownModule,
    NzIconModule,
    NzInputModule,
    NzInputNumberModule,
    NzMenuModule,
    NzModalModule,
    NzPaginationModule,
    NzRadioModule,
    NzSelectModule,
    NzTimePickerModule,
    NzSpinModule,
    NzSwitchModule,
    NzTagModule,
    NzToolTipModule,
    RouterModule.forChild(routes),
  ],
})
export class ScheduledTaskModule {}
