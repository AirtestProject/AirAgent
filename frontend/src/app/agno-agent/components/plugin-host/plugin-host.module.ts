import { NgModule } from '@angular/core';
import { CommonModule } from '@angular/common';
import { RouterModule, Routes } from '@angular/router';
import { SharedModule } from '../../../modules/shared/shared.module';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { PluginHostPageComponent } from './plugin-host-page.component';

const routes: Routes = [{ path: '', component: PluginHostPageComponent }];

@NgModule({
  declarations: [PluginHostPageComponent],
  imports: [CommonModule, SharedModule, NzSpinModule, RouterModule.forChild(routes)],
})
export class PluginHostModule {}
