import { NgModule } from '@angular/core';
import { CommonModule } from '@angular/common';
import { RouterModule, Routes } from '@angular/router';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { LoginPageGuard } from '../../modules/permission.guard';
import { LoginPageComponent } from './login-page.component';

const routes: Routes = [
  {
    path: '',
    component: LoginPageComponent,
    canActivate: [LoginPageGuard],
  },
];

@NgModule({
  declarations: [LoginPageComponent],
  imports: [CommonModule, NzIconModule, NzModalModule, RouterModule.forChild(routes)],
})
export class LoginModule {}
