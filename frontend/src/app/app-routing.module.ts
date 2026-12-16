import { NgModule } from '@angular/core';
import { Routes, RouterModule } from '@angular/router';
import { LoginPageGuard } from './modules/permission.guard';


const routes: Routes = [
  {
    // 统一登录页：不走 LoginGuard，须置于 '' 之前。
    path: 'login',
    canActivate: [LoginPageGuard],
    loadChildren: () => import('./auth/login/login.module').then(m => m.LoginModule)
  },
  {
    path: '',
    loadChildren: () => import('./agno-agent/agno-agent.module').then(m => m.AgnoAgentModule)
  }
];

@NgModule({
  imports: [RouterModule.forRoot(routes)],
  exports: [RouterModule]
})
export class AppRoutingModule {}
