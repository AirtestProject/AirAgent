import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzSwitchModule } from 'ng-zorro-antd/switch';
import { NzTableModule } from 'ng-zorro-antd/table';
import { SharedModule } from '../../../modules/shared/shared.module';
import { JwtManagerModule } from '../jwt-manager/jwt-manager.module';
import { UserPreferenceModalComponent } from './user-preference-modal.component';

/**
 * 个人偏好 Feature：用户个性化设置弹窗（快捷键 + JWT 密钥 + 悬浮球）。
 * 由壳在首次打开时动态 import（createNgModule）。
 */
@NgModule({
  declarations: [UserPreferenceModalComponent],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    JwtManagerModule,
    NzModalModule,
    NzTableModule,
    NzSwitchModule,
    NzButtonModule,
    NzIconModule,
    NzSpinModule,
  ],
  exports: [UserPreferenceModalComponent],
})
export class UserPreferenceModule {}

export { UserPreferenceModalComponent } from './user-preference-modal.component';
