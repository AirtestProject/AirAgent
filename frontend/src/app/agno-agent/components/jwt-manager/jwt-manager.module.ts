import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzEmptyModule } from 'ng-zorro-antd/empty';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzPopoverModule } from 'ng-zorro-antd/popover';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { SharedModule } from '../../../modules/shared/shared.module';
import { JwtManagerModalComponent } from './jwt-manager-modal.component';

/**
 * JWT 密钥管理面板：内嵌于「个人偏好」窗口，由 UserPreferenceModule 引入。
 */
@NgModule({
  declarations: [JwtManagerModalComponent],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    NzButtonModule,
    NzEmptyModule,
    NzIconModule,
    NzInputModule,
    NzModalModule,
    NzPopoverModule,
    NzToolTipModule,
  ],
  exports: [JwtManagerModalComponent],
})
export class JwtManagerModule {}

export { JwtManagerModalComponent } from './jwt-manager-modal.component';
