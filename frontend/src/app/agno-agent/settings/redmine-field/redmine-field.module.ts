import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule, ReactiveFormsModule } from '@angular/forms';
import { NzDatePickerModule } from 'ng-zorro-antd/date-picker';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { RedmineFieldComponent } from './redmine-field.component';

/**
 * 需求管理系统字段表单（配置默认字段 / 提单弹窗共用）。
 * Settings 与 Preview 均可独立 import，避免 Feature 互相拖拽。
 */
@NgModule({
  declarations: [RedmineFieldComponent],
  imports: [
    CommonModule,
    FormsModule,
    ReactiveFormsModule,
    NzInputModule,
    NzSelectModule,
    NzDatePickerModule,
  ],
  exports: [RedmineFieldComponent],
})
export class RedmineFieldModule {}
