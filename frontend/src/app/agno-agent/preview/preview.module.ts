import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzCheckboxModule } from 'ng-zorro-antd/checkbox';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzPaginationModule } from 'ng-zorro-antd/pagination';
import { NzRadioModule } from 'ng-zorro-antd/radio';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzTableModule } from 'ng-zorro-antd/table';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { SharedModule } from '../../modules/shared/shared.module';
import { RedmineFieldModule } from '../settings/redmine-field/redmine-field.module';
import { AiReportPreviewPageComponent } from './reports/ai-report-preview-page/ai-report-preview-page.component';
import { LogCheckReportComponent } from './reports/log-check-report/log-check-report.component';
import { WorkflowSubtaskPanelComponent } from './reports/workflow-subtask-panel/workflow-subtask-panel.component';
import { KnowledgeDirectoryPreviewComponent } from './knowledge-directory-preview/knowledge-directory-preview.component';
import { KnowledgeReviewPanelComponent } from './knowledge-review-panel/knowledge-review-panel.component';
import { ResourcePreviewWindowComponent } from './resource-preview-window/resource-preview-window.component';

/**
 * Preview Feature：资源预览窗及报告/知识库预览子树。
 * 由壳在首次打开预览时动态 import。
 */
@NgModule({
  declarations: [
    ResourcePreviewWindowComponent,
    WorkflowSubtaskPanelComponent,
    LogCheckReportComponent,
    AiReportPreviewPageComponent,
    KnowledgeDirectoryPreviewComponent,
    KnowledgeReviewPanelComponent,
  ],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    RedmineFieldModule,
    NzButtonModule,
    NzCheckboxModule,
    NzIconModule,
    NzInputModule,
    NzModalModule,
    NzPaginationModule,
    NzRadioModule,
    NzSpinModule,
    NzTableModule,
    NzToolTipModule,
  ],
  exports: [ResourcePreviewWindowComponent],
})
export class PreviewFeatureModule {}

export { ResourcePreviewWindowComponent } from './resource-preview-window/resource-preview-window.component';
