import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { SharedModule } from '../../../modules/shared/shared.module';
import { IncidentCaseDetailPanelComponent } from './incident-case-detail-panel.component';
import { IncidentCaseReviewPanelComponent } from './incident-case-review-panel.component';
import { IncidentCasesPageComponent } from './incident-cases-page.component';

@NgModule({
  declarations: [
    IncidentCasesPageComponent,
    IncidentCaseReviewPanelComponent,
    IncidentCaseDetailPanelComponent,
  ],
  imports: [
    CommonModule,
    FormsModule,
    SharedModule,
    NzIconModule,
    NzModalModule,
  ],
  exports: [IncidentCasesPageComponent],
})
export class IncidentCasesModule {}
