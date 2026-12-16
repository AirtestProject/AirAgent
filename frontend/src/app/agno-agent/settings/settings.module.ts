import { NzCollapseModule } from 'ng-zorro-antd/collapse';
import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule, ReactiveFormsModule } from '@angular/forms';
import { NzAutocompleteModule } from 'ng-zorro-antd/auto-complete';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzCheckboxModule } from 'ng-zorro-antd/checkbox';
import { NzDatePickerModule } from 'ng-zorro-antd/date-picker';
import { NzDropDownModule } from 'ng-zorro-antd/dropdown';
import { NzEmptyModule } from 'ng-zorro-antd/empty';
import { NzFormModule } from 'ng-zorro-antd/form';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzInputNumberModule } from 'ng-zorro-antd/input-number';
import { NzMenuModule } from 'ng-zorro-antd/menu';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzPaginationModule } from 'ng-zorro-antd/pagination';
import { NzRadioModule } from 'ng-zorro-antd/radio';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzSkeletonModule } from 'ng-zorro-antd/skeleton';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzSwitchModule } from 'ng-zorro-antd/switch';
import { NzTableModule } from 'ng-zorro-antd/table';
import { NzTabsModule } from 'ng-zorro-antd/tabs';
import { NzTagModule } from 'ng-zorro-antd/tag';
import { NzTimePickerModule } from 'ng-zorro-antd/time-picker';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { NgxEditorModule } from 'ngx-editor';
import { SharedModule } from '../../modules/shared/shared.module';
import { AgnoAgentChangelogComponent } from './agno-agent-changelog/agno-agent-changelog.component';
import { AgnoAgentConnectorConfigComponent } from './agno-agent-connector-config/agno-agent-connector-config.component';
import { AgnoAgentDeviceManagementComponent } from './agno-agent-device-management/agno-agent-device-management.component';
import { AgnoAgentHelpCenterComponent } from './agno-agent-help-center/agno-agent-help-center.component';
import { AgnoAgentHitlConfigComponent } from './agno-agent-hitl-config/agno-agent-hitl-config.component';
import { AgnoAgentKbpilotConfigComponent } from './agno-agent-kbpilot-config/agno-agent-kbpilot-config.component';
import { AgnoAgentModelConfigComponent } from './agno-agent-model-config/agno-agent-model-config.component';
import { AgnoAgentMonitorConfigComponent } from './agno-agent-monitor-config/agno-agent-monitor-config.component';
import { AgnoAgentSettingsModalComponent } from './agno-agent-settings-modal/agno-agent-settings-modal.component';
import { AgnoAgentWebhookConfigComponent } from './agno-agent-webhook-config/agno-agent-webhook-config.component';
import { AgnoAgentWebPluginConfigComponent } from './agno-agent-web-plugin-config/agno-agent-web-plugin-config.component';
import { AgnoAgentRedmineConfigComponent } from './agno-agent-redmine-config/agno-agent-redmine-config.component';
import { RedmineFieldModule } from './redmine-field/redmine-field.module';
import { PricingCardComponent } from './pricing-card/pricing-card.component';
import { ReleaseNotesEditorComponent } from './release-notes-editor/release-notes-editor.component';
import { TaskNotifyConfigComponent } from './task-notify-config/task-notify-config.component';
import { ImBotConfigComponent } from './im-bot-config/im-bot-config.component';
import { GroupConfigDialogComponent } from './im-bot-config/group-config-dialog/group-config-dialog.component';
import { ProjectRulesViewComponent } from './im-bot-config/project-rules-view/project-rules-view.component';

/**
 * Settings Feature：设置抽屉及全部配置 Tab。
 * 由壳在首次打开设置时动态 import，避免进 Chat/看板即下载整棵配置树。
 */
@NgModule({
  declarations: [
    AgnoAgentSettingsModalComponent,
    AgnoAgentDeviceManagementComponent,
    AgnoAgentHelpCenterComponent,
    AgnoAgentChangelogComponent,
    AgnoAgentKbpilotConfigComponent,
    AgnoAgentConnectorConfigComponent,
    AgnoAgentHitlConfigComponent,
    AgnoAgentWebhookConfigComponent,
    AgnoAgentWebPluginConfigComponent,
    AgnoAgentMonitorConfigComponent,
    AgnoAgentModelConfigComponent,
    AgnoAgentRedmineConfigComponent,
    PricingCardComponent,
    ReleaseNotesEditorComponent,
    TaskNotifyConfigComponent,
    ImBotConfigComponent,
    GroupConfigDialogComponent,
    ProjectRulesViewComponent,
  ],
  imports: [
    CommonModule,
    FormsModule,
    ReactiveFormsModule,
    SharedModule,
    RedmineFieldModule,
    NzCollapseModule,
    NzAutocompleteModule,
    NzButtonModule,
    NzCheckboxModule,
    NzDatePickerModule,
    NzDropDownModule,
    NzEmptyModule,
    NzFormModule,
    NzIconModule,
    NzInputModule,
    NzInputNumberModule,
    NzMenuModule,
    NzModalModule,
    NzPaginationModule,
    NzRadioModule,
    NzSelectModule,
    NzSkeletonModule,
    NzSpinModule,
    NzSwitchModule,
    NzTableModule,
    NzTabsModule,
    NzTagModule,
    NzTimePickerModule,
    NzToolTipModule,
    NgxEditorModule,
  ],
  exports: [AgnoAgentSettingsModalComponent, TaskNotifyConfigComponent],
})
export class SettingsFeatureModule {}

export { AgnoAgentSettingsModalComponent } from './agno-agent-settings-modal/agno-agent-settings-modal.component';
