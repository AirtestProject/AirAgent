import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule, ReactiveFormsModule } from '@angular/forms';
import { RouterModule, Routes } from '@angular/router';
import { FormlyModule } from '@ngx-formly/core';
import { FormlyBootstrapModule } from '@ngx-formly/bootstrap';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzCheckboxModule } from 'ng-zorro-antd/checkbox';
import { NzDropDownModule } from 'ng-zorro-antd/dropdown';
import { NzEmptyModule } from 'ng-zorro-antd/empty';
import { NzFormModule } from 'ng-zorro-antd/form';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzInputNumberModule } from 'ng-zorro-antd/input-number';
import { NzMenuModule } from 'ng-zorro-antd/menu';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzPopoverModule } from 'ng-zorro-antd/popover';
import { NzRadioModule } from 'ng-zorro-antd/radio';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { NzSkeletonModule } from 'ng-zorro-antd/skeleton';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzTagModule } from 'ng-zorro-antd/tag';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { SharedModule } from '../../../modules/shared/shared.module';
import { ensureMermaidLoaded } from '../../../shared/mermaid/ensure-mermaid';
import { AgnoAgentChatAreaComponent } from './agno-agent-chat-area/agno-agent-chat-area.component';
import { AgnoAgentChatBlankStateComponent } from './agno-agent-chat-blank-state/agno-agent-chat-blank-state.component';
import { AgnoAgentChatInputBarComponent } from './agno-agent-chat-input-bar/agno-agent-chat-input-bar.component';
import { AgnoAgentChatInputComponent } from './agno-agent-chat-input/agno-agent-chat-input.component';
import { AgnoAgentEntitySelectorComponent } from './agno-agent-entity-selector/agno-agent-entity-selector.component';
import { AgnoAgentFileAttachmentsComponent } from './agno-agent-file-attachments/agno-agent-file-attachments.component';
import { AgnoAgentModeSelectorComponent } from './agno-agent-mode-selector/agno-agent-mode-selector.component';
import { AgnoAgentQuickActionsComponent } from './agno-agent-quick-actions/agno-agent-quick-actions.component';
import { AgnoAgentWorkflowMessageFileStripComponent } from './agno-agent-workflow-message-file-strip/agno-agent-workflow-message-file-strip.component';
import { AgnoAgentWorkflowMessagesComponent } from './agno-agent-workflow-messages/agno-agent-workflow-messages.component';
import { ContextQueuePanelComponent } from './context-queue-panel/context-queue-panel.component';
import { FormlyCheckboxComponent } from './input-schema-form/formly-checkbox/formly-checkbox.component';
import { FormlyJsonTextareaComponent } from './input-schema-form/formly-json-textarea/formly-json-textarea.component';
import { FormlyRepeatComponent } from './input-schema-form/formly-repeat/formly-repeat.component';
import { FormlyRowWrapperComponent } from './input-schema-form/formly-row-wrapper/formly-row-wrapper.component';
import { FormlySelectComponent } from './input-schema-form/formly-select/formly-select.component';
import { FormlyTagInputComponent } from './input-schema-form/formly-tag-input/formly-tag-input.component';
import { InputSchemaFormComponent } from './input-schema-form/input-schema-form.component';
import { KnowledgeReviewCardComponent } from './knowledge-review-card/knowledge-review-card.component';
import { WorkflowCheckpointCardComponent } from './workflow-checkpoint-card/workflow-checkpoint-card.component';
import { WorkflowHitlPanelComponent } from './workflow-hitl-panel/workflow-hitl-panel.component';

/**
 * Chat Feature Module（B→A Phase A）
 * 默认路由 ''：聊天区 + Workflow 消息 / HITL / Context Queue / Formly。
 * 仅在进入 Chat 时 lazy 加载；逛看板/管理不再背负 Formly 与消息树。
 */
const routes: Routes = [
  {
    path: '',
    component: AgnoAgentChatAreaComponent,
    // ngx-markdown mermaid 依赖全局 mermaid；进入 Chat 前再拉 chunk（ADR-0005）
    canActivate: [() => ensureMermaidLoaded().then(() => true)],
  },
];

@NgModule({
  declarations: [
    AgnoAgentChatAreaComponent,
    AgnoAgentChatBlankStateComponent,
    AgnoAgentChatInputComponent,
    AgnoAgentChatInputBarComponent,
    AgnoAgentQuickActionsComponent,
    AgnoAgentFileAttachmentsComponent,
    AgnoAgentModeSelectorComponent,
    AgnoAgentEntitySelectorComponent,
    AgnoAgentWorkflowMessagesComponent,
    AgnoAgentWorkflowMessageFileStripComponent,
    WorkflowHitlPanelComponent,
    WorkflowCheckpointCardComponent,
    KnowledgeReviewCardComponent,
    ContextQueuePanelComponent,
    InputSchemaFormComponent,
    FormlyRepeatComponent,
    FormlyRowWrapperComponent,
    FormlyTagInputComponent,
    FormlyJsonTextareaComponent,
    FormlySelectComponent,
    FormlyCheckboxComponent,
  ],
  imports: [
    CommonModule,
    FormsModule,
    ReactiveFormsModule,
    SharedModule,
    FormlyModule.forRoot({
      types: [
        { name: 'repeat', component: FormlyRepeatComponent },
        { name: 'tag-input', component: FormlyTagInputComponent },
        { name: 'json-textarea', component: FormlyJsonTextareaComponent },
        { name: 'select', component: FormlySelectComponent },
        { name: 'checkbox', component: FormlyCheckboxComponent },
      ],
      wrappers: [{ name: 'row', component: FormlyRowWrapperComponent }],
      validationMessages: [{ name: 'required', message: '此字段为必填项' }],
    }),
    FormlyBootstrapModule,
    NzButtonModule,
    NzCheckboxModule,
    NzDropDownModule,
    NzEmptyModule,
    NzFormModule,
    NzIconModule,
    NzInputModule,
    NzInputNumberModule,
    NzMenuModule,
    NzModalModule,
    NzPopoverModule,
    NzRadioModule,
    NzSelectModule,
    NzSkeletonModule,
    NzSpinModule,
    NzTagModule,
    NzToolTipModule,
    RouterModule.forChild(routes),
  ],
  // 007-embed-conversation-view：内嵌页只读快照复用执行过程展示组件
  exports: [AgnoAgentWorkflowMessagesComponent],
})
export class ChatModule {}
