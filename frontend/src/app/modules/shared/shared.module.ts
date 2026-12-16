import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { FormsModule, ReactiveFormsModule } from '@angular/forms';
import { FormlyModule } from '@ngx-formly/core';
import { FormlyBootstrapModule } from '@ngx-formly/bootstrap';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzCheckboxModule } from 'ng-zorro-antd/checkbox';
import { NzIconModule } from 'ng-zorro-antd/icon';
import { NzInputModule } from 'ng-zorro-antd/input';
import { NzModalModule } from 'ng-zorro-antd/modal';
import { NzSpinModule } from 'ng-zorro-antd/spin';
import { NzToolTipModule } from 'ng-zorro-antd/tooltip';
import { MarkdownModule } from 'ngx-markdown';
import { LoadingMaskComponent } from './components/loading-mask/loading-mask.component';
import { ResourcePreviewImageComponent } from './components/resource-preview/resource-preview-image/resource-preview-image.component';
import { ResourcePreviewVideoComponent } from './components/resource-preview/resource-preview-video/resource-preview-video.component';
import { ResourcePreviewTxtComponent } from './components/resource-preview/resource-preview-txt/resource-preview-txt.component';
import { ResourcePreviewHtmlComponent } from './components/resource-preview/resource-preview-html/resource-preview-html.component';
import { ResourcePreviewFileViewerComponent } from './components/resource-preview/resource-preview-file-viewer/resource-preview-file-viewer.component';
import { AgnoEmptyStateComponent } from './components/agno-empty-state/agno-empty-state.component';
import { CreateImGroupModalComponent } from './components/create-im-group-modal/create-im-group-modal.component';
import { WorkflowToolCallCardComponent } from './components/workflow-tool-call-card/workflow-tool-call-card.component';
import { ImFloatBallComponent } from './components/im-float-ball/im-float-ball.component';
import { ChatComposerEditorComponent } from './components/chat-composer-editor/chat-composer-editor.component';
import { SlashSkillMenuComponent } from './components/slash-skill-menu/slash-skill-menu.component';
import { AtWorkerMenuComponent } from './components/at-worker-menu/at-worker-menu.component';
import { SharedInputSchemaFormComponent } from './components/input-schema-form/input-schema-form.component';
import { SharedFormlyTagInputComponent } from './components/input-schema-form/formly-tag-input/formly-tag-input.component';
import { SharedFormlyJsonTextareaComponent } from './components/input-schema-form/formly-json-textarea/formly-json-textarea.component';
import { SharedFormlyRowWrapperComponent } from './components/input-schema-form/formly-row-wrapper/formly-row-wrapper.component';
import { SharedFormlySelectComponent } from './components/input-schema-form/formly-select/formly-select.component';
import { SharedFormlyRepeatComponent } from './components/input-schema-form/formly-repeat/formly-repeat.component';
import { AgnoTooltipComponent } from './components/agno-tooltip/agno-tooltip.component';
import { AgnoMobilePopoverToggleDirective } from './directives/agno-mobile-popover-toggle/agno-mobile-popover-toggle.directive';
import { HitlLinkifiedTextComponent } from './components/hitl-linkified-text/hitl-linkified-text.component';
import { AgnoUserSearchComponent } from './components/agno-user-search/agno-user-search.component';

/**
 * 共享 UI 模块。005-embed-composer-parity 沉淀：大输入框编辑器、`/` 技能菜单、
 * `@` 员工菜单与结构化参数表单（strangler 副本，主页原声明暂留，selector 用
 * app-shared-* 前缀避免与 ChatModule 内原声明同选择器冲突）。
 * Formly 子类型经 forChild 注册（与 ChatModule.forRoot 同名注册为行为一致的副本）。
 */
@NgModule({
  declarations: [
    LoadingMaskComponent,
    ResourcePreviewImageComponent,
    ResourcePreviewVideoComponent,
    ResourcePreviewTxtComponent,
    ResourcePreviewHtmlComponent,
    ResourcePreviewFileViewerComponent,
    AgnoEmptyStateComponent,
    CreateImGroupModalComponent,
    WorkflowToolCallCardComponent,
    ImFloatBallComponent,
    ChatComposerEditorComponent,
    SlashSkillMenuComponent,
    AtWorkerMenuComponent,
    SharedInputSchemaFormComponent,
    SharedFormlyTagInputComponent,
    SharedFormlyJsonTextareaComponent,
    SharedFormlyRowWrapperComponent,
    SharedFormlySelectComponent,
    SharedFormlyRepeatComponent,
    AgnoTooltipComponent,
    AgnoMobilePopoverToggleDirective,
    HitlLinkifiedTextComponent,
    AgnoUserSearchComponent,
  ],
  imports: [
    CommonModule,
    FormsModule,
    ReactiveFormsModule,
    NzSpinModule,
    NzInputModule,
    NzIconModule,
    NzButtonModule,
    NzCheckboxModule,
    NzToolTipModule,
    NzModalModule,
    MarkdownModule,
    FormlyModule.forChild({
      types: [
        { name: 'repeat', component: SharedFormlyRepeatComponent },
        { name: 'tag-input', component: SharedFormlyTagInputComponent },
        { name: 'json-textarea', component: SharedFormlyJsonTextareaComponent },
        { name: 'select', component: SharedFormlySelectComponent },
      ],
      wrappers: [{ name: 'row', component: SharedFormlyRowWrapperComponent }],
      validationMessages: [{ name: 'required', message: '此字段为必填项' }],
    }),
    FormlyBootstrapModule,
  ],
  exports: [
    LoadingMaskComponent,
    ResourcePreviewImageComponent,
    ResourcePreviewVideoComponent,
    ResourcePreviewTxtComponent,
    ResourcePreviewHtmlComponent,
    ResourcePreviewFileViewerComponent,
    AgnoEmptyStateComponent,
    CreateImGroupModalComponent,
    WorkflowToolCallCardComponent,
    ImFloatBallComponent,
    ChatComposerEditorComponent,
    SlashSkillMenuComponent,
    AtWorkerMenuComponent,
    SharedInputSchemaFormComponent,
    AgnoTooltipComponent,
    AgnoMobilePopoverToggleDirective,
    HitlLinkifiedTextComponent,
    AgnoUserSearchComponent,
    MarkdownModule,
  ],
})
export class SharedModule {}
