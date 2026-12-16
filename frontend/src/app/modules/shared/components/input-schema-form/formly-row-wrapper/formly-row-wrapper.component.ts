import { Component } from '@angular/core';
import { FieldWrapper } from '@ngx-formly/core';

/**
 * 共享极简左右布局 wrapper（005-embed-composer-parity，副本沉淀自 agno-agent
 * input-schema-form/formly-row-wrapper；原声明暂留）。selector 用 app-shared-* 前缀。
 * 左边 label 固定宽度，右边 fieldComponent 占满剩余空间。
 */
@Component({
  selector: 'app-shared-formly-row-wrapper',
  template: `
    <div class="schema-row">
      <label class="schema-row__label">
        {{ props.label }}<span *ngIf="props.required" class="schema-row__required">*</span>
      </label>
      <div class="schema-row__control">
        <ng-container #fieldComponent></ng-container>
      </div>
    </div>
  `,
  styles: [`
    .schema-row {
      display: flex;
      align-items: flex-start;
      gap: 10px;
      margin-bottom: 6px;
    }

    .schema-row__label {
      width: 110px;
      flex-shrink: 0;
      font-size: 12px;
      font-weight: 500;
      color: var(--agent-primary, #0f172a);
      line-height: 1.4;
      padding-top: 5px;
      white-space: nowrap;
      margin: 0;
    }

    .schema-row__required {
      color: var(--agent-destructive, #dc2626);
      margin-left: 2px;
    }

    .schema-row__control {
      flex: 1;
      min-width: 0;
    }
  `]
})
export class SharedFormlyRowWrapperComponent extends FieldWrapper {}
