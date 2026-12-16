import { Component, OnInit, OnDestroy } from '@angular/core';
import { FieldType, FieldTypeConfig } from '@ngx-formly/core';
import { Subject } from 'rxjs';
import { debounceTime, distinctUntilChanged, takeUntil } from 'rxjs/operators';

/**
 * 共享 formly json-textarea 类型（005-embed-composer-parity，副本沉淀自 agno-agent
 * input-schema-form/formly-json-textarea；原声明暂留）。selector 用 app-shared-* 前缀。
 *
 * 用于 type: 'object' + additionalProperties: true 的 schema 字段：
 * - 用户输入 JSON 文本，组件自动解析为对象存入 formControl
 * - 解析失败时显示红色错误提示，不更新 formControl
 * - 空文本 → formControl 值为 null
 */
@Component({
  selector: 'app-shared-formly-json-textarea',
  template: `
    <div class="json-textarea">
      <textarea
        class="json-textarea__field"
        [class.json-textarea__field--error]="parseError"
        [placeholder]="effectivePlaceholder"
        [value]="textValue"
        (input)="onTextChange($event)"></textarea>
      <div class="json-textarea__error" *ngIf="parseError">{{ parseError }}</div>
    </div>
  `,
  styles: [`
    :host {
      display: block;
      flex: 1;
      min-width: 0;
    }

    .json-textarea__field {
      width: 100%;
      min-height: 72px;
      padding: 8px 12px;
      border: 1px solid var(--agent-border-light, #e5e7eb);
      border-radius: 6px;
      background: var(--agent-bg, #ffffff);
      color: var(--agent-primary, #0f172a);
      font-size: 13px;
      font-family: var(--agent-font-mono, 'SF Mono', 'Menlo', monospace);
      line-height: 1.5;
      resize: vertical;
      outline: none;
      transition: border-color 0.15s;
    }

    .json-textarea__field:focus {
      border-color: var(--agent-accent, #629bfd);
      box-shadow: 0 0 0 2px var(--agent-accent-soft, rgba(63, 111, 255, 0.12));
    }

    .json-textarea__field--error {
      border-color: var(--agent-destructive, #dc2626);
    }

    .json-textarea__field--error:focus {
      box-shadow: 0 0 0 2px rgba(220, 38, 38, 0.12);
    }

    .json-textarea__error {
      font-size: 11px;
      color: var(--agent-destructive, #dc2626);
      margin-top: 4px;
      line-height: 1.3;
    }
  `]
})
export class SharedFormlyJsonTextareaComponent extends FieldType<FieldTypeConfig> implements OnInit, OnDestroy {
  textValue = '';
  parseError: string | null = null;
  private destroy$ = new Subject<void>();
  private updatingFromControl = false;

  get effectivePlaceholder(): string {
    return this.props.placeholder || '输入 JSON 对象，如 {"key": "value"}';
  }

  get nullable(): boolean {
    return !!this.props['nullable'];
  }

  ngOnInit(): void {
    this.syncTextFromControl();
    this.formControl.valueChanges
      .pipe(takeUntil(this.destroy$), distinctUntilChanged(), debounceTime(0))
      .subscribe(() => {
        if (!this.updatingFromControl) {
          this.syncTextFromControl();
        }
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  private syncTextFromControl(): void {
    const val = this.formControl.value;
    if (val === null || val === undefined || (typeof val === 'object' && Object.keys(val).length === 0)) {
      this.textValue = '';
      this.parseError = null;
    } else if (typeof val === 'object') {
      try {
        this.textValue = JSON.stringify(val, null, 2);
        this.parseError = null;
      } catch {
        this.textValue = '';
      }
    } else {
      this.textValue = String(val);
    }
  }

  onTextChange(event: Event): void {
    const raw = (event.target as HTMLTextAreaElement).value;
    this.textValue = raw;
    const trimmed = raw.trim();

    if (!trimmed) {
      this.parseError = null;
      this.updatingFromControl = true;
      this.formControl.setValue(this.nullable ? null : {});
      this.updatingFromControl = false;
      return;
    }

    try {
      const parsed = JSON.parse(trimmed);
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
        this.parseError = '请输入有效的 JSON 对象（不能是数组或基本类型）';
        return;
      }
      this.parseError = null;
      this.updatingFromControl = true;
      this.formControl.setValue(parsed);
      this.updatingFromControl = false;
    } catch (e) {
      this.parseError = 'JSON 格式错误：' + (e instanceof Error ? e.message : '无法解析');
    }
  }
}
