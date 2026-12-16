import { Component, OnInit, ViewChild, ElementRef } from '@angular/core';
import { FieldType, FieldTypeConfig } from '@ngx-formly/core';

/**
 * 自定义 formly tag-input 类型
 * 交互：一个 input + "+"按钮固定，点击"+"将 input 内容生成 tag 放在 input 下方
 * tag 带删除 icon 可删除
 * formControl 的值为 string[] | null
 *
 * 扩展 props：
 *   - itemsType: 'integer' | 'number' | 'string' — 限定 tag 值类型
 *   - nullable: boolean — 是否允许 null（不填即留空）
 */
@Component({
  selector: 'app-formly-tag-input',
  template: `
    <div class="tag-input">
      <div class="tag-input__row">
        <input #tagInputEl class="tag-input__field form-control"
          [class.tag-input__field--error]="inputError"
          [placeholder]="props.placeholder || ''"
          (keydown.enter)="addTag($event)" />
        <button type="button" class="tag-input__add" (click)="addTagFromButton()"
          title="添加" aria-label="添加">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
            stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <line x1="12" y1="5" x2="12" y2="19"></line>
            <line x1="5" y1="12" x2="19" y2="12"></line>
          </svg>
        </button>
      </div>
      <div class="tag-input__error-msg" *ngIf="inputError">{{ inputError }}</div>
      <div class="tag-input__tags" *ngIf="tags.length > 0">
        <span class="tag-input__tag" *ngFor="let tag of tags; let i = index">
          <span class="tag-input__tag-text">{{ tag }}</span>
          <span class="tag-input__tag-remove" (click)="removeTag(i)" role="button" aria-label="删除">
            <svg width="10" height="10" viewBox="0 0 24 24" fill="none" stroke="currentColor"
              stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round">
              <line x1="18" y1="6" x2="6" y2="18"></line>
              <line x1="6" y1="6" x2="18" y2="18"></line>
            </svg>
          </span>
        </span>
      </div>
    </div>
  `,
  styles: [`
    :host {
      display: block;
      flex: 1;
      min-width: 0;
    }

    .tag-input__row {
      display: flex;
      align-items: center;
      gap: 4px;
    }

    .tag-input__field {
      flex: 1;
      min-width: 0;
    }

    .tag-input__field--error {
      border-color: var(--agent-destructive, #dc2626);
    }

    .tag-input__error-msg {
      font-size: 11px;
      color: var(--agent-destructive, #dc2626);
      margin-top: 4px;
      line-height: 1.3;
    }

    .tag-input__add {
      display: flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      width: 24px;
      height: 24px;
      border: none;
      border-radius: 6px;
      background: transparent;
      color: var(--agent-accent, #629bfd);
      cursor: pointer;
      padding: 0;
      transition: color 0.15s, background-color 0.15s;
    }

    .tag-input__add:hover:not(:disabled) {
      background: var(--agent-accent-soft, rgba(63, 111, 255, 0.08));
    }

    .tag-input__add:disabled {
      color: var(--agent-muted, #78716c);
      opacity: 0.4;
      cursor: not-allowed;
    }

    .tag-input__add:active:not(:disabled) {
      transform: scale(0.9);
    }

    .tag-input__tags {
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
      margin-top: 8px;
    }

    .tag-input__tag {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      padding: 2px 8px;
      border-radius: 999px;
      background: var(--agent-accent-soft, rgba(63, 111, 255, 0.1));
      color: var(--agent-accent, #629bfd);
      font-size: 11px;
      font-weight: 500;
      line-height: 18px;
    }

    .tag-input__tag-text {
      max-width: 120px;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }

    .tag-input__tag-remove {
      display: flex;
      align-items: center;
      justify-content: center;
      cursor: pointer;
      opacity: 0.6;
      transition: opacity 0.15s;
    }

    .tag-input__tag-remove:hover {
      opacity: 1;
    }
  `]
})
export class FormlyTagInputComponent extends FieldType<FieldTypeConfig> implements OnInit {
  @ViewChild('tagInputEl') tagInputEl!: ElementRef<HTMLInputElement>;
  tags: (string | number)[] = [];
  inputError: string | null = null;

  get itemsType(): string | undefined {
    return this.props['itemsType'];
  }

  get nullable(): boolean {
    return !!this.props['nullable'];
  }

  ngOnInit(): void {
    const val = this.formControl.value;
    this.tags = Array.isArray(val) ? [...val] : [];
  }

  private validateInput(value: string): string | null {
    const it = this.itemsType;
    if (!it) return null;
    if (it === 'integer') {
      if (!/^-?\d+$/.test(value)) {
        return '请输入整数';
      }
    } else if (it === 'number') {
      if (isNaN(Number(value)) || value.trim() === '') {
        return '请输入数字';
      }
    }
    return null;
  }

  private castInputValue(value: string): string | number {
    const it = this.itemsType;
    if (it === 'integer') {
      return parseInt(value, 10);
    }
    if (it === 'number') {
      return Number(value);
    }
    return value;
  }

  addTag(event: Event): void {
    event.preventDefault();
    const input = this.tagInputEl?.nativeElement;
    if (!input) return;
    const rawValue = input.value.trim();
    if (!rawValue) return;

    const err = this.validateInput(rawValue);
    if (err) {
      this.inputError = err;
      return;
    }
    this.inputError = null;

    const casted = this.castInputValue(rawValue);
    this.tags = [...this.tags, casted];
    input.value = '';
    this.formControl.setValue(this.tags.length > 0 ? [...this.tags] : (this.nullable ? null : []));
  }

  addTagFromButton(): void {
    const input = this.tagInputEl?.nativeElement;
    if (!input) return;
    const rawValue = input.value.trim();
    if (!rawValue) return;

    const err = this.validateInput(rawValue);
    if (err) {
      this.inputError = err;
      return;
    }
    this.inputError = null;

    const casted = this.castInputValue(rawValue);
    this.tags = [...this.tags, casted];
    input.value = '';
    this.formControl.setValue(this.tags.length > 0 ? [...this.tags] : (this.nullable ? null : []));
  }

  removeTag(index: number): void {
    this.tags = this.tags.filter((_, i) => i !== index);
    this.formControl.setValue(this.tags.length > 0 ? [...this.tags] : (this.nullable ? null : []));
  }
}
