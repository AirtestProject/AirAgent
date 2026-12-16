import { Component, Inject, OnDestroy, OnInit, TemplateRef, ViewChild } from '@angular/core';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { Editor, Toolbar } from 'ngx-editor';
import { NzModalRef, NZ_MODAL_DATA } from 'ng-zorro-antd/modal';
import { NzMessageService } from 'ng-zorro-antd/message';
import { ReleaseNote, ReleaseNotesService, ReleaseNotePayload } from '../../../services/settings/release-notes.service';

export interface ReleaseNoteEditorData {
  note?: ReleaseNote;
}

interface FormState {
  version: string;
  releaseDate: Date | null;
  platform: string;
  content: string;
}

interface FormErrors {
  version?: string;
  releaseDate?: string;
  platform?: string;
  content?: string;
  general?: string;
}

@Component({
  selector: 'app-release-notes-editor',
  templateUrl: './release-notes-editor.component.html',
  styleUrls: ['./release-notes-editor.component.less'],
})
export class ReleaseNotesEditorComponent implements OnInit, OnDestroy {
  /** ngx-editor 实例 */
  editor!: Editor;

  /** 工具栏配置 */
  readonly toolbar: Toolbar = [
    ['bold', 'italic', 'underline', 'strike'],
    ['code', 'blockquote'],
    ['ordered_list', 'bullet_list'],
    [{ heading: ['h2', 'h3', 'h4'] }],
    ['link'],
    ['text_color'],
    ['align_left', 'align_center', 'align_right'],
  ];

  /** 是否编辑模式 */
  get isEdit(): boolean {
    return !!this.data?.note;
  }

  /** 发布按钮文案 */
  get publishBtnLabel(): string {
    if (this.isEdit && this.data?.note?.released) {
      return '保存';
    }
    return '发布';
  }

  /** 草稿按钮文案 */
  get draftBtnLabel(): string {
    if (this.isEdit && this.data?.note?.released) {
      return '存为草稿（下架）';
    }
    return '存为草稿';
  }

  draftLoading = false;
  publishLoading = false;

  /** 新建时的默认内容模板 */
  private readonly defaultContentTemplate = '<p><strong><span style="color: rgb(29, 118, 219);"><span style="background-color: rgb(255, 255, 255);">【新功能】</span></span></strong><span style="color: rgb(51, 65, 85);"><span style="background-color: rgb(255, 255, 255);">新功能模板</span></span></p><p><strong><span style="color: rgb(14, 138, 22);"><span style="background-color: rgb(255, 255, 255);">【优化】</span></span></strong><span style="color: rgb(51, 65, 85);"><span style="background-color: rgb(255, 255, 255);">优化模板</span></span></p><p><strong><span style="color: rgb(217, 63, 11);"><span style="background-color: rgb(255, 255, 255);">【修复】</span></span></strong><span style="color: rgb(51, 65, 85);"><span style="background-color: rgb(255, 255, 255);">修复模板</span></span></p>';

  form: FormState = {
    version: '',
    releaseDate: new Date(),
    platform: '',
    content: '',
  };

  errors: FormErrors = {};

  private destroy$ = new Subject<void>();

  constructor(
    @Inject(NZ_MODAL_DATA) public data: ReleaseNoteEditorData,
    private modalRef: NzModalRef,
    private releaseNotesService: ReleaseNotesService,
    private msg: NzMessageService
  ) {}

  ngOnInit(): void {
    this.editor = new Editor();
    if (this.data?.note) {
      const note = this.data.note;
      this.form = {
        version: note.version,
        releaseDate: note.releaseDate ? new Date(note.releaseDate) : null,
        platform: note.platform,
        content: note.content,
      };
    } else {
      // 新建时填充默认模板
      this.form.content = this.defaultContentTemplate;
    }
  }

  ngOnDestroy(): void {
    this.editor.destroy();
    this.destroy$.next();
    this.destroy$.complete();
  }

  cancel(): void {
    this.modalRef.close(false);
  }

  /** 存为草稿（released = false） */
  saveDraft(): void {
    if (!this.validate()) {
      return;
    }
    this.draftLoading = true;
    this.buildAndSubmit(false)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.msg.success('已保存为草稿');
          this.modalRef.close(true);
        },
        error: (err) => this.handleApiError(err),
        complete: () => {
          this.draftLoading = false;
        },
      });
  }

  /** 发布（released = true） */
  publishNote(): void {
    if (!this.validate()) {
      return;
    }
    this.publishLoading = true;
    this.buildAndSubmit(true)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.msg.success(this.isEdit && this.data?.note?.released ? '已保存' : '已发布');
          this.modalRef.close(true);
        },
        error: (err) => this.handleApiError(err),
        complete: () => {
          this.publishLoading = false;
        },
      });
  }

  private validate(): boolean {
    this.errors = {};
    let valid = true;
    if (!this.form.version.trim()) {
      this.errors.version = '请填写版本号';
      valid = false;
    }
    if (!this.form.releaseDate) {
      this.errors.releaseDate = '请选择发布日期';
      valid = false;
    }
    const textContent = this.form.content.replace(/<[^>]*>/g, '').trim();
    if (!textContent) {
      this.errors.content = '请填写更新日志内容';
      valid = false;
    }
    return valid;
  }

  private buildAndSubmit(released: boolean) {
    const version = this.form.version.trim();
    const payload: ReleaseNotePayload = {
      version,
      releaseDate: this.formatDate(this.form.releaseDate!),
      platform: `QA Agent 平台 ${version}`,
      content: this.form.content,
      released,
    };
    if (this.isEdit) {
      return this.releaseNotesService.patch(this.data.note!.id, payload);
    }
    return this.releaseNotesService.create(payload);
  }

  private formatDate(date: Date): string {
    const y = date.getFullYear();
    const m = String(date.getMonth() + 1).padStart(2, '0');
    const d = String(date.getDate()).padStart(2, '0');
    return `${y}-${m}-${d}`;
  }

  private handleApiError(err: any): void {
    this.draftLoading = false;
    this.publishLoading = false;
    const errData = err?.error;
    if (errData?.msg) {
      if (errData.msg.includes('版本号')) {
        this.errors.version = errData.msg;
      } else {
        this.errors.general = errData.msg;
      }
    } else {
      this.errors.general = '操作失败，请稍后重试';
    }
  }
}
