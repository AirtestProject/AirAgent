import { Component, OnInit, OnDestroy, TemplateRef } from '@angular/core';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService, NzModalRef } from 'ng-zorro-antd/modal';
import { DomSanitizer, SafeHtml } from '@angular/platform-browser';
import { UserRoleService } from '../../../services/core/userRole.service';
import { VersionUpdateService } from '../../../services/settings/version-update.service';
import { ReleaseNote, ReleaseNotesService } from '../../../services/settings/release-notes.service';
import { ReleaseNotesEditorComponent } from '../release-notes-editor/release-notes-editor.component';

@Component({
  selector: 'app-agno-agent-changelog',
  templateUrl: './agno-agent-changelog.component.html',
  styleUrls: ['./agno-agent-changelog.component.less'],
})
export class AgnoAgentChangelogComponent implements OnInit, OnDestroy {
  /** 更新日志列表（从 API 获取） */
  changelogList: ReleaseNote[] = [];
  /** 更新日志加载状态 */
  changelogLoading = false;
  /** 更新日志加载错误 */
  changelogLoadError = false;
  /** 是否是系统管理员 */
  isSysAdmin = false;
  /** 删除确认弹窗 ref */
  deleteConfirmModalRef: NzModalRef | null = null;

  private destroy$ = new Subject<void>();

  constructor(
    private userRole: UserRoleService,
    private msg: NzMessageService,
    private versionUpdateService: VersionUpdateService,
    private releaseNotesService: ReleaseNotesService,
    private modal: NzModalService,
    private sanitizer: DomSanitizer
  ) {}

  ngOnInit(): void {
    this.isSysAdmin = this.userRole.isSysAdmin();
    this.versionUpdateService.markUpdateViewed();
    this.loadChangelog();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  /** 加载更新日志列表 */
  loadChangelog(): void {
    this.changelogLoading = true;
    this.changelogLoadError = false;
    this.releaseNotesService
      .getList()
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (resp) => {
          this.changelogList = resp ?? [];
          this.changelogLoading = false;
        },
        error: () => {
          this.changelogLoadError = true;
          this.changelogLoading = false;
        },
      });
  }

  /** 富文本内容安全化，防止 XSS（Angular [innerHTML] 已自动净化，此方法仅作类型转换） */
  sanitizeHtml(html: string): SafeHtml {
    return this.sanitizer.bypassSecurityTrustHtml(html ?? '');
  }

  /** 打开新建弹窗 */
  openCreateNote(): void {
    const ref = this.modal.create<ReleaseNotesEditorComponent>({
      nzTitle: '新建版本日志',
      nzContent: ReleaseNotesEditorComponent,
      nzData: { note: undefined },
      nzFooter: null,
      nzWidth: 680,
      nzCentered: true,
      nzClosable: true,
      nzMaskClosable: false,
      nzClassName: 'rn-editor-modal',
    });
    ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((saved) => {
      if (saved) {
        this.loadChangelog();
      }
    });
  }

  /** 打开编辑弹窗 */
  openEditNote(note: ReleaseNote): void {
    const ref = this.modal.create<ReleaseNotesEditorComponent>({
      nzTitle: `编辑日志 ${note.version}`,
      nzContent: ReleaseNotesEditorComponent,
      nzData: { note },
      nzFooter: null,
      nzWidth: 680,
      nzCentered: true,
      nzClosable: true,
      nzMaskClosable: false,
      nzClassName: 'rn-editor-modal',
    });
    ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((saved) => {
      if (saved) {
        this.loadChangelog();
      }
    });
  }

  /** 发布草稿 */
  publishNote(note: ReleaseNote): void {
    this.releaseNotesService
      .patch(note.id, { released: true })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (updated) => {
          const idx = this.changelogList.findIndex((n) => n.id === note.id);
          if (idx !== -1) {
            this.changelogList[idx] = updated;
          }
          this.msg.success('已发布');
        },
        error: () => this.msg.error('发布失败，请稍后重试'),
      });
  }

  /** 下架已发布版本 */
  unpublishNote(note: ReleaseNote): void {
    this.releaseNotesService
      .patch(note.id, { released: false })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (updated) => {
          const idx = this.changelogList.findIndex((n) => n.id === note.id);
          if (idx !== -1) {
            this.changelogList[idx] = updated;
          }
          this.msg.success('已下架');
        },
        error: () => this.msg.error('操作失败，请稍后重试'),
      });
  }

  /** 弹出删除确认弹窗 */
  confirmDeleteNote(note: ReleaseNote, tplRef: TemplateRef<void>): void {
    this.deleteConfirmModalRef = this.modal.create({
      nzContent: tplRef,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
      nzData: note,
    });
  }

  /** 执行删除（软删） */
  executeDeleteNote(note: ReleaseNote): void {
    this.deleteConfirmModalRef?.close();
    this.releaseNotesService
      .remove(note.id)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.changelogList = this.changelogList.filter((n) => n.id !== note.id);
          this.msg.success('已删除');
        },
        error: () => this.msg.error('删除失败，请稍后重试'),
      });
  }
}
