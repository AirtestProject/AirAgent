import { ChangeDetectionStrategy, ChangeDetectorRef, Component, ElementRef, OnDestroy, ViewChild, inject } from '@angular/core';
import { Router } from '@angular/router';
import { of, Subject } from 'rxjs';
import { catchError, finalize, switchMap, takeUntil, tap } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { AgentWsStreamService, WsUploadedFile } from '../../../../services/chat/agent-ws-stream.service';
import {
  FEEDBACK_SNAPSHOT_DIR,
  FEEDBACK_SNAPSHOT_GROUP,
  FeedbackSnapshotCacheService,
  FeedbackSnapshotPageContext,
  resolveFeedbackEnv,
} from '../../../../services/chat/feedback-snapshot-cache.service';
import { FileUploadService } from '../../../../services/chat/file-upload.service';
import { MultiAgentService } from '../../../../services/chat/multiAgentService';
import { S3BrowserService } from '../../../../services/core/s3-browser.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { ResourcePreviewService } from '../../../../services/preview/resource-preview.service';
import { toSessionKey } from '../../../store/session-stream.types';
import { WorkflowStreamStore } from '../../../store/workflow-stream.store';

/**
 * 报障模式总开关（仅开发改代码）：
 * - true：展示「自动排查」勾选；勾选走 AI 排查，取消勾选只发 Im
 * - false：普通报障（仅 POST /agent/user-feedback 发 Im 通知），无 UI 勾选
 */
const FEEDBACK_AI_ASSIST_ENABLED = true;
/** 一键报障 Im 通知（POST /agent/user-feedback） */
const FEEDBACK_IM_NOTIFY_ENABLED = true;

const IMAGE_ACCEPT = 'image/png,image/jpeg,image/gif,image/webp,image/bmp,image/heic,image/heif,image/svg+xml';
const IMAGE_NAME_RE = /\.(png|jpe?g|gif|webp|bmp|heic|heif|svg)$/i;

interface FeedbackImageAttachment {
  id: string;
  file: File;
  preview?: string;
  sizeLabel: string;
  uploadProgress: number;
  uploadState: 'uploading' | 'uploaded' | 'failed';
  uploadedFile?: WsUploadedFile;
}

function isFeedbackImage(file: File): boolean {
  const type = (file.type || '').toLowerCase();
  if (type.startsWith('image/')) return true;
  return IMAGE_NAME_RE.test(file.name || '');
}

function formatFileSize(bytes: number): string {
  if (!bytes) return '0 B';
  const k = 1024;
  const sizes = ['B', 'KB', 'MB', 'GB'];
  const i = Math.min(sizes.length - 1, Math.floor(Math.log(bytes) / Math.log(k)));
  return `${Math.round((bytes / Math.pow(k, i)) * 100) / 100} ${sizes[i]}`;
}

@Component({
  selector: 'app-feedback-float',
  templateUrl: './feedback-float.component.html',
  styleUrls: ['./feedback-float.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class FeedbackFloatComponent implements OnDestroy {
  @ViewChild('imageInput') imageInputRef?: ElementRef<HTMLInputElement>;

  panelOpen = false;
  draft = '';
  /** UI「自动排查」：默认勾选；取消则只发 Im 通知 */
  autoDiagnose = true;
  isMobileLayout = false;
  images: FeedbackImageAttachment[] = [];
  hasUploadingImages = false;
  readonly imageAccept = IMAGE_ACCEPT;
  readonly aiAssistEnabled = FEEDBACK_AI_ASSIST_ENABLED;
  readonly panelTitle = FEEDBACK_AI_ASSIST_ENABLED ? 'QA Agent用户小助手' : '问题报障';
  readonly panelHint = '描述遇到的问题，可上传或粘贴截图';
  readonly panelPlaceholder = '请描述您遇到的问题';
  private sending = false;
  private destroy$ = new Subject<void>();
  private workflowStreamStore = inject(WorkflowStreamStore);
  private mobileMediaQuery?: MediaQueryList;
  private mobileMediaListener?: (event: MediaQueryListEvent) => void;

  constructor(
    private router: Router,
    private chatState: AgentChatStateService,
    private userRole: UserRoleService,
    private feedbackSnapshotCache: FeedbackSnapshotCacheService,
    private agentWs: AgentWsStreamService,
    private multiAgent: MultiAgentService,
    private s3Browser: S3BrowserService,
    private fileUpload: FileUploadService,
    private previewService: ResourcePreviewService,
    private message: NzMessageService,
    private cdr: ChangeDetectorRef,
  ) {
    this.mobileMediaQuery = window.matchMedia(MOBILE_MEDIA_QUERY);
    this.isMobileLayout = this.mobileMediaQuery.matches;
    this.mobileMediaListener = (event: MediaQueryListEvent) => {
      this.isMobileLayout = event.matches;
      this.cdr.markForCheck();
    };
    this.mobileMediaQuery.addEventListener('change', this.mobileMediaListener);
  }

  ngOnDestroy(): void {
    this.mobileMediaQuery?.removeEventListener('change', this.mobileMediaListener!);
    this.destroy$.next();
    this.destroy$.complete();
  }

  togglePanel(): void {
    this.panelOpen = !this.panelOpen;
  }

  closePanel(): void {
    this.panelOpen = false;
  }

  triggerImageSelect(): void {
    this.imageInputRef?.nativeElement.click();
  }

  onImageSelected(event: Event): void {
    const input = event.target as HTMLInputElement;
    if (input.files?.length) {
      this.addImages(Array.from(input.files));
      input.value = '';
    }
  }

  onPaste(event: ClipboardEvent): void {
    const files = this.extractClipboardFiles(event.clipboardData);
    if (!files.length) return;
    const images = files.filter(isFeedbackImage);
    if (!images.length) {
      this.message.warning('报障仅支持上传图片');
      event.preventDefault();
      return;
    }
    event.preventDefault();
    this.addImages(images);
  }

  removeImage(id: string): void {
    this.images = this.images.filter((item) => item.id !== id);
    this.syncUploadFlag();
  }

  openImagePreview(item: FeedbackImageAttachment): void {
    this.previewService.openPreview(
      item.preview
        ? {
            name: item.file.name,
            size: item.file.size,
            type: item.file.type,
            url: item.preview,
            preview: item.preview,
          }
        : item.file,
    );
  }

  sendReport(): void {
    if (this.sending) return;
    const content = this.draft.trim();
    if (!content) return;
    if (this.hasUploadingImages) {
      this.message.warning('图片上传中，请稍候');
      return;
    }
    const onChatPage = this.isChatPage();
    const sessionId = onChatPage ? (this.chatState.getState().sessionId ?? '').trim() : '';
    const groupName = this.userRole.getSelectTeam() || undefined;
    const uploadedImages = this.images
      .filter((item) => item.uploadState === 'uploaded' && item.uploadedFile?.url)
      .map((item) => item.uploadedFile!);
    const imageUrls = uploadedImages.map((item) => item.url);

    this.draft = '';
    this.images = [];
    this.hasUploadingImages = false;
    this.panelOpen = false;
    this.sending = true;
    this.cdr.markForCheck();

    if (!FEEDBACK_AI_ASSIST_ENABLED || !this.autoDiagnose) {
      this.sendNormalFeedback(content, sessionId, groupName, imageUrls);
      return;
    }

    this.sendAiAssistFeedback(content, sessionId, groupName, imageUrls, uploadedImages);
  }

  /** 普通报障：只走 /agent/user-feedback（Im 通知），不上传快照、不拉排查会话 */
  private sendNormalFeedback(
    content: string,
    sessionId: string,
    groupName: string | undefined,
    imageUrls: string[],
  ): void {
    if (!FEEDBACK_IM_NOTIFY_ENABLED) {
      this.sending = false;
      this.message.success('报障已提交');
      return;
    }
    this.multiAgent.submitUserFeedback(content, sessionId || undefined, groupName, undefined, imageUrls).pipe(
      finalize(() => {
        this.sending = false;
      }),
      takeUntil(this.destroy$),
    ).subscribe({
      next: () => {
        this.message.success('报障已提交');
      },
      error: () => {
        this.message.error('报障提交失败');
      },
    });
  }

  /** 上传快照 → Im 通知 → 发起排查会话 */
  private sendAiAssistFeedback(
    content: string,
    sessionId: string,
    groupName: string | undefined,
    imageUrls: string[],
    uploadedImages: WsUploadedFile[],
  ): void {
    const timeline = sessionId
      ? (this.workflowStreamStore.workflowBySession()[toSessionKey(sessionId)] ?? [])
      : null;
    const page = this.readPageContext();
    const file = this.feedbackSnapshotCache.toSnapshotFile(sessionId, groupName, content, timeline, page);
    let snapshotSaved = false;

    this.s3Browser.mkdir(FEEDBACK_SNAPSHOT_GROUP, FEEDBACK_SNAPSHOT_DIR, 'group').pipe(
      catchError(() => of(null)),
      switchMap(() => this.s3Browser.uploadFile(FEEDBACK_SNAPSHOT_GROUP, file, FEEDBACK_SNAPSHOT_DIR, 'group')),
      tap(() => {
        snapshotSaved = true;
      }),
      catchError(() => of(null)),
      switchMap(() =>
        FEEDBACK_IM_NOTIFY_ENABLED
          ? this.multiAgent.submitUserFeedback(content, sessionId || undefined, groupName, file.name, imageUrls).pipe(
              catchError(() => of(null)),
            )
          : of(null),
      ),
      finalize(() => {
        this.sending = false;
      }),
      takeUntil(this.destroy$),
    ).subscribe({
      next: () => {
        const taskText = `${content} filename:${file.name},env:${resolveFeedbackEnv()}`;
        this.agentWs.startFeedbackDiagnosisSession(taskText, uploadedImages);
        if (!snapshotSaved) {
          this.message.warning('快照保存失败，已发起排查');
          return;
        }
        this.message.success('已发起报障排查');
      },
      error: () => {
        this.message.error('排查会话发起失败');
      },
    });
  }

  private addImages(files: File[]): void {
    const images = files.filter(isFeedbackImage);
    if (images.length < files.length) {
      this.message.warning('报障仅支持上传图片');
    }
    if (!images.length) return;

    const added: FeedbackImageAttachment[] = images.map((file) => ({
      id: `${Date.now()}-${Math.random().toString(36).slice(2, 9)}`,
      file,
      sizeLabel: formatFileSize(file.size),
      uploadProgress: 0,
      uploadState: 'uploading' as const,
    }));
    this.images = [...this.images, ...added];
    this.syncUploadFlag();

    for (const item of added) {
      const reader = new FileReader();
      reader.onload = (e) => {
        item.preview = e.target?.result as string;
        this.images = [...this.images];
        this.cdr.markForCheck();
      };
      reader.readAsDataURL(item.file);
      void this.uploadImage(item);
    }
  }

  private async uploadImage(item: FeedbackImageAttachment): Promise<void> {
    try {
      const result = await this.fileUpload.uploadFile(item.file, (pct) => {
        item.uploadProgress = pct;
        this.images = [...this.images];
        this.cdr.markForCheck();
      });
      item.uploadState = 'uploaded';
      item.uploadProgress = 100;
      if (result.uploadBody?.url) {
        item.uploadedFile = {
          url: result.uploadBody.url,
          name: item.file.name,
          type: item.file.type || result.uploadBody.mime || 'image/png',
          size: result.uploadBody.fsize ?? item.file.size,
        };
      } else {
        item.uploadState = 'failed';
      }
    } catch {
      item.uploadState = 'failed';
      item.uploadProgress = 0;
    }
    this.images = [...this.images];
    this.syncUploadFlag();
  }

  private extractClipboardFiles(cd: DataTransfer | null): File[] {
    if (!cd) return [];
    if (cd.files?.length) {
      return Array.from(cd.files);
    }
    const out: File[] = [];
    if (cd.items) {
      for (let i = 0; i < cd.items.length; i++) {
        const item = cd.items[i];
        if (item.kind === 'file') {
          const file = item.getAsFile();
          if (file) out.push(file);
        }
      }
    }
    return out;
  }

  private syncUploadFlag(): void {
    this.hasUploadingImages = this.images.some((item) => item.uploadState === 'uploading');
    this.cdr.markForCheck();
  }

  private isChatPage(): boolean {
    const path = this.router.url.split('?')[0];
    return path === '/' || path === '';
  }

  private readPageContext(): FeedbackSnapshotPageContext {
    const info = (this.userRole.userInfo ?? {}) as {
      id?: unknown;
      username?: unknown;
      lastName?: unknown;
      name?: unknown;
    };
    const username = typeof info.username === 'string' ? info.username : '';
    const lastName = typeof info.lastName === 'string' ? info.lastName : '';
    const name = typeof info.name === 'string' ? info.name : '';
    return {
      pageUrl: this.router.url,
      user: {
        id: typeof info.id === 'number' ? info.id : null,
        username,
        displayName: lastName || name || username,
      },
    };
  }
}
