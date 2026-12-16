import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  Input,
  OnDestroy,
  ViewEncapsulation,
} from '@angular/core';
import { WorkflowToolCallImage, WorkflowToolCallItem } from '@domain/workflow';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { S3BrowserService } from '../../../../services/core/s3-browser.service';
import { ReplayImageCacheService } from '../../../../services/chat/replay-image-cache.service';

@Component({
  selector: 'app-workflow-tool-call-card',
  templateUrl: './workflow-tool-call-card.component.html',
  styleUrls: ['./workflow-tool-call-card.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
  encapsulation: ViewEncapsulation.None,
  host: { class: 'workflow-tool-call-card-host' },
})
export class WorkflowToolCallCardComponent implements OnDestroy {
  @Input() item!: WorkflowToolCallItem;
  /**
   * 可选：覆盖 ToolResult 展示文案（如子任务已剥离 images 的 stripped result）。
   * 不传则对 item.result 做 JSON pretty-print。
   */
  @Input() resultDisplay: string | null | undefined;
  /** 是否渲染结果图片（主会话一般无图；子任务开启） */
  @Input() enableImages = false;

  expanded = false;
  copiedState: Record<string, boolean> = {};
  previewImageSrc: string | null = null;
  imageLoadState: Record<string, 'loading' | 'error' | 'loaded'> = {};

  private resolvingImageIds = new Set<string>();
  private copyFeedbackTimers: Record<string, number> = {};

  constructor(
    private chatState: AgentChatStateService,
    private s3BrowserService: S3BrowserService,
    private replayImageCache: ReplayImageCacheService,
    private cdr: ChangeDetectorRef,
  ) {}

  ngOnDestroy(): void {
    Object.values(this.copyFeedbackTimers).forEach((t) => clearTimeout(t));
  }

  get displayResult(): string {
    if (this.resultDisplay != null && this.resultDisplay !== '') {
      return this.formatToolResult(this.resultDisplay);
    }
    return this.formatToolResult(this.item?.result ?? '');
  }

  toggle(): void {
    if (this.item?.status !== 'completed') return;
    this.expanded = !this.expanded;
  }

  formatToolResult(raw: string): string {
    if (!raw) return raw;
    try {
      return JSON.stringify(JSON.parse(raw), null, 2);
    } catch {
      return raw;
    }
  }

  async copyText(value: string, feedbackKey: string): Promise<void> {
    const text = value ?? '';
    let copied = false;
    try {
      if (navigator?.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
        copied = true;
      }
    } catch {
      // fallback below
    }
    if (!copied) {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.style.cssText = 'position:fixed;left:-9999px';
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      copied = document.execCommand('copy');
      document.body.removeChild(ta);
    }
    if (copied && feedbackKey) {
      this.copiedState = { ...this.copiedState, [feedbackKey]: true };
      const old = this.copyFeedbackTimers[feedbackKey];
      if (old) clearTimeout(old);
      this.copyFeedbackTimers[feedbackKey] = window.setTimeout(() => {
        this.copiedState = { ...this.copiedState, [feedbackKey]: false };
        delete this.copyFeedbackTimers[feedbackKey];
        this.cdr.markForCheck();
      }, 1200);
      this.cdr.markForCheck();
    }
  }

  /** 一键复制本条 ToolCall 全部字段为 JSON */
  copyAll(): void {
    const tc = this.item;
    if (!tc) return;
    const resultRaw =
      this.resultDisplay != null && this.resultDisplay !== ''
        ? this.resultDisplay
        : (tc.result ?? '');
    const payload = {
      toolName: tc.toolName ?? '',
      toolArgs: this.parseJsonOrRaw(tc.toolArgs ?? ''),
      toolMetrics: tc.metricsDuration ?? '',
      toolResult: this.parseJsonOrRaw(resultRaw),
    };
    void this.copyText(JSON.stringify(payload, null, 2), `${tc.toolCallId}-all`);
  }

  private parseJsonOrRaw(raw: string): unknown {
    if (!raw) return '';
    try {
      return JSON.parse(raw);
    } catch {
      return raw;
    }
  }

  getImageSrc(img: WorkflowToolCallImage): string | null {
    if (img.resolvedUrl) return img.resolvedUrl;
    if (img.url && img.source === 'url') return img.url;
    if (img.contentOmitted && !img.content) {
      this.hydrateOmittedImage(img);
      return img.resolvedUrl ?? null;
    }
    if (img.content) {
      const dataUrl = this.toBase64Src(img);
      img.resolvedUrl = dataUrl;
      return dataUrl;
    }
    if (img.filepath && (img.source === 'workspace' || !img.source)) {
      this.resolveWorkspaceImage(img);
      return null;
    }
    if (img.url && img.source === 'workspace') {
      this.resolveWorkspaceImage(img);
      return null;
    }
    return null;
  }

  openImagePreview(img: WorkflowToolCallImage): void {
    const src = this.getImageSrc(img);
    if (src) this.previewImageSrc = src;
  }

  closeImagePreview(): void {
    this.previewImageSrc = null;
  }

  onImageError(img: WorkflowToolCallImage): void {
    const wsPath = img.filepath || img.url;
    if (img.resolvedUrl && wsPath) {
      const groupName = this.chatState.getState().activeSessionGroup;
      if (groupName) {
        this.s3BrowserService.clearWorkspaceImageUrlCache(
          groupName,
          wsPath,
          img.altText === 'workspace_personal' ? 'personal' : 'group',
        );
      }
      img.resolvedUrl = undefined;
      img.resolveError = false;
      this.imageLoadState[img.id] = 'loading';
      this.cdr.markForCheck();
      this.resolveWorkspaceImage(img);
    } else {
      this.imageLoadState[img.id] = 'error';
      this.cdr.markForCheck();
    }
  }

  private hydrateOmittedImage(img: WorkflowToolCallImage): void {
    const imageId = img.id || '';
    if (this.resolvingImageIds.has(imageId)) return;
    this.resolvingImageIds.add(imageId);
    this.imageLoadState[imageId] = 'loading';
    this.cdr.markForCheck();
    const tc = this.item;
    void this.replayImageCache.get(tc?.taskRunId ?? '', tc?.toolCallId ?? '', imageId).then((blob) => {
      if (!blob) {
        img.resolveError = true;
        this.imageLoadState[imageId] = 'error';
        this.resolvingImageIds.delete(imageId);
        this.cdr.markForCheck();
        return;
      }
      img.mimeType = blob.mimeType || img.mimeType;
      img.contentOmitted = false;
      img.resolvedUrl = this.toBase64Src({ ...img, content: blob.content });
      this.imageLoadState[imageId] = 'loaded';
      this.resolvingImageIds.delete(imageId);
      this.cdr.markForCheck();
    }).catch(() => {
      img.resolveError = true;
      this.imageLoadState[imageId] = 'error';
      this.resolvingImageIds.delete(imageId);
      this.cdr.markForCheck();
    });
  }

  private toBase64Src(img: WorkflowToolCallImage): string {
    const raw = img.content!;
    if (raw.startsWith('data:image')) return raw;
    const decoded = atob(raw);
    if (decoded.startsWith('data:image')) return decoded;
    return `data:${img.mimeType || 'image/png'};base64,${decoded}`;
  }

  private resolveWorkspaceImage(img: WorkflowToolCallImage): void {
    const wsPath = img.filepath || img.url;
    if (img.resolvedUrl || img.resolveError || !wsPath) return;
    if (this.resolvingImageIds.has(img.id)) return;

    const groupName = this.chatState.getState().activeSessionGroup;
    if (!groupName) {
      img.resolveError = true;
      this.imageLoadState[img.id] = 'error';
      this.cdr.markForCheck();
      return;
    }

    const root = img.altText === 'workspace_personal' ? 'personal' : 'group';
    this.resolvingImageIds.add(img.id);
    this.imageLoadState[img.id] = 'loading';
    this.cdr.markForCheck();

    this.s3BrowserService
      .resolveWorkspaceImageUrl(groupName, wsPath, root)
      .then((resolvedUrl) => {
        img.resolvedUrl = resolvedUrl;
        this.imageLoadState[img.id] = 'loaded';
        this.resolvingImageIds.delete(img.id);
        this.cdr.markForCheck();
      })
      .catch(() => {
        img.resolveError = true;
        this.imageLoadState[img.id] = 'error';
        this.resolvingImageIds.delete(img.id);
        this.cdr.markForCheck();
      });
  }
}
