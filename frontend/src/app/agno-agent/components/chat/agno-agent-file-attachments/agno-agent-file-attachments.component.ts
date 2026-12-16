import { Component, ElementRef, ViewChild, AfterViewInit, OnDestroy } from '@angular/core';
import { AgentChatInputRefService, FileAttachment } from '../../../../services/chat/agent-chat-input-ref.service';
import { ResourcePreviewService } from '../../../../services/preview/resource-preview.service';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';

@Component({
  selector: 'app-agno-agent-file-attachments',
  templateUrl: './agno-agent-file-attachments.component.html',
  styleUrls: ['./agno-agent-file-attachments.component.less'],
})
export class AgnoAgentFileAttachmentsComponent implements AfterViewInit, OnDestroy {
  @ViewChild('scrollContainer') scrollContainer!: ElementRef<HTMLDivElement>;

  files$ = this.inputRef.files$;
  showLeftButton = false;
  showRightButton = false;

  private destroy$ = new Subject<void>();
  private resizeObserver?: ResizeObserver;
  private readonly itemWidth = 248; // 240px width + 8px gap

  constructor(
    public inputRef: AgentChatInputRefService,
    private previewService: ResourcePreviewService
  ) {}

  ngAfterViewInit(): void {
    this.files$.pipe(takeUntil(this.destroy$)).subscribe(() => {
      setTimeout(() => {
        this.checkScrollButtons();
        this.ensureResizeObserver();
      }, 0);
    });
  }

  private ensureResizeObserver(): void {
    if (!this.scrollContainer) return;
    if (this.resizeObserver) {
      this.resizeObserver.disconnect();
    }
    this.resizeObserver = new ResizeObserver(() => {
      this.checkScrollButtons();
    });
    this.resizeObserver.observe(this.scrollContainer.nativeElement);
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
    this.resizeObserver?.disconnect();
  }

  checkScrollButtons(): void {
    if (!this.scrollContainer) return;

    const container = this.scrollContainer.nativeElement;
    const scrollLeft = container.scrollLeft;
    const scrollWidth = container.scrollWidth;
    const clientWidth = container.clientWidth;

    this.showLeftButton = scrollLeft > 0;
    this.showRightButton = scrollLeft < scrollWidth - clientWidth - 1;
  }

  scrollLeft(): void {
    if (!this.scrollContainer) return;
    const container = this.scrollContainer.nativeElement;
    container.scrollBy({ left: -this.itemWidth, behavior: 'smooth' });
    setTimeout(() => this.checkScrollButtons(), 300);
  }

  scrollRight(): void {
    if (!this.scrollContainer) return;
    const container = this.scrollContainer.nativeElement;
    container.scrollBy({ left: this.itemWidth, behavior: 'smooth' });
    setTimeout(() => this.checkScrollButtons(), 300);
  }

  onScroll(): void {
    this.checkScrollButtons();
  }

  removeFile(id: string): void {
    this.inputRef.removeFile(id);
    setTimeout(() => this.checkScrollButtons(), 0);
  }

  formatFileSize(bytes: number): string {
    if (bytes === 0) return '0 Bytes';
    const k = 1024;
    const sizes = ['Bytes', 'KB', 'MB', 'GB'];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    return Math.round((bytes / Math.pow(k, i)) * 100) / 100 + ' ' + sizes[i];
  }

  isImageFile(attachment: FileAttachment): boolean {
    const type = (attachment.file.type || '').toLowerCase();
    const name = (attachment.file.name || '').toLowerCase();
    return type.startsWith('image/') || /\.(jpg|jpeg|png|gif|webp|svg|bmp|ico)$/i.test(name);
  }

  isVideoFile(type: string, fileName: string): boolean {
    if (type.startsWith('video/')) {
      return true;
    }
    const videoExtensions = ['.mp4', '.webm', '.wmv', '.flv', '.mov', '.qt', '.mpeg', '.mpg', '.3gp', '.3gpp'];
    const lowerFileName = fileName.toLowerCase();
    return videoExtensions.some((ext) => lowerFileName.endsWith(ext));
  }

  isTxtFile(attachment: FileAttachment): boolean {
    const type = (attachment.file.type || '').toLowerCase();
    const name = (attachment.file.name || '').toLowerCase();
    return type.startsWith('text/') || /\.(txt|log|md|json|xml|yml|yaml|csv|ini|cfg|conf)$/i.test(name);
  }

  getAttachmentIconPath(attachment: FileAttachment): string {
    const mimeType = (attachment.file.type || '').toLowerCase();
    const extension = this.getFileExtension(attachment.file.name);

    if (mimeType === 'application/json' || extension === 'json') {
      return 'assets/fileicon/json.png';
    }

    if (extension === 'log') {
      return 'assets/fileicon/log.png';
    }

    if (mimeType.startsWith('text/') || ['txt', 'md', 'xml', 'yml', 'yaml', 'ini', 'cfg', 'conf'].includes(extension)) {
      return 'assets/fileicon/txt.png';
    }

    if (mimeType.startsWith('image/') || ['jpg', 'jpeg', 'png', 'gif', 'webp', 'svg', 'bmp', 'ico'].includes(extension)) {
      return 'assets/fileicon/image.png';
    }

    if (
      mimeType.startsWith('video/') ||
      ['mp4', 'webm', 'wmv', 'flv', 'mov', 'qt', 'mpeg', 'mpg', '3gp', '3gpp', 'mkv'].includes(extension)
    ) {
      return 'assets/fileicon/video.png';
    }

    if (mimeType.startsWith('audio/') || ['mp3', 'wav', 'ogg', 'm4a', 'aac', 'flac', 'wma'].includes(extension)) {
      return 'assets/fileicon/audio.png';
    }

    if (mimeType === 'application/pdf' || extension === 'pdf') {
      return 'assets/fileicon/pdf.png';
    }

    if (
      mimeType === 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' ||
      mimeType === 'application/vnd.ms-excel' ||
      mimeType === 'application/vnd.ms-excel.sheet.macroenabled.12' ||
      ['xlsx', 'xlx', 'xls', 'xlsm', 'csv'].includes(extension)
    ) {
      return 'assets/fileicon/excel.png';
    }

    if (['zip', 'rar', '7z', 'tar', 'gz', 'bz2', 'xz'].includes(extension)) {
      return 'assets/fileicon/zip.png';
    }

    if (['doc', 'docx', 'wps', 'rtf', 'odt'].includes(extension)) {
      return 'assets/fileicon/word.png';
    }

    if (extension === 'psd') {
      return 'assets/fileicon/ps.svg';
    }

    if (extension === 'ai') {
      return 'assets/fileicon/ai.png';
    }

    if (extension === 'aep') {
      return 'assets/fileicon/ae.png';
    }

    if (extension === 'max') {
      return 'assets/fileicon/max.png';
    }

    return 'assets/fileicon/word.png';
  }

  private getFileExtension(fileName: string): string {
    const dotIndex = fileName.lastIndexOf('.');
    if (dotIndex < 0 || dotIndex === fileName.length - 1) {
      return '';
    }
    return fileName.slice(dotIndex + 1).toLowerCase();
  }

  onAttachmentClick(attachment: FileAttachment): void {
    if (this.isImageFile(attachment)) {
      this.previewService.openPreview(
        attachment.preview
          ? {
              name: attachment.file.name,
              size: attachment.file.size,
              type: attachment.file.type,
              url: attachment.preview,
              preview: attachment.preview,
            }
          : attachment.file
      );
    } else if (this.isVideoFile(attachment.file.type, attachment.file.name)) {
      this.previewService.openPreview(attachment.file);
    } else if (this.isTxtFile(attachment)) {
      this.previewService.openPreview(attachment.file);
    }
  }
}
