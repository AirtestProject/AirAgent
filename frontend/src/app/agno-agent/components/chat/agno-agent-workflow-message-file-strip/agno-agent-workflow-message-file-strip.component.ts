import {
  Component,
  ElementRef,
  Input,
  OnChanges,
  SimpleChanges,
  ViewChild,
  AfterViewInit
} from '@angular/core';
import { ChatMessageFile } from '@domain/chat-file';
import { ResourcePreviewService } from '../../../../services/preview/resource-preview.service';

interface FileViewModel extends ChatMessageFile {
  iconPath: string;
  isImage: boolean;
  isVideo: boolean;
  isTxt: boolean;
}

@Component({
  selector: 'app-agno-agent-workflow-message-file-strip',
  templateUrl: './agno-agent-workflow-message-file-strip.component.html',
  styleUrls: ['./agno-agent-workflow-message-file-strip.component.less']
})
export class AgnoAgentWorkflowMessageFileStripComponent implements AfterViewInit, OnChanges {
  @Input() files: ChatMessageFile[] = [];
  /** 用户消息贴右对齐容器 */
  @Input() alignEnd = false;

  @ViewChild('scrollContainer') scrollContainer!: ElementRef<HTMLDivElement>;

  showLeftButton = false;
  showRightButton = false;
  fileViewModels: FileViewModel[] = [];

  private readonly itemWidth = 248;

  constructor(private previewService: ResourcePreviewService) {}

  ngAfterViewInit(): void {
    setTimeout(() => this.checkScrollButtons(), 0);
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['files']) {
      this.updateFileViewModels();
      setTimeout(() => this.checkScrollButtons(), 0);
    }
  }

  private updateFileViewModels(): void {
    this.fileViewModels = (this.files ?? []).map(file => ({
      ...file,
      iconPath: this.getAttachmentIconPath(file),
      isImage: this.isImageFile(file),
      isVideo: this.isVideoFile(file.type, file.name),
      isTxt: this.isTxtFile(file)
    }));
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

  scrollStrip(dir: -1 | 1): void {
    if (!this.scrollContainer) return;
    this.scrollContainer.nativeElement.scrollBy({
      left: dir * this.itemWidth,
      behavior: 'smooth'
    });
    setTimeout(() => this.checkScrollButtons(), 300);
  }

  onScroll(): void {
    this.checkScrollButtons();
  }

  formatFileSize(bytes: number): string {
    if (bytes === 0) return '0 Bytes';
    const k = 1024;
    const sizes = ['Bytes', 'KB', 'MB', 'GB'];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    return `${Math.round((bytes / Math.pow(k, i)) * 100) / 100} ${sizes[i]}`;
  }

  isImageFile(file: ChatMessageFile): boolean {
    const type = (file.type || '').toLowerCase();
    const name = (file.name || '').toLowerCase();
    return type.startsWith('image/') || /\.(jpg|jpeg|png|gif|webp|svg|bmp|ico)$/i.test(name);
  }

  isVideoFile(type: string, fileName: string): boolean {
    if (type.startsWith('video/')) return true;
    const videoExtensions = ['.mp4', '.webm', '.wmv', '.flv', '.mov', '.qt', '.mpeg', '.mpg', '.3gp', '.3gpp', '.mkv'];
    return videoExtensions.some((ext) => fileName.toLowerCase().endsWith(ext));
  }

  isTxtFile(file: ChatMessageFile): boolean {
    const type = (file.type || '').toLowerCase();
    const name = (file.name || '').toLowerCase();
    return type.startsWith('text/') || /\.(txt|log|md|json|xml|yml|yaml|csv|ini|cfg|conf)$/i.test(name);
  }

  getAttachmentIconPath(file: ChatMessageFile): string {
    const mimeType = (file.type || '').toLowerCase();
    const extension = this.getFileExtension(file.name);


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
    if (mimeType.startsWith('video/') || ['mp4', 'webm', 'wmv', 'flv', 'mov', 'qt', 'mpeg', 'mpg', '3gp', '3gpp', 'mkv'].includes(extension)) {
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
    if (extension === 'psd') return 'assets/fileicon/ps.svg';
    if (extension === 'ai') return 'assets/fileicon/ai.png';
    if (extension === 'aep') return 'assets/fileicon/ae.png';
    if (extension === 'max') return 'assets/fileicon/max.png';
    return 'assets/fileicon/word.png';
  }

  private getFileExtension(fileName: string): string {
    const dotIndex = fileName.lastIndexOf('.');
    if (dotIndex < 0 || dotIndex === fileName.length - 1) return '';
    return fileName.slice(dotIndex + 1).toLowerCase();
  }

  onAttachmentClick(file: FileViewModel): void {
    if (file.isImage) {
      this.previewService.openPreview(
        file.preview
          ? { name: file.name, size: file.size, type: file.type, url: file.preview, preview: file.preview }
          : file
      );
    } else if (file.isVideo) {
      this.previewService.openPreview(file);
    } else if (file.isTxt) {
      this.previewService.openPreview(file);
    }
  }
}
