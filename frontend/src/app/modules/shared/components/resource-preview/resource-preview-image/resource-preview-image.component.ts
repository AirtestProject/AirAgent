import { Component, Input } from '@angular/core';
import { ChatMessageFile } from '@domain/chat-file';

@Component({
  selector: 'app-resource-preview-image',
  templateUrl: './resource-preview-image.component.html',
  styleUrls: ['./resource-preview-image.component.less']
})
export class ResourcePreviewImageComponent {
  @Input() file!: ChatMessageFile;

  get imageUrl(): string {
    return this.file.url || this.file.preview || '';
  }

  get imageAlt(): string {
    return this.file.name || '图片预览';
  }

  onImageError(event: Event): void {
    const img = event.target as HTMLImageElement;
    img.style.display = 'none';
  }
}
