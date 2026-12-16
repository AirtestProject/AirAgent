import { Component, Input, OnChanges, SimpleChanges } from '@angular/core';
import { DomSanitizer, SafeResourceUrl } from '@angular/platform-browser';
import { ChatMessageFile } from '@domain/chat-file';

@Component({
  selector: 'app-resource-preview-video',
  templateUrl: './resource-preview-video.component.html',
  styleUrls: ['./resource-preview-video.component.less']
})
export class ResourcePreviewVideoComponent implements OnChanges {
  @Input() file!: ChatMessageFile;

  safeVideoUrl: SafeResourceUrl | null = null;

  constructor(private sanitizer: DomSanitizer) {}

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['file']) {
      const url = this.file?.url || '';
      this.safeVideoUrl = url ? this.sanitizer.bypassSecurityTrustResourceUrl(url) : null;
    }
  }
}
