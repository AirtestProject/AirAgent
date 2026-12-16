import { Component, Input, OnChanges, OnInit, SimpleChanges } from '@angular/core';
import { ChatMessageFile } from '@domain/chat-file';

@Component({
  selector: 'app-resource-preview-txt',
  templateUrl: './resource-preview-txt.component.html',
  styleUrls: ['./resource-preview-txt.component.less']
})
export class ResourcePreviewTxtComponent implements OnInit, OnChanges {
  @Input() file!: ChatMessageFile;

  content = '';
  loading = true;
  error = '';
  private loadSeq = 0;

  ngOnInit(): void {
    this.loadContent();
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (!changes['file']) return;
    if (changes['file'].firstChange) return;
    this.loadContent();
  }

  private async loadContent(): Promise<void> {
    const seq = ++this.loadSeq;
    this.content = '';
    this.error = '';
    this.loading = true;

    if (this.file?.content != null) {
      if (seq !== this.loadSeq) return;
      this.content = this.file.content;
      this.loading = false;
      return;
    }
    const url = this.file?.url;
    if (!url) {
      if (seq !== this.loadSeq) return;
      this.loading = false;
      this.error = '无法加载文件';
      return;
    }
    try {
      const res = await fetch(url);
      if (!res.ok) throw new Error(res.statusText);
      if (seq !== this.loadSeq) return;
      this.content = await res.text();
    } catch {
      if (seq !== this.loadSeq) return;
      this.error = '无法加载文件内容';
    } finally {
      if (seq !== this.loadSeq) return;
      this.loading = false;
    }
  }
}
