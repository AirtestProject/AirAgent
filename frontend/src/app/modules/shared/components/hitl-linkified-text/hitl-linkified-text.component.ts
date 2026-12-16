import { Component, Input, OnChanges, SimpleChanges } from '@angular/core';
import { HitlLinkSegment, splitHitlLinkSegments } from './hitl-linkify.util';

/**
 * HITL 标题/描述纯文本中的 URL 识别：单独换行、新标签页打开。
 * 仅用于描述/标题，不要套在选项 label/description 上。
 */
@Component({
  selector: 'app-hitl-linkified-text',
  template: `
    <ng-container *ngFor="let seg of segments; trackBy: trackBySeg">
      <a
        *ngIf="seg.kind === 'link'"
        class="hitl-auto-link"
        [href]="seg.href"
        target="_blank"
        rel="noopener noreferrer"
        >{{ seg.text }}</a
      >
      <ng-container *ngIf="seg.kind === 'text'">{{ seg.text }}</ng-container>
    </ng-container>
  `,
  styles: [
    `
      :host {
        display: inline;
        white-space: pre-wrap;
        word-break: break-word;
      }

      .hitl-auto-link {
        display: block;
        margin: 4px 0;
        color: var(--agent-accent, #1677ff);
        word-break: break-all;
        text-decoration: underline;
        font-weight: 500;
        line-height: 1.45;
      }

      .hitl-auto-link:hover {
        opacity: 0.85;
      }
    `,
  ],
})
export class HitlLinkifiedTextComponent implements OnChanges {
  @Input() text: string | null | undefined;

  segments: HitlLinkSegment[] = [];

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['text']) {
      this.segments = splitHitlLinkSegments(this.text);
    }
  }

  trackBySeg(index: number, seg: HitlLinkSegment): string {
    return `${seg.kind}:${index}:${seg.kind === 'link' ? seg.href : seg.text.length}`;
  }
}
