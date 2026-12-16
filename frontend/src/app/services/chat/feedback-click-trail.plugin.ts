import { Injectable, Inject } from '@angular/core';
import { DOCUMENT } from '@angular/common';
import { EventManagerPlugin } from '@angular/platform-browser';
import { FeedbackActionTrailService } from './feedback-action-trail.service';

/**
 * 接管模板 `(click)` 的注册。有处理函数的点击才会进到这里；
 * document/window 上的监听是用来收起浮层的，不记。
 */
@Injectable()
export class FeedbackClickTrailPlugin extends EventManagerPlugin {
  constructor(
    @Inject(DOCUMENT) private doc: Document,
    private trail: FeedbackActionTrailService,
  ) {
    super(doc);
  }

  supports(eventName: string): boolean {
    return eventName === 'click';
  }

  addEventListener(element: HTMLElement, eventName: string, handler: Function): Function {
    const skip = this.isGlobalTarget(element);
    const listener = (event: Event | string) => {
      // '__ngUnwrap__' lets DebugNode recover the original handler.
      if (event === '__ngUnwrap__') {
        return handler(event);
      }
      if (!skip && event instanceof Event) {
        try {
          this.trail.recordClick(element, event);
        } catch {
          // 记录失败不能挡住原来的点击
        }
      }
      return handler(event);
    };
    element.addEventListener(eventName, listener as EventListener, false);
    return () => element.removeEventListener(eventName, listener as EventListener);
  }

  private isGlobalTarget(element: EventTarget): boolean {
    return element === this.doc || element === this.doc.defaultView || element === this.doc.body;
  }
}
