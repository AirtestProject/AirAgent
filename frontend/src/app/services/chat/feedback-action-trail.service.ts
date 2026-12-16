import { Injectable } from '@angular/core';
import { NavigationEnd, Router } from '@angular/router';

/** 报障快照里的一条页面操作。不包含输入内容、坐标。 */
export interface FeedbackPageAction {
  at: string;
  action: string;
  from: string;
  to?: string;
}

const QUEUE_LIMIT = 20;
const LABEL_LIMIT = 40;
/** 点击后路由往往要等状态回写，这段时间内的跳转记到刚发生的那条上 */
const NAV_ATTACH_MS = 2000;
const INTERACTIVE_SELECTOR = 'button, a, label, [role="button"], [role="tab"], [role="menuitem"], [role="option"], [role="switch"]';
const TYPING_INPUT_TYPES = new Set(['', 'text', 'search', 'password', 'email', 'number', 'url', 'tel']);

/**
 * 最近 20 条有点击处理函数的操作。只在内存里滚动，刷新即清空。
 * 报障时由快照服务抄走，平时不写盘、不进变更检测。
 */
@Injectable({
  providedIn: 'root',
})
export class FeedbackActionTrailService {
  private readonly actions: FeedbackPageAction[] = [];
  private readonly seenEvents = new WeakSet<Event>();
  private pendingAt = 0;

  constructor(private router: Router) {
    this.router.events.subscribe((event) => {
      if (!(event instanceof NavigationEnd)) return;
      this.attachDestination(event.urlAfterRedirects || event.url);
    });
  }

  recordClick(element: HTMLElement, event: Event): void {
    if (this.seenEvents.has(event)) return;
    if (isTypingField(event.target)) return;
    this.seenEvents.add(event);

    const from = this.router.url || '';
    const item: FeedbackPageAction = {
      at: new Date().toISOString(),
      action: actionLabel(element, event),
      from,
    };
    const to = linkDestination(element, from);
    if (to) item.to = to;

    this.actions.push(item);
    if (this.actions.length > QUEUE_LIMIT) {
      this.actions.shift();
    }
    this.pendingAt = item.to ? 0 : Date.now();
  }

  snapshot(): FeedbackPageAction[] {
    return this.actions.map((item) => ({ ...item }));
  }

  private attachDestination(url: string): void {
    if (!this.pendingAt || Date.now() - this.pendingAt > NAV_ATTACH_MS) {
      this.pendingAt = 0;
      return;
    }
    const last = this.actions[this.actions.length - 1];
    this.pendingAt = 0;
    if (!last || last.to || last.from === url) return;
    last.to = url;
  }
}

function isTypingField(target: EventTarget | null): boolean {
  if (!(target instanceof Element)) return false;
  const field = target.closest('textarea, [contenteditable="true"], input');
  if (!field || field.tagName === 'TEXTAREA' || field.getAttribute('contenteditable') === 'true') {
    return !!field;
  }
  const type = (field.getAttribute('type') || 'text').toLowerCase();
  return TYPING_INPUT_TYPES.has(type);
}

function actionLabel(handler: HTMLElement, event: Event): string {
  const target = event.target instanceof Element ? event.target : handler;
  const interactive = target.closest(INTERACTIVE_SELECTOR);
  const host = interactive instanceof HTMLElement ? interactive : handler;
  const aria = attributeUp(target, host, 'aria-label');
  if (aria) return clip(aria);
  const title = attributeUp(target, host, 'title');
  if (title) return clip(title);
  const text = readableText(host);
  return clip(text) || host.tagName.toLowerCase();
}

function attributeUp(from: Element, until: Element, name: string): string {
  let node: Element | null = from;
  while (node) {
    const value = node.getAttribute(name)?.replace(/\s+/g, ' ').trim();
    if (value) return value;
    if (node === until) break;
    node = node.parentElement;
  }
  return '';
}

function readableText(node: HTMLElement): string {
  if (node.childElementCount <= 8) {
    return collapse(node.textContent || '');
  }
  let seen = 0;
  for (let i = 0; i < node.children.length; i += 1) {
    seen += 1;
    if (seen > 6) break;
    const child = node.children[i];
    if (!(child instanceof HTMLElement) || child.childElementCount > 4) continue;
    const text = collapse(child.textContent || '');
    if (text) return text;
  }
  return '';
}

function linkDestination(element: HTMLElement, from: string): string | undefined {
  const href = element.closest('a[href]')?.getAttribute('href')?.trim();
  if (!href || href === '#' || href === from || href.toLowerCase().startsWith('javascript:')) {
    return undefined;
  }
  return href;
}

function collapse(value: string): string {
  return value.replace(/\s+/g, ' ').trim();
}

function clip(value: string): string {
  return value.length > LABEL_LIMIT ? `${value.slice(0, LABEL_LIMIT)}…` : value;
}
