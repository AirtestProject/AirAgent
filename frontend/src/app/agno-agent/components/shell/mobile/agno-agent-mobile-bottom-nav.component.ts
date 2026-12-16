import { Component, EventEmitter, Input, Output } from '@angular/core';
import { getAppFeatures } from '@config/app.config.helpers';

export type MobileNavKey =
  | 'chat'
  | 'task-dashboard'
  | 'test'
  | 'dw'
  | 'scheduled-task'
  | 'data-dashboard'
  | 'plugin';

export interface MobileNavItem {
  key: MobileNavKey;
  label: string;
  iconSrc?: string;
  iconClass?: string;
  path: string;
}

@Component({
  selector: 'app-agno-agent-mobile-bottom-nav',
  templateUrl: './agno-agent-mobile-bottom-nav.component.html',
  styleUrls: ['./agno-agent-mobile-bottom-nav.component.less'],
})
export class AgnoAgentMobileBottomNavComponent {
  @Input() activeKey: MobileNavKey | null = null;
  @Output() navigate = new EventEmitter<MobileNavKey>();

  readonly features = getAppFeatures();
  moreOpen = false;

  private readonly allItems: MobileNavItem[] = [
    { key: 'chat', label: '会话', iconSrc: 'assets/homepage/1.svg', path: '/' },
    { key: 'task-dashboard', label: '任务大盘', iconSrc: 'assets/homepage/2.svg', path: '/task-dashboard' },
    { key: 'test', label: '测试报告', iconClass: 'ph ph-list-checks', path: '/test-task-list' },
    { key: 'dw', label: '数字员工', iconSrc: 'assets/homepage/3.svg', path: '/digital-worker' },
    { key: 'scheduled-task', label: '定时任务', iconSrc: 'assets/homepage/4.svg', path: '/scheduled-task' },
    { key: 'data-dashboard', label: '数据看板', iconSrc: 'assets/homepage/5.svg', path: '/data-dashboard' },
    { key: 'plugin', label: 'Web 插件', iconClass: 'ph ph-plug', path: '/plugin' },
  ];

  get visibleItems(): MobileNavItem[] {
    return this.allItems.filter((item) => {
      switch (item.key) {
        case 'chat':
          return this.features.chat;
        case 'task-dashboard':
          return this.features.taskDashboard;
        case 'test':
          return this.features.testReport;
        case 'dw':
          return this.features.digitalWorker;
        case 'scheduled-task':
          return this.features.scheduledTask;
        case 'data-dashboard':
          return this.features.dataDashboard;
        case 'plugin':
          return this.features.webPlugin;
        default:
          return false;
      }
    });
  }

  get primaryItems(): MobileNavItem[] {
    const items = this.visibleItems;
    if (items.length <= 5) {
      return items;
    }
    return items.slice(0, 4);
  }

  get overflowItems(): MobileNavItem[] {
    const items = this.visibleItems;
    if (items.length <= 5) {
      return [];
    }
    return items.slice(4);
  }

  get showMore(): boolean {
    return this.overflowItems.length > 0;
  }

  get moreActive(): boolean {
    const active = this.activeKey;
    if (!active) {
      return false;
    }
    return this.overflowItems.some((item) => item.key === active);
  }

  onItemClick(item: MobileNavItem): void {
    this.moreOpen = false;
    this.navigate.emit(item.key);
  }

  toggleMore(event: Event): void {
    event.stopPropagation();
    this.moreOpen = !this.moreOpen;
  }

  closeMore(): void {
    this.moreOpen = false;
  }

  trackByKey(_: number, item: MobileNavItem): string {
    return item.key;
  }
}
