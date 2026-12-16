import { ChangeDetectionStrategy, Component, Input } from '@angular/core';
import { MindNode } from '../device-execution-plan.types';
import { MindTreeExpandedState } from '../mind-tree-expanded-state';

/**
 * 思维导图节点（递归）
 *
 * 设计要点：
 * - 节点 expanded 状态由 MindTreeExpandedState（组件级 provider）管理，
 *   不再直接 mutate node 对象 → 切换用例 / 数据刷新时原始树保持纯净
 * - 不同 level 通过 ngClass 切样式，叶子节点根据 status 标红/标绿
 * - 连线用 CSS 伪元素画 L 形折线，不依赖 SVG / JS 计算坐标
 * - description / assertion 通过 nz-tooltip 展示（仅当节点有数据时）
 */
@Component({
  selector: 'app-mind-tree-node',
  templateUrl: './mind-tree-node.component.html',
  styleUrls: ['./mind-tree-node.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class MindTreeNodeComponent {
  @Input() node!: MindNode;

  /** 是否为根节点（根节点不绘制左侧连线） */
  @Input() isRoot = false;

  constructor(private treeState: MindTreeExpandedState) {}

  get hasChildren(): boolean {
    return !!this.node.children?.length;
  }

  /** 节点默认展开（无显式 expanded:false） */
  private get defaultExpanded(): boolean {
    return this.node.expanded !== false;
  }

  /**
   * 节点是否展开（读取 treeState.signal，OnPush 自动响应）
   *
   * 这是 getter 而不是普通方法 — 模板中 `{{ isExpanded }}` / `[ngClass]` 形式访问，
   * Angular 会在 CD 时调用 getter，getter 内部读 signal 自动注册依赖
   */
  get isExpanded(): boolean {
    return this.treeState.isExpanded(this.node.id, this.defaultExpanded);
  }

  get nodeClasses(): Record<string, boolean> {
    return {
      'mind-node--root': this.isRoot,
      [`mind-node--lvl-${this.node.level}`]: true,
      [`mind-node--status-${this.node.status}`]: !!this.node.status,
      'mind-node--has-children': this.hasChildren,
      'mind-node--collapsed': this.hasChildren && !this.isExpanded,
    };
  }

  toggleExpand(event: Event): void {
    event.stopPropagation();
    if (!this.hasChildren) return;
    this.treeState.toggle(this.node.id, this.defaultExpanded);
  }

  /**
   * 空格键展开/折叠 — 需要 preventDefault 防止页面滚动
   * 单独成方法避免在模板中暴露 $event 命令式调用
   */
  onKeydownSpace(event: KeyboardEvent): void {
    event.preventDefault();
    this.toggleExpand(event);
  }

  trackById = (_: number, child: MindNode): string => child.id;
}
