/**
 * 思维导图节点展开状态（组件级状态容器）
 *
 * 解决问题：旧版本 mind-tree-node 直接 mutate `node.expanded`，会污染从 store 来的不可变数据。
 * 改为本地 Map 维护用户切换覆盖（override），原始 node.expanded 仅作默认值。
 *
 * 用法：在 DeviceExecutionPlanModalComponent 的 @Component.providers 中注册，
 * 每个 mind-tree-node 通过构造函数注入；signal 触发所有节点 OnPush 重渲染。
 */

import { Injectable, signal } from '@angular/core';

@Injectable()
export class MindTreeExpandedState {
  /**
   * 用户手动切换的覆盖记录：nodeId → expanded
   * Map 中无 key 表示沿用 node.expanded 默认值；有 key 表示用户已交互过
   */
  private readonly overrides = signal<Map<string, boolean>>(new Map());

  /**
   * 切换节点展开状态
   *
   * @param nodeId 节点 ID（xmind 节点的 id）
   * @param defaultExpanded 节点的默认展开状态（用于决定第一次切换的目标值）
   */
  toggle(nodeId: string, defaultExpanded: boolean): void {
    const current = this.isExpanded(nodeId, defaultExpanded);
    const next = new Map(this.overrides());
    next.set(nodeId, !current);
    this.overrides.set(next);
  }

  /**
   * 查询节点是否展开
   *
   * @param nodeId 节点 ID
   * @param defaultExpanded 节点 node.expanded（默认 true）
   */
  isExpanded(nodeId: string, defaultExpanded: boolean): boolean {
    const map = this.overrides();
    return map.has(nodeId) ? !!map.get(nodeId) : defaultExpanded;
  }

  /** 重置所有覆盖（如切换用例时可用，但本场景下让用户保留也无妨） */
  reset(): void {
    this.overrides.set(new Map());
  }
}
