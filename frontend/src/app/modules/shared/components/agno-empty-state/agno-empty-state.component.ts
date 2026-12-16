import { booleanAttribute, ChangeDetectionStrategy, Component, Input } from '@angular/core';

export type AgnoEmptyStateSize = 'small' | 'medium' | 'large';

/**
 * 统一空态组件。用于无数据/未选择/无匹配结果等场景。
 *
 * 模式矩阵（inline / plain 互斥，优先级 inline > plain > 默认）：
 *
 * | 模式   | 背景/圆角 | 图标        | 布局方向 | 典型场景                    |
 * |--------|-----------|-------------|----------|------------------------------|
 * | 默认   | 有        | 有（按 size）| row/col  | 卡片/列表/整页（按 size）    |
 * | plain  | 无        | 有（按 size）| column  | 侧边栏、大面积无背景空态     |
 * | inline | 无        | 小（28px）  | row      | 下拉/菜单/表格单元格内嵌     |
 *
 * size 与 min-height 内置值（仅默认/plain 模式生效，inline 模式 min-height: auto）：
 * - small  → 60px
 * - medium → 82px
 * - large  → 200px
 *
 * `minHeight` 显式覆盖内置值（内联 style 优先级高于 LESS class），仅在需要
 * 让空态撑满外层容器时传，普通场景由 size 决定高度即可，避免覆盖。
 *
 * 图标隐藏：默认按模式与 size 显示图标；如需隐藏用 `hideIcon`（裸属性
 * 或 `[hideIcon]="true"` 均可，booleanAttribute 自动转换），不要用 `icon=""`
 * （已废弃）。
 *
 * 自定义 icon 尺寸：用 `[iconSize]` 指定像素值（如 200），仅对自定义大图标
 * 场景使用；默认 empty 图标由 size 决定尺寸，不要传 iconSize。
 *
 * 默认图标已矢量化（empty.svg），放大到 large 的 90px 不糊。自定义图标请
 * 优先提供 .svg 矢量图，PNG 放大后会模糊。
 */
@Component({
  selector: 'app-agno-empty-state',
  templateUrl: './agno-empty-state.component.html',
  styleUrls: ['./agno-empty-state.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush
})
export class AgnoEmptyStateComponent {
  /** 空态文案，默认”暂无数据” */
  @Input() text = '暂无数据';
  /** 空态图标，默认项目内置 empty.svg（矢量，任意尺寸不糊） */
  @Input() icon = 'assets/icon/empty.svg';
  /** 是否隐藏图标（inline 模式默认隐藏；其余场景需显式传 true 隐藏） */
  @Input({ transform: booleanAttribute }) hideIcon = false;
  /** 覆盖图标尺寸（px），适配自定义 icon 需要更大或更小的场景 */
  @Input() iconSize: number | null = null;
  /** 预设尺寸：small（卡片内）/ medium（列表）/ large（整页） */
  @Input() size: AgnoEmptyStateSize = 'medium';
  /** 覆盖默认最小高度（px），需与场景配套 */
  @Input() minHeight: number | null = null;
  /** inline 模式：无背景/圆角/大图标，仅居中弱化文字，适配下拉/菜单内场景 */
  @Input({ transform: booleanAttribute }) inline = false;
  /** plain 模式：无背景/圆角，保留图标与上下布局，适配侧边栏/大面积空态 */
  @Input({ transform: booleanAttribute }) plain = false;

  /** 图标加载失败时置 true，模板据此隐藏 img，避免显示裂图 */
  iconLoadError = false;
}
