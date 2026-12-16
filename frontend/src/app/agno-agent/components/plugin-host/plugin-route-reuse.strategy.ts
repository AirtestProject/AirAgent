import { Injectable } from '@angular/core';
import { ActivatedRouteSnapshot, DetachedRouteHandle, RouteReuseStrategy } from '@angular/router';

/**
 * 为 `plugin` 路由保留 detached 组件树，切走再切回时不重建，iframe 不会重载。
 * 其余路由沿用默认行为（不缓存）。
 *
 * 注意：只精确匹配直接挂在 path:'plugin' 懒加载路由下的组件路由，
 * 避免 pathFromRoot 遍历导致父层路由也被 detach、引发递归栈溢出。
 */
@Injectable()
export class PluginRouteReuseStrategy implements RouteReuseStrategy {
  private readonly cache = new Map<string, DetachedRouteHandle>();

  shouldDetach(route: ActivatedRouteSnapshot): boolean {
    return this.isPluginComponentRoute(route);
  }

  store(route: ActivatedRouteSnapshot, handle: DetachedRouteHandle | null): void {
    if (this.isPluginComponentRoute(route) && handle) {
      this.cache.set('plugin', handle);
    }
  }

  shouldAttach(route: ActivatedRouteSnapshot): boolean {
    return this.isPluginComponentRoute(route) && this.cache.has('plugin');
  }

  retrieve(route: ActivatedRouteSnapshot): DetachedRouteHandle | null {
    return this.cache.get('plugin') ?? null;
  }

  shouldReuseRoute(future: ActivatedRouteSnapshot, curr: ActivatedRouteSnapshot): boolean {
    return future.routeConfig === curr.routeConfig;
  }

  /**
   * 精确匹配：当前路由的 routeConfig.path 为 ''，
   * 且其父路由的 routeConfig.path 为 'plugin'（懒加载模块入口）。
   * 这样只匹配 PluginHostPageComponent 所在的那一层，不会误命中祖先路由。
   */
  private isPluginComponentRoute(route: ActivatedRouteSnapshot): boolean {
    return (
      route.routeConfig?.path === '' &&
      route.parent?.routeConfig?.path === 'plugin'
    );
  }
}
