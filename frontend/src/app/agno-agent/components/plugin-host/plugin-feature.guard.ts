import { Injectable } from '@angular/core';
import { CanActivate, Router, UrlTree } from '@angular/router';
import { isAppFeatureEnabled } from '@config/app.config.helpers';

/** Web 插件功能关闭时拦截 /plugin 直达 */
@Injectable({ providedIn: 'root' })
export class PluginFeatureGuard implements CanActivate {
  constructor(private router: Router) {}

  canActivate(): boolean | UrlTree {
    if (isAppFeatureEnabled('webPlugin')) {
      return true;
    }
    return this.router.parseUrl('/');
  }
}
