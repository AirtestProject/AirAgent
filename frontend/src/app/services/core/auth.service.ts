import { Injectable } from '@angular/core';
import { Router } from '@angular/router';
import {
  AuthProviderId,
  buildProviderLoginUrl,
  getAuthConfig,
  getSoleReadyAuthProviderId,
  isAuthMode,
  isAuthProviderReady,
  resolveBackendSiteUrl,
} from '@config/app.config.helpers';

@Injectable({
  providedIn: 'root',
})
export class AuthService {
  constructor(private router: Router) {}

  /**
   * Guard / 顶栏「登录」入口。
   * token 未登录：进 /login 展示鉴权异常。
   * auth 未登录：仅 1 个可用 provider 时整页跳 loginPath；多个才进 /login。
   */
  startLogin(nextUrl = '/'): void {
    const next = nextUrl && nextUrl.startsWith('/') && !nextUrl.startsWith('/login')
      ? nextUrl
      : '/';
    if (!isAuthMode('token')) {
      const sole = getSoleReadyAuthProviderId();
      if (sole) {
        this.redirectToProvider(sole, next);
        return;
      }
    }
    const currentPath = this.router.url.split('?')[0];
    if (currentPath === '/login') {
      return;
    }
    this.router.navigate(['/login'], {
      queryParams: { next },
      replaceUrl: true,
    });
  }

  logout(): void {
    window.location.href = resolveBackendSiteUrl('/logout/');
  }

  redirectToProvider(id: AuthProviderId, nextUrl = '/'): boolean {
    const provider = getAuthConfig().providers[id];
    if (!provider?.enabled || !provider.loginPath.trim()) {
      return false;
    }
    window.location.href = buildProviderLoginUrl(provider.loginPath, nextUrl);
    return true;
  }

  isProviderReady(id: AuthProviderId): boolean {
    return isAuthProviderReady(id);
  }
}
