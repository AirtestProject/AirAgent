import { Injectable } from '@angular/core';
import { ActivatedRouteSnapshot, Router, RouterStateSnapshot, UrlTree } from '@angular/router';
import * as _ from 'lodash';
import { Observable } from 'rxjs';
import { filter, map, take } from 'rxjs/operators';
import { AppFeatureKey, getSoleReadyAuthProviderId, isAppFeatureEnabled, isAuthMode } from '@config/app.config.helpers';
import { AuthService } from '../services/core/auth.service';
import { GlobalStateService } from '../services/core/globalState.service';
import { UserRoleService } from '../services/core/userRole.service';


/**
 * 判断当前用户是否已绑定身份。
 * 未登录：token 模式进 /login 提示鉴权异常；auth 模式仅 1 个可用 provider 则直跳 loginPath，否则进 /login。
 */
@Injectable({
  providedIn: 'root'
})
export class LoginGuard  {
  constructor(
    private globalStateService: GlobalStateService,
    private userRole: UserRoleService,
    private router: Router,
    private auth: AuthService,
  ) {
  }

  canActivate(
    next: ActivatedRouteSnapshot,
    state: RouterStateSnapshot): Observable<boolean | UrlTree> | Promise<boolean | UrlTree> | boolean | UrlTree {
    return this.userRole.userInfoChange.pipe(
      filter(() => !this.userRole.isUserInfoUndefined()),
      take(1),
      map(() => {
        if (this.userRole.isLogin()) {
          return true;
        }
        const next = this.toSafeNextUrl(state.url);
        if (!isAuthMode('token')) {
          const sole = getSoleReadyAuthProviderId();
          if (sole) {
            this.auth.redirectToProvider(sole, next);
            return false;
          }
        }
        return this.router.createUrlTree(['/login'], {
          queryParams: { next },
        });
      }),
    );
  }

  private toSafeNextUrl(url: string): string {
    if (!url || url.startsWith('/login')) {
      return '/';
    }
    return url;
  }
}

/**
 * /login：未登录可进；已登录回首页。
 */
@Injectable({
  providedIn: 'root'
})
export class LoginPageGuard {
  constructor(
    private router: Router,
    private userRole: UserRoleService,
  ) {}

  canActivate(): boolean | UrlTree {
    if (!this.userRole.isUserInfoUndefined() && this.userRole.isLogin()) {
      return this.router.parseUrl('/');
    }
    return true;
  }
}

/**
 * 侧栏 Feature 关闭时，直访对应 URL 回首页。
 * 路由 `data.feature` 为 AppFeatureKey。
 */
@Injectable({
  providedIn: 'root'
})
export class AppFeatureGuard {
  constructor(private router: Router) {}

  canActivate(next: ActivatedRouteSnapshot): boolean | UrlTree {
    const key = next.data?.feature as AppFeatureKey | undefined;
    if (!key || isAppFeatureEnabled(key)) {
      return true;
    }
    return this.router.parseUrl('/');
  }
}

/**
 * 判断当前用户是否属于该项目组，项目组编号从路由中teamId获取，调用该guard需确保已通过LoginGuard
 */
@Injectable({
  providedIn: 'root'
})
export class ProjectGuard  {
  constructor(
    private globalStateService: GlobalStateService,
    private userRole: UserRoleService,
    private router: Router
  ) {
  }

  canActivate(
    next: ActivatedRouteSnapshot,
    state: RouterStateSnapshot): Observable<boolean> | Promise<boolean> | boolean {
    return Observable.create(observer => {
      let group = next.params.group;
      if (_.isUndefined(group)) {
        group = next.data.group;
      }
      if (this.userRole.isSysAdmin()) {
        observer.next(true);
      } else if (this.userRole.hasGroup(group)) {
        observer.next(true);
      } else {
        // this.router.navigate(['/', 'no-permission', 'no-access'], {queryParams: {teamId: next.params.teamId}});
        observer.next(false);
      }
    });
  }
}

/**
 * 判断当前用户是否是该项目组的管理员，项目组编号从路由中teamId获取，调用该guard需确保已通过LoginGuard
 */
@Injectable({
  providedIn: 'root'
})
export class AdminGuard  {
  constructor(
    private globalStateService: GlobalStateService,
    private userRole: UserRoleService,
    private router: Router
  ) {
  }

  canActivate(
    next: ActivatedRouteSnapshot,
    state: RouterStateSnapshot): Observable<boolean> | Promise<boolean> | boolean {
    return Observable.create(observer => {
      let group = next.params.group;
      console.log('next', next);
      if (_.isUndefined(group)) {
        group = next.data.group;
      }
      if (this.userRole.isSysAdmin()) {
        observer.next(true);
      } else if (this.userRole.isGroupAdmin(group)) {
        observer.next(true);
      } else {
        // this.router.navigate(['/', 'no-permission', 'no-admin'], {queryParams: {teamId: next.params.teamId}});
        observer.next(false);
      }
    });
  }
}

/**
 * 判断当前用户是否是系统管理员，调用该guard需确保已通过LoginGuard
 */
@Injectable({
  providedIn: 'root'
})
export class SysAdminGuard  {
  constructor(
    private globalStateService: GlobalStateService,
    private userRole: UserRoleService,
    private router: Router
  ) {
  }

  canActivate(
    next: ActivatedRouteSnapshot,
    state: RouterStateSnapshot): Observable<boolean> | Promise<boolean> | boolean {
    return Observable.create(observer => {
      if (this.userRole.isSysAdmin()) {
        observer.next(true);
      } else {
        this.router.navigate(['/', 'no-permission', 'no-sys-admin'], {queryParams: {teamId: next.params.teamId}});
        observer.next(false);
      }
    });
  }
}
