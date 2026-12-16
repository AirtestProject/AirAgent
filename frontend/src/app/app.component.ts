import { Component, OnDestroy, OnInit } from '@angular/core';
import { NavigationEnd, Router } from '@angular/router';
import * as _ from 'lodash';
import { Subject } from 'rxjs';
import { filter, takeUntil } from 'rxjs/operators';
import { QA_TOKEN_GLOBAL_KEY } from '@domain/plugin';
import { EXTERNAL_URLS, getAuthToken, hasConfiguredUrl } from '@config/app.config.helpers';
import { GlobalStateService } from './services/core/globalState.service';
import { RedmineConfigStateService } from './services/core/redmine-config-state.service';
import { UserRoleService } from './services/core/userRole.service';
import { LiveStreamPanelBridgeService } from './services/live-stream/live-stream-panel-bridge.service';
import { ImFloatBallPreferenceService } from './services/user-preference/im-float-ball-preference.service';

@Component({
  selector: 'app-root',
  templateUrl: './app.component.html',
  styleUrls: ['./app.component.less']
})
export class AppComponent implements OnInit, OnDestroy {
  title = 'angularAPP';
  loading = true;
  userUndefined = true;
  readonly isEmbedRoute = window.location.pathname.startsWith('/embed');
  /** /embed?/login ??????? */
  isChromeHiddenRoute = this.isChromeHiddenPath(window.location.pathname);
  readonly hasImFloatBall = hasConfiguredUrl(EXTERNAL_URLS.im.floatBall);
  showImFloatBall = true;
  private appBootstrapped = false;
  private destroy$ = new Subject<void>();

  constructor(
    private userRole: UserRoleService,
    private globalState: GlobalStateService,
    private redmineConfigState: RedmineConfigStateService,
    private router: Router,
    // ????? bridge ????? LiveStreamPanelStore ?? TaskInfo ??
    private _liveStreamBridge: LiveStreamPanelBridgeService,
    private imFloatBallPreference: ImFloatBallPreferenceService,
  ) {
    this.showImFloatBall = this.imFloatBallPreference.visible;
  }

  ngOnInit(): void {
    this.applyOgUrl();
    this.globalState.register(QA_TOKEN_GLOBAL_KEY, '');
    this.imFloatBallPreference.visible$
      .pipe(takeUntil(this.destroy$))
      .subscribe((visible) => {
        this.showImFloatBall = visible;
      });
    this.router.events.pipe(
      filter((event): event is NavigationEnd => event instanceof NavigationEnd),
      takeUntil(this.destroy$),
    ).subscribe((event) => {
      this.isChromeHiddenRoute = this.isChromeHiddenPath(event.urlAfterRedirects);
    });

    const inPluginIframe = typeof qa !== 'undefined' && window.parent !== window;
    const deferBootstrap = inPluginIframe && !getAuthToken();

    if (typeof qa !== 'undefined') {
      qa.onReady((ctx) => {
        this.applyQaToken(ctx.qa_token);
        if (deferBootstrap) {
          this.bootstrapApp();
        }
      });
      qa.onContextChanged((ctx) => {
        if (ctx.qa_token !== undefined) {
          this.applyQaToken(ctx.qa_token);
        }
      });
    }

    if (!deferBootstrap) {
      this.bootstrapApp();
    }
  }

  /** og:url ???????????????? origin??? index.html ???? */
  private applyOgUrl(): void {
    const url = EXTERNAL_URLS.site.origin.trim() || window.location.origin;
    document.querySelector('meta[property="og:url"]')?.setAttribute('content', url);
  }

  /** ??????????? host.ready ????? Token */
  private applyQaToken(token?: string): void {
    this.globalState.notify(QA_TOKEN_GLOBAL_KEY, token ?? '');
  }

  private bootstrapApp(): void {
    if (this.appBootstrapped) {
      return;
    }
    this.appBootstrapped = true;

    if (this.isEmbedRoute) {
      // /embed ????webview ?? OIDC ????? /api/user ????????? 401 ???
      this.loading = false;
      this.userUndefined = false;
      return;
    }

    this.userRole.init();
    // ????????????? GlobalState?????? / ???? / ????
    this.redmineConfigState.init();

    this.userRole.userInfoChange.subscribe(userInfo => {
      if (!_.isUndefined(userInfo)) {
        this.loading = false;
        this.userUndefined = false;
      } else {
        this.loading = false;
        this.userUndefined = true;
      }
    });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  private isChromeHiddenPath(url: string): boolean {
    const path = url.split('?')[0];
    return path === '/login' || path.startsWith('/login/') || path.startsWith('/embed');
  }
}
