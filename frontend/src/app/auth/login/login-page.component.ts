import { Component, OnDestroy, OnInit, TemplateRef, ViewChild } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { NzModalService } from 'ng-zorro-antd/modal';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import {
  AuthProviderId,
  getAuthConfig,
  isAuthMode,
} from '@config/app.config.helpers';
import { AuthService } from '../../services/core/auth.service';
import { UserRoleService } from '../../services/core/userRole.service';

interface LoginProviderVm {
  id: AuthProviderId;
  label: string;
  iconClass: string;
  visible: boolean;
  ready: boolean;
}

@Component({
  selector: 'app-login-page',
  templateUrl: './login-page.component.html',
  styleUrls: ['./login-page.component.less'],
})
export class LoginPageComponent implements OnInit, OnDestroy {
  @ViewChild('providerUnavailableTpl', { static: true })
  providerUnavailableTpl!: TemplateRef<unknown>;

  visibleProviders: LoginProviderVm[] = [];
  nextUrl = '/';
  /** token 模式未登录进入本页时展示鉴权异常提示 */
  readonly tokenAuthFailed = isAuthMode('token');
  private destroy$ = new Subject<void>();

  constructor(
    private route: ActivatedRoute,
    private router: Router,
    private auth: AuthService,
    private userRole: UserRoleService,
    private modal: NzModalService,
  ) {}

  ngOnInit(): void {
    const next = this.route.snapshot.queryParamMap.get('next');
    this.nextUrl = next && next.startsWith('/') && !next.startsWith('/login') ? next : '/';

    if (this.userRole.isLogin()) {
      this.router.navigateByUrl(this.nextUrl, { replaceUrl: true });
      return;
    }

    this.refreshProviders();
    if (!this.tokenAuthFailed) {
      const soleReady = this.visibleProviders.filter((item) => item.ready);
      if (soleReady.length === 1) {
        this.auth.redirectToProvider(soleReady[0].id, this.nextUrl);
        return;
      }
    }

    this.userRole.userInfoChange.pipe(takeUntil(this.destroy$)).subscribe(() => {
      if (this.userRole.isLogin()) {
        this.router.navigateByUrl(this.nextUrl, { replaceUrl: true });
      }
    });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  onSelectProvider(provider: LoginProviderVm): void {
    if (!provider.ready) {
      this.modal.create({
        nzContent: this.providerUnavailableTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      });
      return;
    }
    this.auth.redirectToProvider(provider.id, this.nextUrl);
  }

  private refreshProviders(): void {
    const providers = getAuthConfig().providers;
    const items: LoginProviderVm[] = [
      {
        id: 'oidc',
        label: 'OpenID',
        iconClass: 'ph ph-identification-card',
        visible: providers.oidc.enabled,
        ready: this.auth.isProviderReady('oidc'),
      },
      {
        id: 'google',
        label: 'Google',
        iconClass: 'ph ph-google-logo',
        visible: providers.google.enabled,
        ready: this.auth.isProviderReady('google'),
      },
      {
        id: 'github',
        label: 'GitHub',
        iconClass: 'ph ph-github-logo',
        visible: providers.github.enabled,
        ready: this.auth.isProviderReady('github'),
      },
    ];
    this.visibleProviders = items.filter((item) => item.visible);
  }
}
