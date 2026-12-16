import { BrowserModule, EVENT_MANAGER_PLUGINS } from '@angular/platform-browser';
import { NgModule } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RouteReuseStrategy } from '@angular/router';
import { HTTP_INTERCEPTORS, HttpClientModule, HttpClientXsrfModule } from '@angular/common/http';
import { NZ_I18N, zh_CN } from 'ng-zorro-antd/i18n';
import { NzButtonModule } from 'ng-zorro-antd/button';
import { NzDropDownModule } from 'ng-zorro-antd/dropdown';
import { NzInputNumberModule } from 'ng-zorro-antd/input-number';
import { NzSelectModule } from 'ng-zorro-antd/select';
import { AppRoutingModule } from './app-routing.module';
import { AppComponent } from './app.component';
import { PluginRouteReuseStrategy } from './agno-agent/components/plugin-host/plugin-route-reuse.strategy';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { DragDropModule } from '@angular/cdk/drag-drop';
import zh from '@angular/common/locales/zh';
import { registerLocaleData } from '@angular/common';
import { SharedModule } from './modules/shared/shared.module';
import { UserCenterComponent } from './header/user-center/user-center.component';
import { FloatingBallComponent } from './components/floating-ball/floating-ball.component';
import { LiveStreamPanelComponent } from './components/live-stream-panel/live-stream-panel.component';
import { FeedbackClickTrailPlugin } from './services/chat/feedback-click-trail.plugin';
import { FeedbackHttpTrailInterceptor } from './services/chat/feedback-http-trail.interceptor';

registerLocaleData(zh);

@NgModule({
  declarations: [
    AppComponent,
    UserCenterComponent,
    FloatingBallComponent,
    LiveStreamPanelComponent,
  ],
  imports: [
    BrowserModule,
    FormsModule,
    AppRoutingModule,
    NzButtonModule,
    NzDropDownModule,
    NzInputNumberModule,
    NzSelectModule,
    HttpClientModule,
    HttpClientXsrfModule.withOptions({
      cookieName: 'csrftoken',
      headerName: 'X-CSRFToken',
    }),
    BrowserAnimationsModule,
    DragDropModule,
    SharedModule,
  ],
  providers: [
    { provide: NZ_I18N, useValue: zh_CN },
    { provide: RouteReuseStrategy, useClass: PluginRouteReuseStrategy },
    { provide: EVENT_MANAGER_PLUGINS, useClass: FeedbackClickTrailPlugin, multi: true },
    { provide: HTTP_INTERCEPTORS, useClass: FeedbackHttpTrailInterceptor, multi: true },
  ],
  bootstrap: [AppComponent],
})
export class AppModule {}
