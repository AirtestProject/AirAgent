import { enableProdMode } from '@angular/core';
import { platformBrowserDynamic } from '@angular/platform-browser-dynamic';

import { AppModule } from './app/app.module';
import { environment } from './environments/environment';

// 禁用 Chrome 的 scroll restoration：
// 浏览器刷新后会自动恢复上次滚动位置（在 Angular CD 之后），
// 会覆盖 ngAfterViewInit/scrollToBottom 的初始化滚动，导致聊天界面停留在中间。
if ('scrollRestoration' in history) {
  history.scrollRestoration = 'manual';
}

// mermaid：不再经 angular.json scripts 全局注入；见 ensureMermaidLoaded()（ADR-0005）

if (environment.production) {
  enableProdMode();
  window.console.log = function() {};
}

platformBrowserDynamic().bootstrapModule(AppModule)
  .catch(err => console.error(err));
