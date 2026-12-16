// This file is required by karma.conf.js and initializes the Angular testing environment.
//
// 说明（003-halfscreen-input-selector T032）：原 `require.context('./', true, /\.spec\.ts$/)`
// 在当前 webpack 5.94 + @angular-devkit/build-angular 17.3 组合下运行期报
// `__webpack_require__(...).context is not a function`。spec 发现实际由
// tsconfig.spec.json `include: ["src/**/*.spec.ts"]` 自动装载，无需 require.context。
//
// 注意：历史遗留样板 spec（app.component / user-center / user / userRole /
// httpClient / permission.guard 等）因 TestBed 未提供 HttpClient 而失败，
// 属既有欠账（测试基建此前长期失效，从未运行），不在本特性范围内。

import 'zone.js/testing';
import { getTestBed } from '@angular/core/testing';
import {
  BrowserDynamicTestingModule,
  platformBrowserDynamicTesting
} from '@angular/platform-browser-dynamic/testing';

// Initialize the Angular testing environment.
getTestBed().initTestEnvironment(
  BrowserDynamicTestingModule,
  platformBrowserDynamicTesting()
);
