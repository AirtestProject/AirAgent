import { APP_CONFIG } from '../app/config/app.config';

// This file can be replaced during build by using the `fileReplacements` array.
// 内部打包：angular.json fileReplacements → environment.prod.ts / test.ts / dev.ts
// 开源直连：改 app.config.ts 的 serverHost 为后端 origin，不要使用 proxy.conf.json

export const environment = {
  production: false,
  /** 后端地址，产品默认见 APP_CONFIG.serverHost */
  serverHost: APP_CONFIG.serverHost,
  apiVersion: '',
  agentOsHost: '',
  auth: APP_CONFIG.auth,
  // Web 端外链基址（007-embed-conversation-view）：内嵌页悬浮按钮打开系统浏览器落
  // Web 端当前会话 task 视图；空串 → ImConfigService 回落 window.location.origin
  webHost: '',
  agentVersion: 'V 1.0.0'

};

/*
 * For easier debugging in development mode, you can import the following file
 * to ignore zone related error stack frames such as `zone.run`, `zoneDelegate.invokeTask`.
 *
 * This import should be commented out in production mode because it will have a negative impact
 * on performance if an error is thrown.
 */
// import 'zone.js/dist/zone-error';  // Included with Angular CLI.
