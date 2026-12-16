import { APP_CONFIG } from '../app/config/app.config';

export const environment = {
  production: false,
  /** 后端地址，读 APP_CONFIG.serverHost */
  serverHost: APP_CONFIG.serverHost,
  apiVersion: '',
  agentOsHost: '',
  auth: APP_CONFIG.auth,
  // Web 端外链基址（007-embed-conversation-view）；空串 → 回落 window.location.origin
  webHost: '',
  agentVersion: 'V 1.0.1'
};

