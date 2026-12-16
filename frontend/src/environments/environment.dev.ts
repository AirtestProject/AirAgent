import { APP_CONFIG } from '../app/config/app.config';

export const environment = {
  production: false,
  /** 后端地址，读 APP_CONFIG.serverHost */
  serverHost: APP_CONFIG.serverHost,
  privatization: false,
  agentOsHost: 'http://localhost:7777',
  agentVersion: 'V 1.0.1',
  auth: APP_CONFIG.auth,
  webHost: '',
};
