/**
 * Demo only: RSA key pair shared with plugin-demo/keys.
 * Production must load private key from KMS / backend, never ship in frontend bundle.
 * 私钥不再硬编码，改由内部配置 APP_CONFIG.pluginAssertionPrivateKeyPkcs8 注入（开源仓为空）。
 */
import { APP_CONFIG } from '../../config/app.config';

export const PLUGIN_ASSERTION_KID = 'qa-plugin-assertion-1';
export const PLUGIN_ASSERTION_ISSUER = 'qa-agent';
/** 断言有效期（秒），换票用短过期 */
export const PLUGIN_ASSERTION_TTL_SEC = 5 * 60;

export const PLUGIN_ASSERTION_PRIVATE_KEY_PKCS8 = APP_CONFIG.pluginAssertionPrivateKeyPkcs8;
