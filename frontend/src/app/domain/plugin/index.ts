/**
 * Domain Facet: plugin
 * Web 插件相关 GlobalState Key / 功能开关
 */

import { isAppFeatureEnabled } from '@config/app.config.helpers';

/** @deprecated 使用 isAppFeatureEnabled('webPlugin') */
export const WEB_PLUGIN_ENABLED = isAppFeatureEnabled('webPlugin');

/**
 * host.ready 下发的平台用户 Token（ctx.qa_token）。
 * 本项目作为插件嵌入时写入 GlobalState，供 HttpClient 鉴权。
 */
export const QA_TOKEN_GLOBAL_KEY = 'qa-token';
