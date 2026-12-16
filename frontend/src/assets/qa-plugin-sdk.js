/**
 * QA Plugin SDK
 * 第三方 Web 接入 QA Agent 平台的通信桥接库
 *
 * 平台契约（JSON-RPC 2.0 over postMessage）：
 *   宿主 → 插件：host.ready / host.contextChanged（通知，无 id）
 *               host.ready.params 含：
 *                 userId / username / theme / groupName / pluginId
 *                 assertion  — 平台签发的 RS256 用户断言 JWT（插件侧 JWKS 验签后换会话）
 *                 qa_token   — 平台用户 Token（调开放 HTTP：Authorization: Token …）
 *   插件 → 宿主：platform.openSession / getDigitalWorkers / getSkills / getBmDocsets / reportError
 *
 * 用法：
 *   const qa = new QAPluginSDK();
 *   qa.onReady(async (ctx) => {
 *     // POST 插件 /api/auth/exchange { assertion, pluginId } → 插件会话 JWT
 *     // 调平台开放 HTTP 时使用 ctx.qa_token
 *     const { items: workers } = await qa.getDigitalWorkers();
 *     await qa.openSession('session-001');
 *   });
 */

(function (global) {
  'use strict';

  var JSONRPC = '2.0';
  var REQUEST_TIMEOUT = 15000; // 15s（列表接口可能较慢）

  /**
   * @class QAPluginSDK
   */
  function QAPluginSDK() {
    this._pending = {};        // id → { resolve, reject, timer }
    this._readyCallbacks = [];
    this._contextCallbacks = [];
    this._ready = false;
    this._context = {};        // 平台下发：userId, assertion, qa_token, pluginId 等
    this._hostOrigin = null;   // 运行时确认的宿主 origin

    this._listen();
    this._log('SDK 初始化完成，等待平台 ready 信号…');
  }

  // ─── 事件监听 ─────────────────────────────────────────────────────────────

  QAPluginSDK.prototype._listen = function () {
    var self = this;
    window.addEventListener('message', function (event) {
      var msg = event.data;
      if (!msg || msg.jsonrpc !== JSONRPC) return;

      // 锁定 host origin（首次收到平台消息时记录）
      if (!self._hostOrigin) {
        self._hostOrigin = event.origin;
      }

      // 忽略非宿主来源（首次锁定后严格校验）
      if (self._hostOrigin && event.origin !== self._hostOrigin) {
        self._log('⚠️ 忽略非宿主消息 origin=' + event.origin);
        return;
      }

      // 处理响应（有 id → 是 RPC 响应）
      if (msg.id && self._pending[msg.id]) {
        var p = self._pending[msg.id];
        clearTimeout(p.timer);
        delete self._pending[msg.id];
        if (msg.error) {
          p.reject(new Error('[' + msg.error.code + '] ' + msg.error.message));
        } else {
          p.resolve(msg.result);
        }
        return;
      }

      // 处理平台主动推送（通知）
      if (msg.method) {
        self._handleNotification(msg);
      }
    });
  };

  QAPluginSDK.prototype._handleNotification = function (msg) {
    switch (msg.method) {
      case 'host.ready':
        this._ready = true;
        this._context = msg.params || {};
        this._log('✅ 平台 ready，上下文=' + JSON.stringify(this._context));
        this._readyCallbacks.forEach(function (cb) { cb(this._context); }, this);
        break;

      case 'host.contextChanged':
        this._context = Object.assign({}, this._context, msg.params || {});
        this._log('🔄 上下文更新=' + JSON.stringify(msg.params));
        this._contextCallbacks.forEach(function (cb) { cb(this._context); }, this);
        break;

      default:
        this._log('📩 收到未知通知: ' + msg.method);
    }
  };

  // ─── 公开 API ─────────────────────────────────────────────────────────────

  /**
   * 注册 ready 回调（平台初始化完成后触发）
   * @param {Function} cb
   */
  QAPluginSDK.prototype.onReady = function (cb) {
    if (this._ready) {
      cb(this._context);
    } else {
      this._readyCallbacks.push(cb);
    }
    return this;
  };

  /**
   * 注册上下文变化回调
   * @param {Function} cb
   */
  QAPluginSDK.prototype.onContextChanged = function (cb) {
    this._contextCallbacks.push(cb);
    return this;
  };

  /**
   * 获取当前上下文（userId / assertion / qa_token / pluginId 等）
   * @returns {object}
   */
  QAPluginSDK.prototype.getContext = function () {
    return Object.assign({}, this._context);
  };

  /**
   * 打开指定 Session（平台跳转到协同会话 tab）
   * @param {string} sessionId
   * @param {string} [tab='task']
   * @returns {Promise<null>}
   */
  QAPluginSDK.prototype.openSession = function (sessionId, tab) {
    if (!sessionId) return Promise.reject(new Error('sessionId 不能为空'));
    return this._call('platform.openSession', {
      sessionId: sessionId,
      tab: tab || 'task',
    });
  };

  /**
   * 获取当前项目可用数字员工
   * @param {string} [groupName] 不传则用平台当前项目组
   * @returns {Promise<{ items: Array, groupName: string }>}
   */
  QAPluginSDK.prototype.getDigitalWorkers = function (groupName) {
    return this._call('platform.getDigitalWorkers', this._groupParams(groupName));
  };

  /**
   * 获取当前项目可用 Skill
   * @param {string} [groupName]
   * @returns {Promise<{ items: Array, groupName: string }>}
   */
  QAPluginSDK.prototype.getSkills = function (groupName) {
    return this._call('platform.getSkills', this._groupParams(groupName));
  };

  /**
   * 获取当前项目可用 BM 知识库
   * @param {string} [groupName]
   * @returns {Promise<{ items: Array, groupName: string }>}
   */
  QAPluginSDK.prototype.getBmDocsets = function (groupName) {
    return this._call('platform.getBmDocsets', this._groupParams(groupName));
  };

  /**
   * 向平台上报错误（宿主 toast）
   * @param {string} message
   * @param {'error'|'warning'} [level='error']
   * @returns {Promise<null>}
   */
  QAPluginSDK.prototype.reportError = function (message, level) {
    return this._call('platform.reportError', {
      message: String(message || ''),
      level: level || 'error',
    });
  };

  /**
   * 是否已与平台建立连接
   * @returns {boolean}
   */
  QAPluginSDK.prototype.isReady = function () {
    return this._ready;
  };

  /**
   * 宿主 origin（host.ready 后可用）
   * @returns {string|null}
   */
  QAPluginSDK.prototype.getHostOrigin = function () {
    return this._hostOrigin;
  };

  // ─── 内部 RPC ─────────────────────────────────────────────────────────────

  QAPluginSDK.prototype._groupParams = function (groupName) {
    var gn = groupName || (this._context && this._context.groupName) || '';
    return gn ? { groupName: gn } : {};
  };

  QAPluginSDK.prototype._call = function (method, params) {
    var self = this;
    var id = self._uuid();

    return new Promise(function (resolve, reject) {
      var timer = setTimeout(function () {
        delete self._pending[id];
        reject(new Error('请求超时: ' + method));
      }, REQUEST_TIMEOUT);

      self._pending[id] = { resolve: resolve, reject: reject, timer: timer };

      var msg = { jsonrpc: JSONRPC, id: id, method: method, params: params || {} };
      var target = window.parent !== window ? window.parent : null;
      if (!target) {
        clearTimeout(timer);
        delete self._pending[id];
        reject(new Error('当前页面不在 iframe 中，无法调用平台能力'));
        return;
      }
      target.postMessage(msg, self._hostOrigin || '*');
      self._log('📤 发送: ' + method, params);
    });
  };

  QAPluginSDK.prototype._uuid = function () {
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function (c) {
      var r = (Math.random() * 16) | 0;
      return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
    });
  };

  QAPluginSDK.prototype._log = function () {
    var args = Array.prototype.slice.call(arguments);
    args.unshift('[QAPluginSDK]');
    console.log.apply(console, args);
  };

  // ─── 导出 ─────────────────────────────────────────────────────────────────

  global.QAPluginSDK = QAPluginSDK;
  global.qa = new QAPluginSDK();

})(window);
