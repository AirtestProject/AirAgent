# QA Agent 前端

Angular 17 前端。需要 Node.js 18 或更高版本。

## 运行

```bash
npm install
```

编辑 `src/app/config/app.config.ts`，把 `serverHost` 设为后端地址，然后启动：

```bash
npm start
```

浏览器打开 http://localhost:4900 。

## 打包

```bash
npx ng build --configuration production
```

产物在 `dist/angular-test`。部署时由 Web 服务器托管该目录。

## 自定义配置

配置都在 `src/app/config/app.config.ts`。

- `serverHost`：后端地址。本地开发填后端 origin；与前端同域部署时留空。
- `auth.mode`：`auth` 走登录页；`token` 使用 `auth.token` 固定令牌。
- `auth.providers`：按需打开 `oidc`、`google`、`github`，并填写对应 `loginPath`。
- `features`、`resourcePages`、`projectConfigPages`：用 `true` / `false` 开关页面和功能。
- `branding.imName`：UI 文案中展示的 IM 产品名，默认 `IM`。
