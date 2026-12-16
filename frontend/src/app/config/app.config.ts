export const APP_CONFIG = {
  serverHost: '',
  auth: {
    mode: 'auth',
    token: '',
    providers: {
      oidc: { enabled: false, loginPath: '' },
      google: { enabled: false, loginPath: '' },
      github: { enabled: true, loginPath: '/social/login/github/' },
    },
  },
  /** 插件断言 demo 私钥（PKCS#8 PEM）。仅内部配置填写，开源仓为空 */
  pluginAssertionPrivateKeyPkcs8: '',
  features: {
    chat: true,
    taskDashboard: true,
    testReport: true,
    digitalWorker: true,
    scheduledTask: true,
    dataDashboard: true,
    webPlugin: false,
    resourceCenter: true,
    knowledgeDirectory: false,
    helpCenter: true,
    systemAdmin: true,
  },
  dataDashboard: {
    l3: false,
  },
  testReport: {
    aiTestReport: false,
  },
  resourcePages: {
    skills: true,
    kb: false,
    connector: true,
    kbpilot: false,
    device: false,
    imBot: false,
    projectConfig: true,
    systemConfig: true,
  },
  projectConfigPages: {
    hitl: true,
    webhook: true,
    monitor: true,
    redmine: false,
    web: false
  },
  contacts: {
    dataDashboardL3Owners: [] as Array<{ name: string; imAccount: string }>,
    imGroupBot: '',
    incidentCaseViewer: '',
  },
  adminEmailDomains: [] as string[],
  memberEmail: {
    acceptFullEmail: true,
  },
  placeholders: {
    kbpilotGitSshExample: 'ssh://git@github.com:22/your-org/your-repo.git',
  },
  /** IM 产品显示名（UI 文案展示用）。开源仓为 IM，内部配置为 Im */
  branding: {
    imName: 'IM',
  },
  urls: {
    im: { openClient: '', floatBall: '', opsGroup: '', apiDoc: '', robotDetail: '', robotEmailSuffix: '' },
    webhook: { redmineFallback: '', gitlabFallback: '', customFallback: '' },
    testAgent: { origin: '' },
    km: { topicHome: '', bugAgent: '', testAgent: '', kbPilot: '', kbpilotGuide: '', l3ReportGuide: '' },
    bm: { docsetIdc: '' },
    skills: { myKbSync: '' },
    airlab: { origin: '' },
    site: { origin: '' },
    worker: { feedbackAnalyst: '' },
    demo: { shopRateLog: '' },
    bugVideo: { localBase: '', fallbackBase: '' },
  },
};


