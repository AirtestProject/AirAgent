import { ChangeDetectorRef, Component, EventEmitter, Input, OnDestroy, Output } from '@angular/core';
import { Router } from '@angular/router';
import { EXTERNAL_URLS, getImProductName, hasConfiguredUrl, isResourcePageEnabled, openExternalUrl, ResourcePageKey } from '@config/app.config.helpers';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import { HelpCenterNavKey } from '../settings.types';

interface HelpCenterNavItem {
  key: HelpCenterNavKey;
  label: string;
  icon: string;
}

interface KnowledgeLink {
  label: string;
  url: string;
  tag?: string;
}

interface GuideGroupItem {
  title: string;
  icon: string;
  tags: string;
  steps: string[];
  /** 关联的资源中心页面开关；对应 resourcePages 项关闭时该条目不展示 */
  resourcePage?: ResourcePageKey;
}

interface GuideGroup {
  category: string;
  items: GuideGroupItem[];
}

@Component({
  selector: 'app-agno-agent-help-center',
  templateUrl: './agno-agent-help-center.component.html',
  styleUrls: ['./agno-agent-help-center.component.less'],
})
export class AgnoAgentHelpCenterComponent implements OnDestroy {
  @Input() set initialNav(key: HelpCenterNavKey | undefined) {
    if (!key) {
      return;
    }
    this.activeNav = key;
    // 深链到非默认栏（如更新日志）时手机端直接进内容；默认「平台介绍」仍停在导航列表
    if (this.isMobileLayout && key !== 'platform-intro') {
      this.mobilePane = 'content';
    } else if (key !== 'platform-intro') {
      this.pendingMobileContentNav = true;
    }
  }

  /** 请求关闭外层设置弹窗（如跳转路由前） */
  @Output() requestClose = new EventEmitter<void>();

  constructor(
    private router: Router,
    private cdr: ChangeDetectorRef,
  ) {
    this.initMobileLayout();
  }

  activeNav: HelpCenterNavKey = 'platform-intro';
  searchValue = '';
  /** 手机端：导航 / 内容级联，默认导航 */
  isMobileLayout = false;
  mobilePane: 'nav' | 'content' = 'nav';
  private mobileMediaQuery?: MediaQueryList;
  private mobileMediaListener?: (event: MediaQueryListEvent) => void;
  /** initialNav 深链在布局就绪前到达时，待进入内容页 */
  private pendingMobileContentNav = false;

  readonly navItems: HelpCenterNavItem[] = [
    { key: 'platform-intro', label: '平台介绍', icon: 'read' },
    { key: 'official-workers', label: '官方数字员工', icon: 'robot' },
    { key: 'operation-guide', label: '功能操作指南', icon: 'profile' },
    { key: 'changelog', label: '更新日志', icon: 'history' },
    { key: 'faq', label: '常见问题', icon: 'question-circle' },
  ];

  /** QA-Agent 接口文档 Im 链接 */
  readonly qaAgentApiDocUrl = EXTERNAL_URLS.im.apiDoc;
  readonly kmTopicHomeUrl = EXTERNAL_URLS.km.topicHome;
  readonly hasKmTopicHome = hasConfiguredUrl(this.kmTopicHomeUrl);
  readonly hasQaAgentApiDoc = hasConfiguredUrl(this.qaAgentApiDocUrl);

  /** 跳转知识空间外链（暂为占位，后续补真实 KM 地址） */
  readonly knowledgeLinks: KnowledgeLink[] = [
    { label: '完整文档库', url: '' },
    { label: '开发者中心', url: '' },
    { label: 'API 文档', url: '' },
    { label: '最佳案例库', url: '' },
    { label: '完整更新日志', url: '' },
  ].filter((link) => hasConfiguredUrl(link.url));

  /** 深度了解外链（暂为占位） */
  readonly deepDiveLinks: { title: string; desc: string; url: string }[] = [
    { title: '深度了解', desc: '平台架构与技术原理', url: '' },
  ].filter((link) => hasConfiguredUrl(link.url));

  /** 官方数字员工卡片（暂为占位，详情链接后续补充） */
  readonly officialAgents: {
    name: string;
    desc: string;
    icon: string;
    color: string;
    bg: string;
    official: boolean;
    detailUrl: string;
    upcoming?: boolean;
  }[] = [
    {
      name: 'BugAgent',
      desc: '基于多模态大模型的智能 Bug 检测系统，含功能回归（用例驱动）和资源回归（视频对比）两大模块，自动发现缺陷并生成 Bug 报告',
      icon: 'bug',
      color: '#51afff',
      bg: '#eaf4ff',
      official: true,
      detailUrl: EXTERNAL_URLS.km.bugAgent,
    },
    {
      name: 'TestAgent',
      desc: '自动化测试执行引擎，通过桌面客户端将个人 Android 手机（或公共设备池设备）一键挂载为跑测设备，基于 QAStudio 用例驱动真机执行测试任务。支持实时查看任务进度，跑测完成后自动生成包含执行步骤细节和录屏回放的结果报告',
      icon: 'mobile',
      color: '#3fc7a8',
      bg: '#e6f9f3',
      official: true,
      detailUrl: EXTERNAL_URLS.km.testAgent,
    },
    {
      name: 'KBPilot',
      desc: '面向团队知识管理的 CI/CD 平台，自动收集、整理和维护结构化知识库，含日常编译入库、内容保洁和月度评审三大模块',
      icon: 'database',
      color: '#937cff',
      bg: '#f0ecff',
      official: true,
      detailUrl: EXTERNAL_URLS.km.kbPilot,
    },
    {
      name: '更多 Agent 即将上线',
      desc: '平台持续扩展中，欢迎项目组自研接入',
      icon: 'plus',
      color: '#9aa0ab',
      bg: '#f1f2f6',
      official: false,
      detailUrl: '',
      upcoming: true,
    },
  ];

  /** 官方 Agent 数量（不含即将上线占位卡） */
  readonly officialAgentCount = this.officialAgents.filter((a) => !a.upcoming).length;

  /** 开发者资源外链（暂为占位） */
  readonly developerResources: { label: string; url: string }[] = [
    { label: '数字员工开发指南', url: '' },
    { label: '数字员工接入平台指南', url: '' },
  ].filter((link) => hasConfiguredUrl(link.url));

  /** 常见问题列表 */
  readonly faqItems: { question: string; answer: string }[] = [
    {
      question: '如何创建第一个会话？',
      answer: '在主页输入框直接输入你的需求即可创建新会话。AI 会自动判断需要调用哪些数字员工。也可以用 @ 指定特定 Agent。',
    },
    {
      question: '数字员工和技能有什么区别？',
      answer: '数字员工是完整的 Agent（有自己的人格、工作流、可独立完成任务）；技能是可被 Agent 调用的工具能力（如查询接口、执行脚本）。',
    },
    // {
    //   question: '如何挂载知识库到对话中？',
    //   answer: '在会话顶部点击"资源"按钮，选择"知识库"，从列表中勾选要挂载的知识库即可。挂载后 AI 回答会自动引用其中内容。',
    // },
    {
      question: '任务执行失败如何排查？',
      answer: '进入「任务大盘」找到失败任务，点击查看运行日志。常见原因：超时、技能调用失败、知识库未挂载。',
    },
    {
      question: '定时任务怎么配置？',
      answer: '进入「定时任务」页面，点击"新建"，选择数字员工 + 设置 Cron 表达式（或选预设：每天 / 每周 / 每月）+ 配置入参即可。',
    },
    {
      question: '如何邀请同事协同会话？',
      answer: '选择要分享的对话，复制浏览器地址链接发给同事即可。',
    },
    // KBPilot 未开启（resourcePages.kbpilot = false）时该 FAQ 不展示
    ...(isResourcePageEnabled('kbpilot')
      ? [
          {
            question: 'KBPilot 是什么？什么时候用？',
            answer:
              `KBPilot 是知识库 CI/CD 平台，自动收集多来源资料（${getImProductName()}/KM、Git 等），编译为结构化知识并持续维护（死链检测、过期提醒、月度评审）。当你的项目有多处分散文档需要统一入库、保持知识库新鲜度时启用。`,
          },
        ]
      : []),
    {
      question: '能不能开发自己的数字员工？',
      answer: '可以。项目组开发完成后接入平台即可。详见 KM 中的"开发者中心"文档。',
    },
    {
      question: '数据看板的指标统计周期是什么？',
      answer:
        '数据看板含「总览」和「项目组使用情况」两个 Tab。总览中 KPI 以"今日 / 本月"为周期（如今日 Session、本月 tokens），趋势图可切换 1~6 个月范围；项目组使用情况按自然月统计，可选当月往前 12 个月。数据按用户角色过滤（系统管理员看全平台，项目组长/组员看本组）。',
    },
    {
      question: '遇到问题去哪里反馈？',
      answer: '点击右下角"联系平台运营群"按钮提，进入 QA Agent 对接群沟通群反馈并跟进问题',
    },
  ];

  /** 常见问题底部资源外链 */
  readonly faqResources: { label: string; url: string; tag?: string }[] = [
    { label: '在 KM 中阅读完整文档库', url: '', tag: 'KM' },
    { label: '联系平台运营群', url: EXTERNAL_URLS.im.opsGroup, tag: getImProductName() },
  ].filter((link) => hasConfiguredUrl(link.url));

  /** 当前展开的 FAQ 索引（-1 表示全部折叠） */
  expandedFaqIndex = -1;

  /** 功能操作指南搜索关键词 */
  guideSearchValue = '';

  /** 当前展开的功能指南卡片 key（'groupIndex-itemIndex'，空表示全部折叠） */
  expandedGuideKey = '';

  /** 功能操作指南：分组 → 功能项（含关键步骤）。items 按 resourcePages 开关过滤 */
  readonly guideGroups: GuideGroup[] = ([
    {
      category: '会话与对话',
      items: [
        {
          title: '创建会话与对话技巧',
          icon: 'message',
          tags: '@数字员工 / /skill 调用 / 文件上传 / 协同会话',
          steps: [
            '在主页输入框直接提问，AI 自动判断并调度合适的 Agent',
            '用 @ 指定特定数字员工处理需求（弹出 Agent 列表）',
            '用 /skill 手动调用某个技能包，执行精确动作',
            '点输入框附件按钮上传 Spec / 文档 / 截图，AI 直接基于文件回答',
            '右上角"分享"邀请同事协同会话（只读 / 可编辑）',
          ],
        },
      ],
    },
    {
      category: '任务与执行',
      items: [
        {
          title: '任务大盘使用',
          icon: 'dashboard',
          tags: '查看任务 / 查看运行日志 / 重跑失败任务',
          steps: [
            '左侧栏点击「任务大盘」，卡片网格展示当前所有运行 / 已完成任务',
            '点击任务卡片展开执行详情，查看 Workflow 步骤流和子任务进度',
            '失败任务可查看运行日志，常见原因：超时 / 技能调用失败 / 知识库未挂载',
            '长按卡片进入批量多选模式，可批量删除已完成/失败任务',
          ],
        },
        {
          title: '定时任务配置',
          icon: 'clock-circle',
          tags: 'Cron 表达式 / 预设周期 / 入参填写',
          steps: [
            '左侧栏「定时任务」点击"新建"',
            '选择要执行的数字员工 + 配置入参',
            '设置执行周期：可选预设（每天 / 每周 / 每月）或填 Cron 表达式',
            '保存后任务自动启用，执行结果在「任务大盘」可查',
          ],
        },
      ],
    },
    {
      category: '资源中心',
      items: [
        {
          title: '知识库挂载',
          icon: 'database',
          tags: '关联知识库到会话，让 AI 基于业务知识回答',
          resourcePage: 'kb',
          steps: [
            '点击左侧栏“资源中心”按钮，切到「知识库」Tab',
            '从列表中勾选要挂载的知识库（支持多选 + 环境切换 office / prod）',
            '挂载后 AI 回答会自动检索并引用相关内容，回答带来源标注',
          ],
        },
        {
          title: '技能挂载',
          icon: 'api',
          tags: '为 Agent 配置可调用的工具能力',
          steps: [
            '点击左侧栏“资源中心”按钮，切到「技能管理」Tab',
            '按筛选 tab 浏览：默认挂载 / 手动调用 / 未开启',
            '通过开关启用 / 禁用某个技能；用 /skill 可手动触发',
          ],
        },
        {
          title: 'KBPilot 配置',
          icon: 'cloud-sync',
          tags: '知识库 CI/CD 平台 — 自动采集、编译、维护结构化知识库',
          resourcePage: 'kbpilot',
          steps: [
            '点击左侧栏“资源中心”按钮，切到「KBPilot 配置」Tab',
            '配置 Git 仓库地址（push 地址 + 分支 + rootSubPath），确保 deploy key 权限就绪',
            `开启知识来源（知识库/${getImProductName()}/KM、Git 仓库、Agent 会话等）`,
            '设置同步执行时间（默认每天 05:00 自动运行），可选开启人工审核环节',
            '保存后 KBPilot 自动执行日常编译入库 + 内容保洁（死链/过期检测）',
          ],
        },
      ],
    },
    {
      category: '数字员工',
      items: [
        {
          title: '数字员工使用',
          icon: 'robot',
          tags: '浏览所有 Agent / 调用方式 / 参数配置',
          steps: [
            '左侧栏点击「数字员工」浏览所有 Agent（官方 + 项目组自研）',
            '在会话中用 @Agent名 直接调用，弹出参数表单按需填写',
            '复杂任务可在 Agent 详情页"参数编辑"中配置默认参数',
          ],
        },
      ],
    },
    {
      category: '报告与数据',
      items: [
        {
          title: '测试报告查看',
          icon: 'bar-chart',
          tags: '浏览报告 / 日志报告与 AI 资源回归报告双 Tab',
          steps: [
            '左侧栏点击「测试报告」进入报告列表页',
            '顶部切换 Tab：「日志报告」为用例执行结果，「AI 资源回归」为 BugAgent 视频检测报告',
            '点击报告卡片查看详情，包括用例通过率、Bug 列表、执行步骤回放',
          ],
        },
      ],
    },
  ] as GuideGroup[])
    .map((group) => ({
      ...group,
      items: group.items.filter((item) => !item.resourcePage || isResourcePageEnabled(item.resourcePage)),
    }))
    .filter((group) => group.items.length > 0);

  /** 功能操作指南底部资源外链 */
  readonly guideResources: { label: string; url: string }[] = [
    { label: '完整功能操作指南（含视频与截图）', url: '' },
    { label: '最佳案例库：项目组实战分享', url: '' },
  ].filter((link) => hasConfiguredUrl(link.url));

  setActiveNav(key: HelpCenterNavKey): void {
    this.activeNav = key;
    if (this.isMobileLayout) {
      this.mobilePane = 'content';
    }
  }

  /** 手机端：从内容页回到导航列表 */
  backToMobileNav(): void {
    if (!this.isMobileLayout) {
      return;
    }
    this.mobilePane = 'nav';
  }

  get activeNavLabel(): string {
    return this.navItems.find((item) => item.key === this.activeNav)?.label || '帮助中心';
  }

  private initMobileLayout(): void {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
      return;
    }
    this.mobileMediaQuery = window.matchMedia(MOBILE_MEDIA_QUERY);
    this.applyMobileLayout(this.mobileMediaQuery.matches);
    this.mobileMediaListener = (event: MediaQueryListEvent) => {
      this.applyMobileLayout(event.matches);
      this.cdr.markForCheck();
    };
    if (typeof this.mobileMediaQuery.addEventListener === 'function') {
      this.mobileMediaQuery.addEventListener('change', this.mobileMediaListener);
    } else {
      this.mobileMediaQuery.addListener(this.mobileMediaListener);
    }
  }

  private teardownMobileLayout(): void {
    if (!this.mobileMediaQuery || !this.mobileMediaListener) {
      return;
    }
    if (typeof this.mobileMediaQuery.removeEventListener === 'function') {
      this.mobileMediaQuery.removeEventListener('change', this.mobileMediaListener);
    } else {
      this.mobileMediaQuery.removeListener(this.mobileMediaListener);
    }
    this.mobileMediaQuery = undefined;
    this.mobileMediaListener = undefined;
  }

  private applyMobileLayout(isMobile: boolean): void {
    this.isMobileLayout = isMobile;
    if (!isMobile) {
      this.mobilePane = 'nav';
      this.pendingMobileContentNav = false;
      return;
    }
    if (this.pendingMobileContentNav) {
      this.mobilePane = 'content';
      this.pendingMobileContentNav = false;
    }
  }

  ngOnDestroy(): void {
    this.teardownMobileLayout();
  }

  openKnowledgeLink(link: { url: string }): void {
    const url = (link.url || this.kmTopicHomeUrl).trim();
    if (!hasConfiguredUrl(url)) {
      return;
    }
    openExternalUrl(url, 'noopener,noreferrer');
  }

  /** 跳转数字员工页面，并关闭设置弹窗 */
  goToDigitalWorkers(): void {
    this.requestClose.emit();
    this.router.navigate(['/digital-worker']);
  }

  /** 切换 FAQ 展开项 */
  toggleFaq(index: number): void {
    this.expandedFaqIndex = this.expandedFaqIndex === index ? -1 : index;
  }

  /** 切换功能指南卡片展开 */
  toggleGuide(groupIndex: number, itemIndex: number): void {
    const key = `${groupIndex}-${itemIndex}`;
    this.expandedGuideKey = this.expandedGuideKey === key ? '' : key;
  }

  /** 功能指南卡片是否展开 */
  isGuideOpen(groupIndex: number, itemIndex: number): boolean {
    return this.expandedGuideKey === `${groupIndex}-${itemIndex}`;
  }
}
