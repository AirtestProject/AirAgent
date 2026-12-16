import { Component, OnDestroy, OnInit } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { Subject, interval } from 'rxjs';
import { distinctUntilChanged, filter, map, take, takeUntil, timeout } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { AgentChatInputRefService } from '../../../../services/chat/agent-chat-input-ref.service';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { WsUploadedFile } from '../../../../services/chat/agent-ws-stream.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { WebSocketService } from '../../../../services/core/web-socket.service';
import {
  canOpenImClient,
  EXTERNAL_URLS,
  hasConfiguredUrl,
  shouldDisableFrontendSkillInject,
} from '@config/app.config.helpers';

type DemoQuickActionType = 'spec' | 'kb' | 'bug' | 'shop-rate';

@Component({
  selector: 'app-agno-agent-chat-blank-state',
  templateUrl: './agno-agent-chat-blank-state.component.html',
  styleUrls: ['./agno-agent-chat-blank-state.component.less']
})
export class AgnoAgentChatBlankStateComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();
  private currentGroupName = '';
  isDemoGroup = false;
  /**
   * demo 快捷发起栏：
   * - 未配置 Im.openClient，或
   * - auth 且启用了非 OIDC 登录（开源对外形态）
   * 时整块隐藏。
   */
  private readonly demoEnabled = canOpenImClient() && !shouldDisableFrontendSkillInject();
  activeTab: 'recent' | 'task' = 'recent';

  readonly demoQuickActions: Array<{ type: DemoQuickActionType; label: string }> = (
    [
      { type: 'spec', label: '帮我分析下Redmine的spec文档' },
      { type: 'kb', label: '帮我对知识库进行知识转化' },
      { type: 'bug', label: '检查测试任务全部测试用例是否通过' },
      { type: 'shop-rate', label: '测试商店刷新出物品等级的概率' },
    ] as Array<{ type: DemoQuickActionType; label: string }>
  ).filter((item) => item.type !== 'shop-rate' || hasConfiguredUrl(EXTERNAL_URLS.demo.shopRateLog));

  constructor(
    private userRole: UserRoleService,
    private inputRef: AgentChatInputRefService,
    private chatState: AgentChatStateService,
    private route: ActivatedRoute,
    private router: Router,
    private webSocketService: WebSocketService,
    private msg: NzMessageService
  ) {}

  ngOnInit(): void {
    this.currentGroupName = (this.userRole.getSelectTeam() ?? '').trim();
    this.isDemoGroup = this.demoEnabled && this.currentGroupName === '_demo';

    // 同步 activeTab
    this.activeTab = this.chatState.getState().activeTab ?? 'recent';
    this.chatState.state$.pipe(
      map((s) => s.activeTab ?? 'recent'),
      distinctUntilChanged(),
      takeUntil(this.destroy$)
    ).subscribe((tab) => {
      this.activeTab = tab;
    });

    this.userRole.selectTeamChange.pipe(
      map((groupName) => String(groupName ?? '').trim()),
      distinctUntilChanged(),
      takeUntil(this.destroy$)
    ).subscribe((groupName) => {
      this.currentGroupName = groupName;
      this.isDemoGroup = this.demoEnabled && groupName === '_demo';
    });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  /** 切换会话类型，同步到 chatState（session 列表 tab 会自动跟随） */
  switchSessionType(tab: 'recent' | 'task'): void {
    if (this.activeTab === tab) return;
    this.activeTab = tab;
    this.chatState.update({ activeTab: tab });
  }

  runDemoQuickAction(type: DemoQuickActionType): void {
    const prompt = this.resolveDemoPrompt(type);
    const uploadedFiles = this.resolveDemoUploadedFiles(type);
    const bmDocsets = this.resolveDemoBmDocsets(type);
    const targetGroup = '_demo';
    const currentGroup = (this.userRole.getSelectTeam() ?? '').trim();

    if (currentGroup === targetGroup) {
      this.startNewSessionAndSubmit(prompt, uploadedFiles, bmDocsets);
      return;
    }

    this.userRole.selectTeamChange.pipe(
      map((groupName) => String(groupName ?? '').trim()),
      filter((groupName) => groupName === targetGroup),
      take(1)
    ).subscribe(() => {
      this.waitWsConnectedThenStart(prompt, uploadedFiles, bmDocsets);
    });

    this.userRole.changeSelectTeam(targetGroup);
  }

  private resolveDemoPrompt(type: DemoQuickActionType): string {
    if (type === 'spec') return '/sepc-analyze-skill-demo 帮我分析下Redmine单号42785的spec文档';
    if (type === 'kb') return '/top-real-knowledge-manage 帮我对远程知识库进行知识转化';
    if (type === 'shop-rate') {
      return `根据日志文件，分析以下测试用例是否通过：
 测试点：测试商店刷新出物品等级的概率
预期目标：商店等级为1级时，1费1星，2费1星，3费1星，4费1星，5费1星，6费1星分别出现的概率是10%,50%,24%,10%,5%,1%； 商店等级为9级时，1费1星，2费1星，3费1星，4费1星，5费1星，6费1星分别出现的概率是20%,30%,20%,10%,10%,10%`;
    }
    return '检查TestAgent测试任务session为b5a87c20的全部测试用例是否通过';
  }

  private resolveDemoBmDocsets(type: DemoQuickActionType): any[] {
    if (type !== 'kb') {
      return [];
    }

    return [
      {
        env: 'office',
        name: 'test',
        docsetId: 'docset_1775131864652',
        hierarchicalLabels: []
      }
    ];
  }

  private resolveDemoUploadedFiles(type: DemoQuickActionType): WsUploadedFile[] {
    if (type !== 'shop-rate') {
      return [];
    }

    return [
      {
        url: EXTERNAL_URLS.demo.shopRateLog,
        name: 'demo-商店刷新概率.log',
        type: 'text/plain; charset=utf-8',
        size: 14265604
      }
    ];
  }

  private startNewSessionAndSubmit(prompt: string, uploadedFiles: WsUploadedFile[] = [], bmDocsets: any[] = []): void {
    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    this.chatState.setSelectedBmDocsets(bmDocsets);
    const currentParams = { ...this.route.snapshot.queryParams };
    delete currentParams.session;
    this.router.navigate(['/'], {
      queryParams: currentParams,
      replaceUrl: true
    });

    this.inputRef.inputMessage = prompt;
    this.inputRef.setInjectedUploadedFiles(uploadedFiles);
    this.inputRef.notifyUserInput(prompt);

    requestAnimationFrame(() => {
      const editor = document.querySelector('.agno-input__field') as HTMLDivElement | null;
      if (!editor) {
        return;
      }
      editor.focus();
      const selection = window.getSelection();
      if (!selection) {
        return;
      }
      const range = document.createRange();
      range.selectNodeContents(editor);
      range.collapse(false);
      selection.removeAllRanges();
      selection.addRange(range);
      this.submitWhenReady();
    });
  }

  private submitWhenReady(): void {
    interval(120).pipe(
      filter(() => this.webSocketService.isConnected('chat') && this.inputRef.getCanSend()),
      take(1),
      timeout(8000),
      takeUntil(this.destroy$)
    ).subscribe({
      next: () => {
        this.inputRef.submit();
        // 清空 selectedBmDocsets 以防影响后续操作
        this.chatState.setSelectedBmDocsets([]);
      },
      error: () => this.msg.warning('自动发送失败，请点击发送按钮重试')
    });
  }

  private waitWsConnectedThenStart(prompt: string, uploadedFiles: WsUploadedFile[], bmDocsets: any[] = []): void {
    interval(150).pipe(
      filter(() => this.webSocketService.isConnected('chat')),
      take(1),
      timeout(10000),
      takeUntil(this.destroy$)
    ).subscribe({
      next: () => this.startNewSessionAndSubmit(prompt, uploadedFiles, bmDocsets),
      error: () => this.msg.warning('切换组后等待 WS 连接超时，请稍后重试')
    });
  }
}
