import { Component, Input, OnChanges, OnDestroy, OnInit, SimpleChanges, inject } from '@angular/core';
import { NzMessageService } from 'ng-zorro-antd/message';
import { Subject } from 'rxjs';
import { distinctUntilChanged, map, takeUntil } from 'rxjs/operators';

import { EXTERNAL_URLS, getImGroupBotAccount, getImProductName, hasConfiguredUrl, openExternalUrl } from '../../../config/app.config.helpers';
import { UserRoleService } from '../../../services/core/userRole.service';
import { ImBotConfigService } from '../../../services/im-config/im-bot-config.service';
import { ImBotConfigStore, ImBotGroupViewModel } from './im-bot-config.store';
import { GroupConfigDetail, ImBotGroupItem, ImBotSubView } from './im-bot-config.types';

/**
 * 官网「资源中心 -> Im机器人」宿主组件（028-Im-bot-settings）。
 * 顶部以能力区分（本期仅展示「群聊感知」），内部提供「群聊配置」与「项目规则」两个视图，
 * 直接跟随官网右上角全局项目组（UserRoleService.selectTeam），支持群名称/标识搜索、
 * 按行懒加载消息接收就绪态以及消费官网深链参数。
 */
@Component({
  selector: 'app-im-bot-config',
  templateUrl: './im-bot-config.component.html',
  styleUrls: ['./im-bot-config.component.less'],
  providers: [ImBotConfigStore],
})
export class ImBotConfigComponent implements OnInit, OnChanges, OnDestroy {
  @Input() deeplinkProjectId: number | null = null;
  @Input() deeplinkSessionId: string | null = null;

  readonly store = inject(ImBotConfigStore);
  readonly hasQaAgentChatUrl = hasConfiguredUrl(EXTERNAL_URLS.im.floatBall);
  readonly imName = getImProductName();

  searchKeywordInput = '';

  private currentGroupName = '';
  private readonly destroy$ = new Subject<void>();
  private deeplinkConsumed = false;

  constructor(
    private botConfigService: ImBotConfigService,
    private userRole: UserRoleService,
    private message: NzMessageService,
  ) {}

  ngOnInit(): void {
    this.userRole.selectTeamChange
      .pipe(
        map(
          groupName =>
            (
              groupName ??
              this.userRole.getSelectTeam() ??
              localStorage.getItem('selectTeam') ??
              ''
            ).trim(),
        ),
        distinctUntilChanged(),
        takeUntil(this.destroy$),
      )
      .subscribe(groupName => {
        this.onGlobalGroupChange(groupName);
      });
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (
      (changes['deeplinkProjectId'] && !changes['deeplinkProjectId'].firstChange) ||
      (changes['deeplinkSessionId'] && !changes['deeplinkSessionId'].firstChange)
    ) {
      this.deeplinkConsumed = false;
      this.applyDeeplinkIfNeeded();
    }
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  switchSubView(subView: ImBotSubView): void {
    if (this.store.activeSubView() === subView) {
      return;
    }
    this.store.setActiveSubView(subView);
    if (subView === 'project-rules') {
      const curPid = this.store.currentProject()?.id ?? null;
      if (curPid !== null) {
        this.loadProjectRules(curPid);
      } else {
        this.loadGroups();
      }
    } else {
      this.loadGroups();
    }
  }

  onFilterChange(): void {
    this.store.setSearchKeyword(this.searchKeywordInput);
    this.loadGroups();
  }

  onResetFilters(): void {
    this.searchKeywordInput = '';
    this.store.setSearchKeyword('');
    this.loadGroups();
  }

  loadGroups(): void {
    const projectId = this.store.currentProject()?.id ?? null;
    if (!projectId && !this.currentGroupName) {
      this.store.setGroupsSuccess([]);
      return;
    }
    this.store.setGroupsLoading(true);
    this.botConfigService
      .getGroups({
        projectId,
        groupName: this.currentGroupName,
        keyword: this.store.searchKeyword(),
      })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: res => {
          if (res.project) {
            this.store.setCurrentProject(res.project);
            if (this.store.activeSubView() === 'project-rules') {
              this.loadProjectRules(res.project.id);
            }
          }
          this.store.setGroupsSuccess(res.groups);
          this.lazyFetchGroupReadiness(res.groups);
        },
        error: () => {
          this.store.setGroupsError();
        },
      });
  }

  openGroupConfig(sessionId: string): void {
    this.store.openGroupDialog(sessionId);
    this.fetchActiveGroupDetail(sessionId);
  }

  reloadActiveGroupDetail(): void {
    const sid = this.store.activeGroupSessionId();
    if (sid) {
      this.store.openGroupDialog(sid);
      this.fetchActiveGroupDetail(sid);
    }
  }

  onGroupDialogClosed(): void {
    this.store.closeGroupDialog();
  }

  onGroupDetailUpdated(detail: GroupConfigDetail): void {
    this.store.setGroupDetailSuccess(detail);
  }

  onJumpToManageProjectRules(projectId: number): void {
    // 先关闭群配置对话框，再切换到项目规则视图定位当前项目，避免叠加双层对话框
    this.store.closeGroupDialog();
    this.store.setActiveSubView('project-rules');
    this.loadProjectRules(projectId);
  }

  reloadProjectRules(): void {
    const pid = this.store.currentProject()?.id ?? null;
    if (pid !== null) {
      this.loadProjectRules(pid);
    }
  }

  trackBySessionId(_index: number, item: ImBotGroupViewModel): string {
    return item.imSessionId;
  }

  openQaAgentBotChat(): void {
    openExternalUrl(EXTERNAL_URLS.im.floatBall, 'noopener,noreferrer');
  }

  private onGlobalGroupChange(groupName: string): void {
    this.currentGroupName = groupName;
    const allGroups = (this.userRole.allGroups || []) as Array<{ id?: number; name?: string }>;
    const matched = allGroups.find(g => g?.name === groupName);
    const projectId = matched?.id != null ? Number(matched.id) : null;

    if (groupName && projectId) {
      this.store.setCurrentProject({ id: projectId, name: groupName });
    } else if (!groupName) {
      this.store.setCurrentProject(null);
    }

    this.searchKeywordInput = '';
    this.store.setSearchKeyword('');
    this.store.closeGroupDialog();

    this.loadGroups();
    if (this.store.activeSubView() === 'project-rules' && projectId) {
      this.loadProjectRules(projectId);
    }
    this.applyDeeplinkIfNeeded();
  }

  private applyDeeplinkIfNeeded(): void {
    if (this.deeplinkConsumed) {
      return;
    }
    const targetSid = (this.deeplinkSessionId || '').trim();
    const targetPid = this.deeplinkProjectId;
    if (!targetSid && !targetPid) {
      return;
    }

    const allGroups = (this.userRole.allGroups || []) as Array<{ id?: number; name?: string }>;
    if (targetPid && allGroups.length > 0) {
      const targetGroup = allGroups.find(g => Number(g?.id) === Number(targetPid));
      if (!targetGroup || !targetGroup.name) {
        this.deeplinkConsumed = true;
        this.message.error('无权访问目标项目配置或权限已失效');
        return;
      }
      if (this.currentGroupName !== targetGroup.name) {
        this.userRole.changeSelectTeam(targetGroup.name);
        return;
      }
    }

    this.deeplinkConsumed = true;
    if (targetSid) {
      this.store.setActiveSubView('groups');
      this.openGroupConfig(targetSid);
    } else if (targetPid) {
      this.store.setActiveSubView('project-rules');
      this.loadProjectRules(targetPid);
    }
  }

  private fetchActiveGroupDetail(sessionId: string): void {
    this.botConfigService
      .getGroupDetail(sessionId)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: detail => {
          this.store.setGroupDetailSuccess(detail);
        },
        error: err => {
          this.store.setGroupDetailError();
          if (err?.status === 404 || err?.status === 403) {
            this.message.error('无权访问该群配置或目标群已解除项目组绑定');
          }
        },
      });
  }

  private loadProjectRules(projectId: number): void {
    this.store.setProjectRulesLoading(true);
    this.botConfigService
      .getProjectRules(projectId)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: res => {
          if (res.project) {
            this.store.setCurrentProject({
              id: res.project.id,
              name: res.project.name,
              canManage: !!res.canManage,
            });
          }
          this.store.setProjectRulesSuccess(res.rules ?? [], !!res.canManage);
        },
        error: () => {
          this.store.setProjectRulesError();
        },
      });
  }

  private lazyFetchGroupReadiness(groups: ImBotGroupItem[]): void {
    for (const grp of groups) {
      const sid = grp.imSessionId;
      this.store.setRowReadinessLoading(sid, true);
      this.botConfigService
        .getGroupReadiness(sid)
        .pipe(takeUntil(this.destroy$))
        .subscribe({
          next: readiness => {
            this.store.patchGroupReadiness(sid, readiness);
          },
          error: () => {
            this.store.patchGroupReadiness(sid, {
              state: 'unknown',
              reason: '无法确认官方订阅就绪状态',
              provider: 'official_subscribe',
            });
          },
        });
    }
  }
}
