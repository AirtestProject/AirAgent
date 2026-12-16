import { computed } from '@angular/core';
import { patchState, signalStore, withComputed, withMethods, withState } from '@ngrx/signals';

import { getImGroupBotAccount } from '../../../config/app.config.helpers';
import {
  GroupConfigDetail,
  ImBotGroupItem,
  ImBotSubView,
  ProjectSharedRule,
  ProjectSummary,
  ReadinessStatus,
} from './im-bot-config.types';

export interface ImBotGroupViewModel extends ImBotGroupItem {
  displayName: string;
  projectRuleSummaryText: string;
  groupRuleSummaryText: string;
  readinessLabel: string;
  readinessBadgeClass: string;
  readinessTooltip: string;
}

export interface ImBotConfigState {
  activeSubView: ImBotSubView;
  currentProject: ProjectSummary | null;

  searchKeyword: string;
  groups: ImBotGroupItem[];
  groupsLoading: boolean;
  groupsError: boolean;
  readinessLoadingMap: Record<string, boolean>;

  activeGroupDialogVisible: boolean;
  activeGroupSessionId: string | null;
  activeGroupDetail: GroupConfigDetail | null;
  activeGroupDetailLoading: boolean;
  activeGroupDetailError: boolean;

  projectRules: ProjectSharedRule[];
  projectRulesCanManage: boolean;
  projectRulesLoading: boolean;
  projectRulesError: boolean;
}

const initialState: ImBotConfigState = {
  activeSubView: 'groups',
  currentProject: null,

  searchKeyword: '',
  groups: [],
  groupsLoading: false,
  groupsError: false,
  readinessLoadingMap: {},

  activeGroupDialogVisible: false,
  activeGroupSessionId: null,
  activeGroupDetail: null,
  activeGroupDetailLoading: false,
  activeGroupDetailError: false,

  projectRules: [],
  projectRulesCanManage: false,
  projectRulesLoading: false,
  projectRulesError: false,
};

function formatReadinessMeta(
  readiness: ReadinessStatus | undefined,
  isLoading: boolean,
): { label: string; badgeClass: string; tooltip: string } {
  if (isLoading || readiness?.reason === 'loading') {
    return {
      label: '检查中...',
      badgeClass: 'readiness-tag--loading',
      tooltip: '正在检查消息接收能力就绪状态',
    };
  }
  // 群聊管理助手账号由配置注入；未配置时文案不拼账号，避免出现空括号
  const botAccount = getImGroupBotAccount();
  const botLabel = botAccount ? `（${botAccount}）` : '';
  if (readiness?.state === 'ready') {
    return {
      label: '已就绪',
      badgeClass: 'readiness-tag--ready',
      tooltip: '官方订阅渠道已就绪，可接收群消息',
    };
  }
  if (readiness?.state === 'not_ready') {
    return {
      label: '未就绪',
      badgeClass: 'readiness-tag--not-ready',
      tooltip:
        readiness.reason || '官方订阅尚未就绪，请先申请官方订阅并等待首条消息到达',
    };
  }
  return {
    label: '状态未知',
    badgeClass: 'readiness-tag--unknown',
    tooltip: readiness?.reason || '尚未申请官方订阅，请在群配置中申请',
  };
}

export const ImBotConfigStore = signalStore(
  withState(initialState),
  withComputed(store => ({
    /** 预计算群列表视图模型，避免模板内方法热调用 */
    groupViewModels: computed<ImBotGroupViewModel[]>(() => {
      const loadingMap = store.readinessLoadingMap();
      return store.groups().map(item => {
        const isRowLoading = !!loadingMap[item.imSessionId];
        const meta = formatReadinessMeta(item.readiness, isRowLoading);
        const pCount = item.projectRuleRefCount ?? { enabled: 0, total: 0 };
        const gCount = item.groupRuleCount ?? { enabled: 0, total: 0 };
        return {
          ...item,
          displayName: (item.name || '').trim() || item.imSessionId,
          projectRuleSummaryText: `启用 ${pCount.enabled} / 共 ${pCount.total}`,
          groupRuleSummaryText: `启用 ${gCount.enabled} / 共 ${gCount.total}`,
          readinessLabel: meta.label,
          readinessBadgeClass: meta.badgeClass,
          readinessTooltip: meta.tooltip,
        };
      });
    }),
    hasFilterConditions: computed(
      () => store.searchKeyword().trim().length > 0,
    ),
  })),
  withMethods(store => ({
    setActiveSubView(subView: ImBotSubView): void {
      patchState(store, { activeSubView: subView });
    },
    setCurrentProject(project: ProjectSummary | null): void {
      patchState(store, { currentProject: project });
    },
    setSearchKeyword(keyword: string): void {
      patchState(store, { searchKeyword: keyword });
    },
    setGroupsLoading(loading: boolean): void {
      patchState(store, { groupsLoading: loading, groupsError: false });
    },
    setGroupsSuccess(groups: ImBotGroupItem[]): void {
      patchState(store, { groups, groupsLoading: false, groupsError: false });
    },
    setGroupsError(): void {
      patchState(store, { groupsLoading: false, groupsError: true });
    },
    setRowReadinessLoading(sessionId: string, loading: boolean): void {
      patchState(store, {
        readinessLoadingMap: {
          ...store.readinessLoadingMap(),
          [sessionId]: loading,
        },
      });
    },
    patchGroupReadiness(sessionId: string, readiness: ReadinessStatus): void {
      const nextGroups = store.groups().map(g =>
        g.imSessionId === sessionId ? { ...g, readiness } : g,
      );
      const nextLoadingMap = { ...store.readinessLoadingMap(), [sessionId]: false };
      patchState(store, { groups: nextGroups, readinessLoadingMap: nextLoadingMap });
    },
    openGroupDialog(sessionId: string): void {
      patchState(store, {
        activeGroupDialogVisible: true,
        activeGroupSessionId: sessionId,
        activeGroupDetail: null,
        activeGroupDetailLoading: true,
        activeGroupDetailError: false,
      });
    },
    closeGroupDialog(): void {
      patchState(store, {
        activeGroupDialogVisible: false,
        activeGroupSessionId: null,
        activeGroupDetail: null,
        activeGroupDetailLoading: false,
        activeGroupDetailError: false,
      });
    },
    setGroupDetailSuccess(detail: GroupConfigDetail): void {
      patchState(store, {
        activeGroupDetail: detail,
        activeGroupDetailLoading: false,
        activeGroupDetailError: false,
      });
      this.syncGroupSummaryFromDetail(detail);
    },
    setGroupDetailError(): void {
      patchState(store, {
        activeGroupDetailLoading: false,
        activeGroupDetailError: true,
      });
    },
    syncGroupSummaryFromDetail(detail: GroupConfigDetail): void {
      const ownEnabled = detail.groupRules.filter(r => r.enabled).length;
      const ownTotal = detail.groupRules.length;
      const refEnabled = detail.projectRuleRefs.filter(r => r.effective).length;
      const refTotal = detail.projectRuleRefs.length;

      const nextGroups = store.groups().map(g =>
        g.imSessionId === detail.imSessionId
          ? {
              ...g,
              name: detail.name,
              awarenessEnabled: detail.awarenessEnabled,
              readiness: detail.readiness,
              groupRuleCount: { enabled: ownEnabled, total: ownTotal },
              projectRuleRefCount: { enabled: refEnabled, total: refTotal },
            }
          : g,
      );
      patchState(store, { groups: nextGroups });
    },
    setProjectRulesLoading(loading: boolean): void {
      patchState(store, { projectRulesLoading: loading, projectRulesError: false });
    },
    setProjectRulesSuccess(rules: ProjectSharedRule[], canManage: boolean): void {
      patchState(store, {
        projectRules: rules,
        projectRulesCanManage: canManage,
        projectRulesLoading: false,
        projectRulesError: false,
      });
    },
    setProjectRulesError(): void {
      patchState(store, { projectRulesLoading: false, projectRulesError: true });
    },
  })),
);
