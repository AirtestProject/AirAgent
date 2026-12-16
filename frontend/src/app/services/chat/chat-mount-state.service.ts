import { Injectable } from '@angular/core';
import { forkJoin, Observable, of } from 'rxjs';
import { catchError, map, switchMap, tap } from 'rxjs/operators';
import {
  DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY,
  DEFAULT_MOUNT_SKILLS_GLOBAL_KEY,
  EVAL_MODULE_ENABLED,
  EVAL_RULE_SKILL,
  MANUAL_DOCSETS_GLOBAL_KEY,
  MANUAL_SKILLS_GLOBAL_KEY,
  SUGGEST_WORKERS_GLOBAL_KEY,
} from '@domain/mount';
import { AgentSkillsService, EnabledDocset, EnabledSkill } from '../settings/agent-skills.service';
import { DigitalWorkerService } from '../digital-worker/digital-worker.service';
import { GlobalStateService } from '../core/globalState.service';
import { UserRoleService } from '../core/userRole.service';
import { shouldDisableFrontendSkillInject } from '@config/app.config.helpers';

/**
 * 聊天输入栏消费的挂载数据（skill / 知识库 / 推荐数字员工）写入 GlobalState。
 * 必须由壳在进 Chat 前刷新；不得依赖 Settings 弹层挂载（Settings 已动态加载）。
 */
@Injectable({ providedIn: 'root' })
export class ChatMountStateService {
  constructor(
    private agentSkillsService: AgentSkillsService,
    private digitalWorkerService: DigitalWorkerService,
    private globalState: GlobalStateService,
    private userRoleService: UserRoleService
  ) {}

  /** 注册空 key，避免订阅方先于数据到达时拿不到 subject */
  ensureRegistered(): void {
    this.globalState.register(MANUAL_SKILLS_GLOBAL_KEY, []);
    this.globalState.register(DEFAULT_MOUNT_SKILLS_GLOBAL_KEY, []);
    this.globalState.register(MANUAL_DOCSETS_GLOBAL_KEY, []);
    this.globalState.register(DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY, []);
    this.globalState.register(SUGGEST_WORKERS_GLOBAL_KEY, []);
  }

  /** 拉取当前（或指定）项目组的挂载列表并 notify GlobalState */
  refreshAll(groupName?: string): void {
    this.ensureRegistered();
    const group = (groupName ?? this.userRoleService.getSelectTeam() ?? '').trim();
    if (!group) {
      this.notifySkills([]);
      this.notifyDocsets([]);
      this.globalState.notify(SUGGEST_WORKERS_GLOBAL_KEY, []);
      return;
    }

    forkJoin({
      skills: this.agentSkillsService.getEnabledSkills({ groupName: group }).pipe(catchError(() => of([] as EnabledSkill[]))),
      docsets: this.agentSkillsService.getEnabledDocsets({ groupName: group }).pipe(catchError(() => of([] as EnabledDocset[]))),
      workers: this.digitalWorkerService.getSuggestWorkersWithSchema(group).pipe(catchError(() => of([]))),
    }).subscribe(({ skills, docsets, workers }) => {
      this.notifySkills(skills ?? []);
      this.notifyDocsets(docsets ?? []);
      this.globalState.notify(SUGGEST_WORKERS_GLOBAL_KEY, workers ?? []);
    });
  }

  /**
   * 确保评测 skill（digital-worker-eval-metrics）已对本项目组启用为手动调用。
   * 已启用且为默认挂载时会改为手动；成功后刷新 GlobalState。
   * 评测模块关闭，或开源对外登录（auth + 非 OIDC）禁止前端注入时，直接返回 false。
   */
  ensureEvalRuleSkillEnabled(groupName?: string): Observable<boolean> {
    if (!EVAL_MODULE_ENABLED || shouldDisableFrontendSkillInject()) return of(false);

    const group = (groupName ?? this.userRoleService.getSelectTeam() ?? '').trim();
    if (!group) return of(false);

    return this.agentSkillsService.getEnabledSkills({ groupName: group }).pipe(
      switchMap((skills) => {
        const existing = (skills ?? []).find((s) => s?.skillId === EVAL_RULE_SKILL.skillId);
        if (!existing) {
          return this.agentSkillsService
            .enableSkill({
              skillId: EVAL_RULE_SKILL.skillId,
              skillName: EVAL_RULE_SKILL.skillName,
              displayName: EVAL_RULE_SKILL.displayName,
              groupName: group,
              description: EVAL_RULE_SKILL.description,
              currentVersion: EVAL_RULE_SKILL.currentVersion,
              category: EVAL_RULE_SKILL.category,
            })
            .pipe(
              switchMap((res: any) => {
                const enabledId = res?.id as number | undefined;
                if (res?.defaultMount && enabledId) {
                  return this.agentSkillsService
                    .updateSkillEnabledMount(enabledId, { defaultMount: false, groupName: group })
                    .pipe(map(() => true));
                }
                return of(true);
              })
            );
        }
        if (existing.defaultMount && existing.id) {
          return this.agentSkillsService
            .updateSkillEnabledMount(existing.id, { defaultMount: false, groupName: group })
            .pipe(map(() => true));
        }
        return of(true);
      }),
      tap(() => this.refreshAll(group)),
      catchError(() => of(false))
    );
  }

  private notifySkills(skills: EnabledSkill[]): void {
    this.globalState.notify(
      MANUAL_SKILLS_GLOBAL_KEY,
      skills.filter((s) => !s.defaultMount)
    );
    this.globalState.notify(
      DEFAULT_MOUNT_SKILLS_GLOBAL_KEY,
      skills.filter((s) => !!s.defaultMount)
    );
  }

  private notifyDocsets(docsets: EnabledDocset[]): void {
    this.globalState.notify(
      MANUAL_DOCSETS_GLOBAL_KEY,
      docsets.filter((d) => !d.defaultMount)
    );
    this.globalState.notify(
      DEFAULT_MOUNT_DOCSETS_GLOBAL_KEY,
      docsets.filter((d) => !!d.defaultMount)
    );
  }
}
