import { Injectable, TemplateRef, inject } from '@angular/core';
import { Router } from '@angular/router';
import { take } from 'rxjs/operators';
import { NzModalService } from 'ng-zorro-antd/modal';
import { UserRoleService } from '../core/userRole.service';

/**
 * 数据看板「点击项目组切组」共享逻辑。
 *
 * 行为（新开页面）：
 *   - 同组（或目标为空）：直接返回，不做任何操作
 *   - 不同组：弹出统一确认框（agno-confirm-modal 样式，模板由调用方提供）
 *     - 用户确认 → 新开标签页打开首页并携带 ?switchTeam=<目标组>，由首页读取后执行切组
 *     - 用户取消 → 无副作用
 *
 * 当前页保持不动（不切组、不清 session），切组动作完全在新标签页内完成。
 * 与首页 nz-select 切组（AgnoAgentPageComponent.performGroupSwitch）保持一致的切组语义，
 * 由 AgnoAgentPageComponent 作为深链接收方执行：清旧 session → changeSelectTeam。
 *
 * 注意：本服务依赖 NzModalService，不使用 providedIn: 'root'，
 * 在 DataDashboardModule 的 providers 中显式注册，确保与看板页同注入器。
 */
@Injectable()
export class DashboardGroupSwitchService {
  private readonly modal = inject(NzModalService);
  private readonly userRoleService = inject(UserRoleService);
  private readonly router = inject(Router);

  /**
   * 点击数据看板项目组单元格：同组不切换；不同组弹确认框，确认后新开标签页切组并跳首页。
   * @param targetGroup 目标项目组名
   * @param contentTpl  确认框内容模板（由调用方组件提供，绑定目标组名展示）
   */
  confirmAndSwitch(targetGroup: string, contentTpl: TemplateRef<void>): void {
    const current = (this.userRoleService.getSelectTeam() || '').trim();
    // 同组或目标为空：不切换
    if (!targetGroup || targetGroup === current) return;

    this.modal
      .create<unknown, 'confirm' | 'cancel' | undefined>({
        nzContent: contentTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      })
      .afterClose.pipe(take(1))
      .subscribe((result) => {
        if (result !== 'confirm') return;
        // 新开标签页：首页读取 ?switchTeam 后执行清旧 session + changeSelectTeam
        const url = this.router.serializeUrl(
          this.router.createUrlTree(['/'], { queryParams: { switchTeam: targetGroup } })
        );
        window.open(url, '_blank', 'noopener');
      });
  }
}
