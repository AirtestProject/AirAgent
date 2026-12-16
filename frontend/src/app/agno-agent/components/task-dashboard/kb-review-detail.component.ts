import { Component, OnInit, OnDestroy, TemplateRef, ViewChild } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { Subject } from 'rxjs';
import { takeUntil, finalize, filter, take } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { KbReviewService, KbReviewEntry, KbReviewSubmitter } from '../../../services/task-dashboard/kb-review.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { ChatMessageFile } from '@domain/chat-file';

/** 文件预览类型（对齐 knowledge-directory-preview 的 fileViewType 分派） */
type FileViewType = 'image' | 'video' | 'binary' | 'markdown' | 'html' | 'text' | 'unknown';

/** 树节点（提交人 / 文件） */
interface ReviewTreeNode {
  path: string;
  type: 'folder' | 'file';
  label?: string;
  kind?: 'submitter' | 'path';
  /** 关联的审核条目（file 节点） */
  entry?: KbReviewEntry;
  /** 所属提交人 username（file 节点） */
  submitter?: string;
  children?: ReviewTreeNode[];
}

/** LLM 预审提示状态 */
type HintState = 'ok' | 'gen' | 'timeout' | 'fail' | '';

/**
 * 知识库入库审核详情页。
 *
 * 路由：`/task-dashboard/kb-review/:id`
 * 与任务列表（`/task-dashboard`）同为 task-dashboard 壳的子路由。
 *
 * 左树数据来源：GET /knowledge/personal-kb/reviews，按提交人分组渲染。
 */
@Component({
  selector: 'app-kb-review-detail',
  templateUrl: './kb-review-detail.component.html',
  styleUrls: ['./kb-review-detail.component.less'],
})
export class KbReviewDetailComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();

  reviewId = '';
  groupName = '';
  subtitle = '共 0 项，待审核 0 项';

  /** 加载态 */
  loading = false;
  /** 加载错误 */
  loadError = '';

  /** 左树：按提交人分组 */
  tree: ReviewTreeNode[] = [];

  /** 展开的文件夹路径集合 */
  expanded = new Set<string>();
  /** 当前选中文件对应的 entry id */
  selectedEntryId: number | null = null;
  /** 扁平后的可见树行（带 depth，供 *ngFor 渲染） */
  visibleRows: { node: ReviewTreeNode; depth: number }[] = [];

  /** 文件内容预览状态 */
  fileLoading = false;
  fileErrorText = '';
  fileContent = '';
  fileViewType: FileViewType = 'unknown';
  /** HTML 预览文件（直接用接口返回 content，不做相对路径签名 URL 替换） */
  htmlPreviewFile: ChatMessageFile | null = null;

  /** 状态文案映射（后端 reviewStatus → 中文，兜底用 reviewStatusDisplay） */
  readonly statusLabels: Record<string, string> = {
    pending: '待审核',
    approved: '已通过',
    rejected: '未通过',
  };

  /** 审核中态（防止重复提交；按钮禁用） */
  deciding = false;

  /** 拒绝理由弹框模板 */
  @ViewChild('rejectReasonTpl', { static: true }) rejectReasonTpl!: TemplateRef<any>;
  /** 拒绝理由草稿（弹框内双向绑定） */
  rejectReasonDraft = '';

  /** 通过确认弹框模板 */
  @ViewChild('approveConfirmTpl', { static: true }) approveConfirmTpl!: TemplateRef<any>;
  /** 通过确认弹框文案 */
  approveConfirmText = '';

  constructor(
    private route: ActivatedRoute,
    private router: Router,
    private kbReviewService: KbReviewService,
    private userRole: UserRoleService,
    private modal: NzModalService,
    private message: NzMessageService,
  ) { }

  ngOnInit(): void {
    this.route.paramMap.pipe(takeUntil(this.destroy$)).subscribe((params) => {
      this.reviewId = params.get('id') ?? '';
    });

    // selectTeam 异步加载（UserRoleService 初始为 null，getUserGroup 返回后才赋值），
    // 必须订阅 selectTeamChange 等 emit；getSelectTeam() 同步取值在组件初始化时大概率拿不到。
    this.userRole.selectTeamChange
      .pipe(
        filter((name) => !!name),
        takeUntil(this.destroy$),
      )
      .subscribe((groupName) => {
        this.groupName = groupName || '';
        this.loadReviews();
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  /** 拉取审核列表 */
  loadReviews(): void {
    if (!this.groupName) {
      this.loadError = '未获取到当前项目组';
      return;
    }
    this.loading = true;
    this.loadError = '';
    this.kbReviewService
      .getReviews(this.groupName)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.loading = false)),
      )
      .subscribe({
        next: (resp) => {
          this.tree = this.buildTree(resp.results ?? []);
          this.tree.forEach((n) => {
            if (n.kind === 'submitter') this.expanded.add(n.path);
          });
          this.refreshRows();
          this.updateSubtitle();
        },
        error: (err) => {
          this.loadError = err?.message || '加载审核列表失败';
        },
      });
  }

  /** 把后端 submitter[] 转成树：提交人下按 s3Path 目录层级聚合 */
  private buildTree(submitters: KbReviewSubmitter[]): ReviewTreeNode[] {
    return submitters.map((s) => ({
      path: `submitter:${s.username}`,
      type: 'folder' as const,
      label: s.userDisplay || s.username,
      kind: 'submitter' as const,
      children: this.buildPathTree(s.entries ?? [], s.username),
    }));
  }

  /** 按 s3Path 聚合目录；首段作为提交人下第一层 */
  private buildPathTree(entries: KbReviewEntry[], submitter: string): ReviewTreeNode[] {
    const roots: ReviewTreeNode[] = [];

    entries.forEach((entry) => {
      const segments = entry.s3Path.split('/').filter(Boolean);
      const fileName = segments.pop() || entry.s3Path;
      let nodes = roots;
      let parentPath = `submitter:${submitter}`;

      segments.forEach((segment) => {
        parentPath = `${parentPath}/${segment}`;
        let folder = nodes.find((node) => node.type === 'folder' && node.path === parentPath);
        if (!folder) {
          folder = {
            path: parentPath,
            type: 'folder',
            label: segment,
            kind: 'path',
            children: [],
          };
          nodes.push(folder);
        }
        nodes = folder.children!;
      });

      nodes.push({
        path: `file:${entry.id}`,
        type: 'file',
        label: fileName,
        entry,
        submitter,
      });
    });

    return roots;
  }

  /** 返回任务大盘 */
  onBack(): void {
    this.router.navigate(['/task-dashboard']);
  }

  /** 切换文件夹展开/收起 */
  toggleFolder(path: string): void {
    if (this.expanded.has(path)) {
      this.expanded.delete(path);
    } else {
      this.expanded.add(path);
    }
    this.refreshRows();
  }

  /** 选中文件 */
  selectFile(entryId: number): void {
    this.selectedEntryId = entryId;
    const node = this.findFileNode(entryId);
    if (node?.entry) {
      this.loadFilePreview(node.entry);
    }
  }

  /** 拉取文件内容预览（GET /knowledge/personal-kb/preview） */
  private loadFilePreview(entry: KbReviewEntry): void {
    // 先根据文件名分派预览类型
    this.fileViewType = this.detectFileViewType(entry.s3Path);
    this.fileErrorText = '';
    this.fileContent = '';
    this.htmlPreviewFile = null;

    // 非文本文件（图片/视频/二进制）：preview 接口会返回 400，不调接口，直接显示不支持
    if (this.fileViewType === 'image' || this.fileViewType === 'video' || this.fileViewType === 'binary' || this.fileViewType === 'unknown') {
      this.fileLoading = false;
      return;
    }

    if (!this.groupName || !entry.s3Path) {
      this.fileLoading = false;
      return;
    }
    this.fileLoading = true;
    this.kbReviewService
      .previewFile(this.groupName, entry.s3Path)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.fileLoading = false)),
      )
      .subscribe({
        next: (resp) => {
          if (this.selectedEntryId !== entry.id) return;
          this.fileContent = resp.content || '';
          // HTML：直接构建预览文件（不做相对路径签名 URL 替换，相对资源可能加载失败）
          if (this.fileViewType === 'html') {
            this.htmlPreviewFile = {
              name: this.fileName(entry.s3Path),
              size: 0,
              type: 'text/html',
              content: this.fileContent,
            };
          }
        },
        error: (err) => {
          if (this.selectedEntryId !== entry.id) return;
          this.fileErrorText = err?.message || '文件内容加载失败，请稍后重试。';
        },
      });
  }

  /** 根据文件名扩展名判定预览类型 */
  private detectFileViewType(s3Path: string): FileViewType {
    const name = (s3Path || '').toLowerCase();
    if (/\.(png|jpe?g|gif|webp|svg|bmp|ico|tiff?|avif)$/.test(name)) return 'image';
    if (/\.(mp4|webm|ogg|mov|m4v|avi|mkv|wmv|flv|3gp|ts|m2ts)$/.test(name)) return 'video';
    if (/\.(pdf|zip|rar|7z|tar|gz|bz2|xz|docx?|xlsx?|pptx?|odt|ods|odp|psd|ai|aep|exe|dmg|iso|woff2?|ttf|eot|otf)$/.test(name)) return 'binary';
    if (/\.(md|markdown)$/.test(name)) return 'markdown';
    if (/\.(html?|htm)$/.test(name)) return 'html';
    if (/\.(txt|json|ya?ml|csv|tsv|log|conf|ini|env|sh|bash|py|js|ts|tsx|jsx|java|c|cpp|h|hpp|cs|go|rs|rb|php|swift|kt|scala|sql|xml|toml|yaml)$/.test(name)) return 'text';
    // 未知扩展名：尝试当文本读取
    return 'text';
  }

  /** 当前选中文件对应的 entry */
  get selectedEntry(): KbReviewEntry | null {
    const node = this.findFileNode(this.selectedEntryId);
    return node?.entry ?? null;
  }

  /** 根据 entryId 查找文件节点 */
  private findFileNode(entryId: number | null): ReviewTreeNode | null {
    if (entryId == null) return null;
    let found: ReviewTreeNode | null = null;
    const walk = (nodes: ReviewTreeNode[]) => {
      for (const n of nodes) {
        if (n.type === 'file' && n.entry?.id === entryId) {
          found = n;
          return;
        }
        if (n.children) walk(n.children);
      }
    };
    walk(this.tree);
    return found;
  }

  /** 从 s3Path 提取文件名 */
  fileName(path: string): string {
    return path.split('/').pop() ?? path;
  }



  /** 扁平化树为可见行（根据 expanded 过滤） */
  private refreshRows(): void {
    const rows: { node: ReviewTreeNode; depth: number }[] = [];
    const walk = (nodes: ReviewTreeNode[], depth: number) => {
      for (const n of nodes) {
        rows.push({ node: n, depth });
        if (n.type === 'folder' && this.expanded.has(n.path) && n.children) {
          walk(n.children, depth + 1);
        }
      }
    };
    walk(this.tree, 0);
    this.visibleRows = rows;
  }

  /** 更新副标题：统计总数与待审核数 */
  private updateSubtitle(): void {
    let total = 0;
    let pending = 0;
    const walk = (nodes: ReviewTreeNode[]) => {
      for (const n of nodes) {
        if (n.type === 'file' && n.entry) {
          total++;
          if (n.entry.reviewStatus === 'pending') pending++;
        } else if (n.children) {
          walk(n.children);
        }
      }
    };
    walk(this.tree);
    this.subtitle = `共 ${total} 项，待审核 ${pending} 项`;
  }

  /** 聚合文件夹下所有文件状态，返回最重的状态（pending > rejected > approved） */
  aggregateFolderStatus(node: ReviewTreeNode): string | null {
    const statuses = new Set<string>();
    const walk = (n: ReviewTreeNode) => {
      if (n.type === 'file' && n.entry) {
        statuses.add(n.entry.reviewStatus);
      } else if (n.children) {
        n.children.forEach(walk);
      }
    };
    walk(node);
    if (statuses.has('pending')) return 'pending';
    if (statuses.has('rejected')) return 'rejected';
    if (statuses.has('approved')) return 'approved';
    return null;
  }

  /** 单条审核决策：通过直接调接口；拒绝弹框输入理由 */
  decide(entryId: number, decision: 'approve' | 'reject'): void {
    if (this.deciding) return;
    const node = this.findFileNode(entryId);
    if (!node?.entry || node.entry.reviewStatus !== 'pending') return;

    if (decision === 'approve') {
      this.approveConfirmText = `确认通过该文件的入库审核？通过后文件将复制到目标知识库目录。`;
      this.openApproveConfirm(() => this.runSubmit([entryId], 'approved'));
      return;
    }
    // 拒绝：弹框输入理由
    this.rejectReasonDraft = '';
    this.modal
      .create<unknown, 'confirm' | 'cancel' | undefined>({
        nzContent: this.rejectReasonTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      })
      .afterClose.pipe(take(1), takeUntil(this.destroy$))
      .subscribe((result) => {
        if (result !== 'confirm') return;
        const reason = this.rejectReasonDraft.trim();
        this.runSubmit([entryId], 'rejected', reason || undefined);
      });
  }

  /** 批量通过/拒绝提交人下所有待审文件 */
  batchDecide(node: ReviewTreeNode, decision: 'approve' | 'reject', e: Event): void {
    e.stopPropagation();
    if (this.deciding) return;
    const ids: number[] = [];
    const collect = (n: ReviewTreeNode) => {
      if (n.type === 'file' && n.entry && n.entry.reviewStatus === 'pending') {
        ids.push(n.entry.id);
      } else if (n.children) {
        n.children.forEach(collect);
      }
    };
    collect(node);
    if (ids.length === 0) {
      this.message.info('该提交人下无待审文件');
      return;
    }

    if (decision === 'approve') {
      this.approveConfirmText = `确认批量通过该提交人下 ${ids.length} 个待审文件？通过后文件将复制到目标知识库目录。`;
      this.openApproveConfirm(() => this.runSubmit(ids, 'approved'));
      return;
    }
    // 批量拒绝：弹框输入统一理由
    this.rejectReasonDraft = '';
    this.modal
      .create<unknown, 'confirm' | 'cancel' | undefined>({
        nzContent: this.rejectReasonTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      })
      .afterClose.pipe(take(1), takeUntil(this.destroy$))
      .subscribe((result) => {
        if (result !== 'confirm') return;
        const reason = this.rejectReasonDraft.trim();
        this.runSubmit(ids, 'rejected', reason || undefined);
      });
  }

  /** 打开通过二次确认弹框；确认后执行回调 */
  private openApproveConfirm(onConfirm: () => void): void {
    this.modal
      .create<unknown, 'confirm' | 'cancel' | undefined>({
        nzContent: this.approveConfirmTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      })
      .afterClose.pipe(take(1), takeUntil(this.destroy$))
      .subscribe((result) => {
        if (result !== 'confirm') return;
        onConfirm();
      });
  }

  /**
   * 调批量审核接口并乐观更新。
   * 失败回滚 status / display，成功提示 updatedCount。
   */
  private runSubmit(ids: number[], action: 'approved' | 'rejected', rejectReason?: string): void {    if (!this.groupName || ids.length === 0) return;
    this.deciding = true;

    // 乐观更新：先改本地状态，便于即时反馈
    const snapshot = ids.map((id) => {
      const node = this.findFileNode(id);
      const prev = node?.entry?.reviewStatus;
      const prevDisplay = node?.entry?.reviewStatusDisplay;
      if (node?.entry) {
        node.entry.reviewStatus = action;
        node.entry.reviewStatusDisplay = this.statusLabels[action];
      }
      return { id, prev, prevDisplay };
    });
    this.updateSubtitle();

    this.kbReviewService
      .submitReviews(this.groupName, ids, action, rejectReason)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.deciding = false)),
      )
      .subscribe({
        next: (resp) => {
          const n = resp?.updatedCount ?? ids.length;
          this.message.success(`${action === 'approved' ? '通过' : '拒绝'}成功，共 ${n} 项`);
        },
        error: (err) => {
          // 回滚
          snapshot.forEach(({ id, prev, prevDisplay }) => {
            const node = this.findFileNode(id);
            if (node?.entry && prev) {
              node.entry.reviewStatus = prev as KbReviewEntry['reviewStatus'];
              node.entry.reviewStatusDisplay = prevDisplay ?? this.statusLabels[prev];
            }
          });
          this.updateSubtitle();
          this.message.error(err?.message || '审核操作失败，请稍后重试');
        },
      });
  }

  /** 树行左侧缩进 */
  rowPadding(depth: number): string {
    return `${6 + depth * 14}px`;
  }

  /** 文件夹显示名 */
  folderLabel(node: ReviewTreeNode): string {
    return node.label ?? node.path.split('/').pop() ?? node.path;
  }

  /** 提交人首字母头像 */
  submitterInitial(label: string): string {
    return label ? label[0].toUpperCase() : '?';
  }

  /** *ngFor trackBy */
  trackByPath(_: number, row: { node: ReviewTreeNode; depth: number }): string {
    return row.node.path;
  }
}
