import { Component, HostListener, Input, OnChanges, OnDestroy, SimpleChanges, ViewChild, ElementRef, AfterViewInit, TemplateRef, ChangeDetectorRef } from '@angular/core';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService, NzModalRef } from 'ng-zorro-antd/modal';
import { firstValueFrom } from 'rxjs';
import { take } from 'rxjs/operators';
import { HttpEvent, HttpEventType } from '@angular/common/http';
import { ChatMessageFile } from '@domain/chat-file';
import { isFileViewerPreviewable } from '@domain/file-viewer';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import {
  S3BrowserBatchUploadEntry,
  S3BrowserDownloadFileResponse,
  S3BrowserFileResponse,
  S3BrowserService,
  S3BrowserTreeItem,
  PersonalKbCollectItem,
  PersonalKbCollectEntry,
  CollectStatus
} from '../../../services/core/s3-browser.service';
import { KbConfig, KbpilotConfigService } from '../../../services/settings/kbpilot-config.service';

@Component({
  selector: 'app-knowledge-directory-preview',
  templateUrl: './knowledge-directory-preview.component.html',
  styleUrls: ['./knowledge-directory-preview.component.less']
})
export class KnowledgeDirectoryPreviewComponent implements OnChanges, OnDestroy, AfterViewInit {
  @Input() groupName = '';
  @Input() refreshKey = 0;
  /** 打开后自动定位到指定路径（文件或目录）；缺省不做定位 */
  @Input() initialPath = '';
  /** 初始根类型：'group' 组目录 / 'personal' 个人目录 */
  @Input() initialRoot: 'group' | 'personal' = 'group';
  @ViewChild('editorContainer', { static: false }) editorContainer?: ElementRef;
  @ViewChild('newDirInput', { static: false }) newDirInput?: ElementRef<HTMLInputElement>;
  @ViewChild('newFileInput', { static: false }) newFileInput?: ElementRef<HTMLInputElement>;
  @ViewChild('uploadFileInput', { static: false }) uploadFileInput?: ElementRef<HTMLInputElement>;
  @ViewChild('contextMenuRef', { static: false }) contextMenuRef?: ElementRef<HTMLDivElement>;
  @ViewChild('collectModalTpl', { static: false }) collectModalTpl?: TemplateRef<unknown>;
  @ViewChild('withdrawConfirmTpl', { static: false }) withdrawConfirmTpl?: TemplateRef<unknown>;
  @ViewChild('updatePendingConfirmTpl', { static: false }) updatePendingConfirmTpl?: TemplateRef<unknown>;

  loading = false;
  treeLoading = false;
  errorText = '';
  rootNodes: TreeNode[] = [];
  selected: TreeNode | null = null;
  fileLoading = false;
  fileErrorText = '';
  selectedFileData: S3BrowserFileResponse | null = null;
  downloadErrorText = '';
  downloading = false;
  deleting = false;
  saving = false;
  selectedPaths = new Set<string>();
  contextMenuVisible = false;
  contextMenuX = 0;
  contextMenuY = 0;
  contextMenuTargetPath = '';
  contextMenuTargetType: 'dir' | 'file' | 'blank' = 'blank';
  currentRoot: 'personal' | 'group' = 'personal';
  editMode = false;
  editContent = '';
  creatingDir = false;
  creatingDirParentPath = '';
  creatingDirName = '';
  creatingDirLevel = 0;
  creatingDirSubmitting = false;
  creatingFile = false;
  creatingFileParentPath = '';
  creatingFileName = '';
  creatingFileLevel = 0;
  creatingFileSubmitting = false;
  uploadingFile = false;
  uploadProgressPercent = 0;
  uploadProgressText = '';
  copyingToGroup = false;
  dragUploadActive = false;
  dragUploadTargetPath = '';
  /** 多选模式（仅个人目录）：开启后每行显示勾选框 + 底部操作横条 */
  multiSelectMode = false;
  /** 收录弹窗待提交的 items（顶层项 {path, type}，用于 API 调用与弹窗展示） */
  collectModalItems: PersonalKbCollectItem[] = [];
  /** 收录弹窗来源：'single' 单选右键 / 'multi' 多选模式底部按钮 */
  private collectModalSource: 'single' | 'multi' = 'single';
  /** 收录提交中 */
  submittingCollect = false;
  /** 撤回推送提交中 */
  withdrawingCollect = false;
  /** 撤回推送目标节点 */
  withdrawTargetNode: TreeNode | null = null;
  /** 撤回推送确认弹窗 NzModalRef */
  private withdrawConfirmModalRef: NzModalRef | null = null;
  /** 更新推送（覆盖待审内容）提交中 */
  updatingPendingCollect = false;
  /** 更新推送目标节点 */
  updatePendingTargetNode: TreeNode | null = null;
  /** 更新推送确认弹窗 NzModalRef */
  private updatePendingConfirmModalRef: NzModalRef | null = null;
  /** 个人知识库审核开关（来自 GET /knowledge/config；true 时收录文案改为「审核通过后自动入库」并隐藏 17:00 警告） */
  personalReviewEnabled = false;
  /** 收录弹窗 NzModalRef */
  private collectModalRef: NzModalRef | null = null;
  private editOriginalContent = '';
  editErrorText = '';
  private lastSelectedPath = '';
  private fileCache = new Map<string, S3BrowserFileResponse>();
  private rootStateCache = new Map<'personal' | 'group', RootState>();
  private rootVersions = new Map<'personal' | 'group', number>();
  private monacoEditor: any = null;
  private monacoLoaded = false;
  private readonly singleUploadLimitBytes = 100 * 1024 * 1024;
  private contextMenuAnchorX = 0;
  private contextMenuAnchorY = 0;

  // ==================== 目录栏拖拽调宽 ====================
  /** 目录栏宽度（px） */
  treeWidth = 280;
  private readonly TREE_MIN_WIDTH = 280;
  private readonly TREE_MAX_WIDTH = 400;
  resizing = false;
  private resizeStartX = 0;
  private resizeStartWidth = 0;
  private boundResizeMove: ((e: MouseEvent) => void) | null = null;
  private boundResizeEnd: (() => void) | null = null;

  /** 手机端：目录 / 文件预览级联 */
  isMobileLayout = false;
  mobilePane: 'tree' | 'preview' = 'tree';
  private mobileMediaQuery?: MediaQueryList;
  private mobileMediaListener?: (event: MediaQueryListEvent) => void;

  // 预计算的 view model 属性，避免模板热点方法调用
  fileViewType: 'image' | 'video' | 'document' | 'binary' | 'markdown' | 'html' | 'text' | 'unknown' = 'unknown';
  fileTextContent = '';
  fileSizeFormatted = '-';
  fileLastModifiedFormatted = '-';
  selectedDirTypeText = '';
  selectedDirLastModifiedFormatted = '-';
  /** 适配 ChatMessageFile 接口供 resource-preview-html 组件使用 */
  htmlPreviewFile: ChatMessageFile | null = null;
  /** HTML 图片路径解析序列号，防止并发冲突 */
  private htmlResolveSeq = 0;

  constructor(
    private s3BrowserService: S3BrowserService,
    private message: NzMessageService,
    private modal: NzModalService,
    private kbpilotConfigService: KbpilotConfigService,
    private cdr: ChangeDetectorRef,
  ) {
    this.initMobileLayout();
  }

  ngAfterViewInit(): void {
    this.ensureMonacoLoaded();
  }

  ngOnDestroy(): void {
    this.teardownMobileLayout();
    if (this.collectModalRef) {
      this.collectModalRef.close();
      this.collectModalRef = null;
    }
    if (this.updatePendingConfirmModalRef) {
      this.updatePendingConfirmModalRef.close();
      this.updatePendingConfirmModalRef = null;
    }
    this.disposeEditor();
    this.cleanupResize();
  }

  ngOnChanges(changes: SimpleChanges): void {
    const hasGroupOrRefresh = 'groupName' in changes || 'refreshKey' in changes;
    const hasInitialNavOnly = ('initialPath' in changes || 'initialRoot' in changes) && !hasGroupOrRefresh;

    if (!hasGroupOrRefresh && !hasInitialNavOnly) return;

    // 仅路径/根类型变化（groupName 和 refreshKey 未变）：树已加载时直接导航，避免重置状态
    if (hasInitialNavOnly && this.rootNodes.length > 0) {
      if (this.initialRoot && this.initialRoot !== this.currentRoot) {
        // 需要切换到不同 root tab，走 switchTab 流程（内部会加载对应树）
        this.switchTab(this.initialRoot);
        // switchTab 内 loadTree 完成后 navigateToPath 将在 loadTree.next 里被调用
      } else if (this.initialPath) {
        this.navigateToPath(this.initialPath).catch(() => {});
      }
      return;
    }

    this.closeContextMenu();
    this.rootStateCache.clear();
    this.cancelCreateFile();
    this.mobilePane = 'tree';

    // 首次加载或 groupName/refreshKey 变化：同步 root tab 后重新加载树
    if (this.initialRoot && this.initialRoot !== this.currentRoot && this.groupName) {
      this.currentRoot = this.initialRoot;
    }

    this.loadTree();
  }

  switchTab(tab: 'personal' | 'group'): void {
    if (this.currentRoot === tab) return;
    if (!this.confirmLeaveEditIfNeeded('')) return;
    this.saveCurrentRootState();
    this.closeContextMenu();
    this.closeCollectModal();
    this.multiSelectMode = false;
    this.currentRoot = tab;
    this.mobilePane = 'tree';

    if (this.restoreRootState(tab)) {
      this.loading = false;
      this.treeLoading = false;
      this.errorText = '';
      this.cancelCreateDirectory();
      this.cancelCreateFile();
      this.syncMobileActionTarget(this.selected);
      this.cdr.markForCheck();
      return;
    }

    this.loadTree(true);
  }

  /** 刷新当前 tab（个人目录或组目录），清除缓存后重新加载 */
  refreshCurrentTab(): void {
    this.closeContextMenu();
    this.closeCollectModal();
    this.multiSelectMode = false;
    this.rootStateCache.delete(this.currentRoot);
    this.fileCache.clear();
    this.bumpRootVersion(this.currentRoot);
    this.loadTree(true);
  }

  @HostListener('document:click')
  onDocumentClick(): void {
    this.closeContextMenu();
    this.clearDragUploadState();
  }

  @HostListener('document:keydown.escape')
  onEscape(): void {
    this.closeContextMenu();
    this.clearDragUploadState();
    if (this.collectModalRef) {
      this.closeCollectModal();
      return;
    }
    if (this.multiSelectMode) {
      this.exitMultiSelectMode();
    }
  }

  @HostListener('window:resize')
  onWindowResize(): void {
    this.repositionContextMenuWithinViewport();
  }

  onNodeClick(node: TreeNode, event: MouseEvent): void {
    this.closeContextMenu();
    this.clearDragUploadState();
    if (!this.confirmLeaveEditIfNeeded(node.path)) {
      return;
    }
    // 多选模式下点击行只切换预览，不改勾选集合（勾选由 checkbox 控制）
    if (!this.multiSelectMode) {
      this.applySelectionByMouse(node, event);
    }
    this.selectItem(node);
    this.syncMobileActionTarget(node);
    if (this.isMobileLayout && node.type === 'file' && !this.multiSelectMode) {
      this.mobilePane = 'preview';
    }
    this.cdr.markForCheck();
  }

  /** 手机端：从文件预览回到目录树 */
  backToMobileTree(): void {
    if (!this.isMobileLayout) {
      return;
    }
    this.mobilePane = 'tree';
    this.cdr.markForCheck();
  }

  onNodeContextMenu(node: TreeNode, event: MouseEvent): void {
    event.preventDefault();
    event.stopPropagation();
    this.clearDragUploadState();
    if (!this.confirmLeaveEditIfNeeded(node.path)) {
      return;
    }
    this.applySelectionByContextMenu(node, event);
    this.selectItem(node);
    this.openContextMenu(event.clientX, event.clientY, node.path, node.type);
  }

  onTreeContextMenu(event: MouseEvent): void {
    const target = event.target as HTMLElement | null;
    if (target?.closest('.knowledge-dir__node')) {
      return;
    }

    this.clearDragUploadState();

    event.preventDefault();
    event.stopPropagation();
    if (!this.confirmLeaveEditIfNeeded('')) {
      return;
    }
    this.openContextMenu(event.clientX, event.clientY, '', 'blank');
  }

  isNodeSelected(node: TreeNode): boolean {
    return this.selectedPaths.has(node.path);
  }

  get selectedCount(): number {
    return this.selectedPaths.size;
  }

  get canEditSelectedSingleTextFile(): boolean {
    if (this.selectedCount !== 1 || this.fileLoading || this.saving || this.deleting || this.downloading) {
      return false;
    }
    if (!this.selected || this.selected.type !== 'file' || (this.currentRoot === 'group' && this.isProtectedPath(this.selected.path))) {
      return false;
    }
    return this.isEditableTextFile(this.selectedFileData);
  }

  get canDeleteSelected(): boolean {
    if (this.selectedCount === 0 || this.deleting || this.downloading || this.saving || this.editMode) {
      return false;
    }
    return this.currentRoot === 'personal'
      || !this.getSelectedNodes().some((node) => this.isProtectedPath(node.path));
  }

  get canCreateDirectoryFromContext(): boolean {
    if (this.isProtectedContextTarget()) {
      return false;
    }
    if (this.downloading || this.deleting || this.saving || this.editMode || this.creatingDirSubmitting || this.creatingFileSubmitting || this.uploadingFile) {
      return false;
    }
    if (this.contextMenuTargetType === 'blank' || this.contextMenuTargetType === 'dir') {
      return true;
    }
    // 手机端选中文件时，允许在其父目录新建
    return this.isMobileLayout && this.contextMenuTargetType === 'file';
  }

  get canCreateFileFromContext(): boolean {
    if (this.isProtectedContextTarget()) {
      return false;
    }
    if (this.downloading || this.deleting || this.saving || this.editMode || this.creatingDirSubmitting || this.creatingFileSubmitting || this.uploadingFile) {
      return false;
    }
    if (this.contextMenuTargetType === 'blank' || this.contextMenuTargetType === 'dir') {
      return true;
    }
    return this.isMobileLayout && this.contextMenuTargetType === 'file';
  }

  get canUploadFileFromContext(): boolean {
    if (this.isProtectedContextTarget()) {
      return false;
    }
    if (this.downloading || this.deleting || this.saving || this.editMode || this.creatingDirSubmitting || this.creatingFileSubmitting || this.uploadingFile) {
      return false;
    }
    if (this.contextMenuTargetType === 'blank' || this.contextMenuTargetType === 'dir') {
      return true;
    }
    return this.isMobileLayout && this.contextMenuTargetType === 'file';
  }

  get canCopyToGroupFromContext(): boolean {
    if (this.currentRoot !== 'personal') {
      return false;
    }
    if (this.selectedCount !== 1) {
      return false;
    }
    if (
      this.downloading ||
      this.deleting ||
      this.saving ||
      this.editMode ||
      this.creatingDirSubmitting ||
      this.creatingFileSubmitting ||
      this.uploadingFile ||
      this.copyingToGroup
    ) {
      return false;
    }
    const selectedNode = this.getSelectedNodes()[0];
    if (!selectedNode) {
      return false;
    }
    return selectedNode.type === 'file' || selectedNode.type === 'dir';
  }

  /** 多选模式是否可触发（仅个人目录 + 非编辑/上传态） */
  get canEnterMultiSelectFromContext(): boolean {
    if (this.currentRoot !== 'personal') {
      return false;
    }
    if (this.multiSelectMode) {
      return false;
    }
    if (
      this.downloading ||
      this.deleting ||
      this.saving ||
      this.editMode ||
      this.creatingDirSubmitting ||
      this.creatingFileSubmitting ||
      this.uploadingFile ||
      this.copyingToGroup
    ) {
      return false;
    }
    return this.hasPersonalKbNode();
  }

  /** 单选右键「收录到团队素材库」是否可触发（仅个人目录 + 命中文件或文件夹 + 单选 + 含待收录项） */
  get canSubmitCollectFromContext(): boolean {
    if (this.currentRoot !== 'personal') {
      return false;
    }
    if (this.submittingCollect) {
      return false;
    }
    if (this.contextMenuTargetType !== 'file' && this.contextMenuTargetType !== 'dir') {
      return false;
    }
    if (this.selectedCount !== 1) {
      return false;
    }
    const selectedNode = this.getSelectedNodes()[0];
    if (!selectedNode || !this.isCollectiblePath(selectedNode.path)) {
      return false;
    }
    return this.hasPendingItemsUnderSelection();
  }

  /** 多选模式底部「收录到团队素材库」按钮是否可点击（存在待收录文件） */
  get canSubmitCollectFromMultiBar(): boolean {
    return this.currentRoot === 'personal'
      && this.multiSelectMode
      && !this.submittingCollect
      && this.multiSelectPendingCount > 0;
  }

  /** 右键「收录到团队素材库」按钮文案：按选中项类型与状态动态切换。
   * 模板热点调用：仅右键菜单展开时渲染（*ngIf 控制），频率可控，符合热点方法例外。
   * 注：pending+modified 由独立「更新推送」按钮处理，此处不返回该文案。 */
  get collectContextLabel(): string {
    const selectedNode = this.getSelectedNodes()[0];
    if (!selectedNode) {
      return '收录到团队素材库';
    }
    if (selectedNode.type === 'dir') {
      return '收录文件夹到团队素材库';
    }
    const status = this.getNodeCollectStatus(selectedNode);
    if (status === 'collected' && selectedNode.modified) {
      return '同步最新到团队素材库';
    }
    if (status === 'collected' || status === 'rejected') {
      return '重新收录到团队素材库';
    }
    return '收录到团队素材库';
  }

  /** 右键独立「更新推送（覆盖待审内容）」按钮是否可触发：仅个人目录 + 单文件 + 可收录路径 + pending+modified */
  get canUpdatePendingFromContext(): boolean {
    if (this.currentRoot !== 'personal') {
      return false;
    }
    if (this.submittingCollect || this.updatingPendingCollect) {
      return false;
    }
    if (this.contextMenuTargetType !== 'file') {
      return false;
    }
    if (this.selectedCount !== 1) {
      return false;
    }
    const selectedNode = this.getSelectedNodes()[0];
    if (!selectedNode || !this.isCollectiblePath(selectedNode.path)) {
      return false;
    }
    return this.getNodeCollectStatus(selectedNode) === 'pending' && selectedNode.modified === true;
  }

  /** 单选右键「撤回推送」是否可触发（仅个人目录 + 可收录路径 + 单选 + 待审核状态） */
  get canWithdrawFromContext(): boolean {
    if (this.currentRoot !== 'personal') {
      return false;
    }
    if (this.withdrawingCollect) {
      return false;
    }
    if (this.contextMenuTargetType !== 'file' && this.contextMenuTargetType !== 'dir') {
      return false;
    }
    if (this.selectedCount !== 1) {
      return false;
    }
    const selectedNode = this.getSelectedNodes()[0];
    if (!selectedNode || !this.isCollectiblePath(selectedNode.path)) {
      return false;
    }
    return this.getNodeCollectStatus(selectedNode) === 'pending';
  }

  /** 多选模式下已选总数 */
  get multiSelectCount(): number {
    return this.selectedPaths.size;
  }

  /** 多选模式下选中项下待收录项数（文件按状态 + 文件夹无条件，顶层项数） */
  get multiSelectPendingCount(): number {
    return this.collectPendingItemsUnderSelection().length;
  }

  get isEditingDirty(): boolean {
    if (!this.editMode) { return false; }
    const currentContent = this.monacoEditor ? this.monacoEditor.getValue() : this.editContent;
    return currentContent !== this.editOriginalContent;
  }

  async downloadSelected(): Promise<void> {
    const groupName = (this.groupName || '').trim();
    if (!groupName || this.downloading || this.deleting) {
      return;
    }

    const selectedNodes = this.getSelectedNodes();
    if (selectedNodes.length === 0) {
      return;
    }

    this.downloading = true;
    this.downloadErrorText = '';
    this.closeContextMenu();

    const targets = this.compressSelectionForAction(selectedNodes);
    const failedTargets: string[] = [];

    for (const target of targets) {
      try {
        if (target.type === 'file') {
          const fileRes = await firstValueFrom(
            this.s3BrowserService.getDownloadFile(groupName, target.path, this.currentRoot)
          );
          this.triggerLinkDownload(fileRes);
          continue;
        }

        const zipBlob = await firstValueFrom(
          this.s3BrowserService.downloadDirectoryZip(groupName, `${target.path}/`, this.currentRoot)
        );
        this.triggerBlobDownload(zipBlob, this.getDirectoryZipFilename(target.path));
      } catch {
        failedTargets.push(target.path || target.name);
      }
    }

    this.downloading = false;
    if (failedTargets.length > 0) {
      this.downloadErrorText = `下载失败：${failedTargets.join('，')}`;
      this.message.error(this.downloadErrorText);
    }
  }

  async deleteSelected(): Promise<void> {
    const groupName = (this.groupName || '').trim();
    if (!groupName || this.deleting || this.downloading) {
      return;
    }

    const selectedNodes = this.getSelectedNodes();
    if (selectedNodes.length === 0) {
      return;
    }
    if (this.currentRoot === 'group' && selectedNodes.some((node) => this.isProtectedPath(node.path))) {
      this.message.warning(this.getProtectedDeleteMessage());
      return;
    }

    const targets = this.compressSelectionForAction(selectedNodes);
    const targetDesc = targets.length === 1
      ? `"${targets[0].path || targets[0].name}"`
      : `${targets.length} 个文件/目录`;
    const confirmDelete = window.confirm(`确认删除 ${targetDesc} 吗？删除后不可恢复。`);
    if (!confirmDelete) {
      return;
    }

    this.deleting = true;
    this.downloadErrorText = '';
    this.closeContextMenu();

    const failedTargets: string[] = [];
    for (const target of targets) {
      try {
        await firstValueFrom(
          this.s3BrowserService.deletePath(groupName, target.path, target.type, this.currentRoot)
        );
      } catch {
        failedTargets.push(target.path || target.name);
      }
    }

    this.deleting = false;
    this.loadTree();

    if (failedTargets.length > 0) {
      this.downloadErrorText = `删除失败：${failedTargets.join('，')}`;
      this.message.error(this.downloadErrorText);
    }
  }

  async copySelectedToGroup(): Promise<void> {
    if (!this.canCopyToGroupFromContext) {
      return;
    }

    const groupName = (this.groupName || '').trim();
    if (!groupName) {
      return;
    }

    const selectedNode = this.getSelectedNodes()[0];
    if (!selectedNode) {
      return;
    }

    this.closeContextMenu();
    this.downloadErrorText = '';
    this.copyingToGroup = true;

    const copied = await this.tryCopyToGroup(groupName, selectedNode, false);
    this.copyingToGroup = false;

    if (!copied) {
      return;
    }

    this.message.success('复制到组目录成功');
    await this.refreshGroupDirectoryCache(groupName);
  }

  private async tryCopyToGroup(groupName: string, node: TreeNode, force: boolean): Promise<boolean> {
    try {
      await firstValueFrom(
        this.s3BrowserService.moveToGroup(groupName, node.path, node.type, force)
      );
      return true;
    } catch (error: unknown) {
      const conflict = this.resolveMoveToGroupConflict(error);
      if (conflict) {
        const confirmed = window.confirm('当前有文件冲突，是否覆盖上传？');
        if (!confirmed) {
          return false;
        }
        return this.tryCopyToGroup(groupName, node, true);
      }

      const message = this.resolveMoveToGroupErrorMessage(error) || '复制到组目录失败';
      this.message.error(message);
      return false;
    }
  }

  // ==================== 多选模式 / 收录到团队素材库 ====================

  /** 进入多选模式（右键菜单触发） */
  enterMultiSelectMode(): void {
    if (!this.canEnterMultiSelectFromContext) {
      return;
    }
    this.closeContextMenu();
    this.cancelCreateDirectory();
    this.cancelCreateFile();
    if (this.editMode) {
      this.cancelEdit();
    }
    this.multiSelectMode = true;
    // 进入多选模式时清空已选，避免与上一次选择混淆
    this.selectedPaths.clear();
    this.lastSelectedPath = '';
  }

  /** 退出多选模式（底部「取消」按钮触发） */
  exitMultiSelectMode(): void {
    this.multiSelectMode = false;
    this.selectedPaths.clear();
    this.lastSelectedPath = this.selected?.path || '';
    if (this.selected) {
      this.selectedPaths.add(this.selected.path);
    }
  }

  /** 多选模式下点击勾选框切换选中 */
  toggleNodeCheckbox(node: TreeNode, event: MouseEvent): void {
    event.stopPropagation();
    event.preventDefault();
    if (!this.multiSelectMode || this.currentRoot !== 'personal' || !this.isCollectiblePath(node.path)) {
      return;
    }
    if (this.selectedPaths.has(node.path)) {
      this.selectedPaths.delete(node.path);
      // 若取消的是 lastSelectedPath，重置为任一剩余项
      if (this.lastSelectedPath === node.path) {
        this.lastSelectedPath = this.selectedPaths.size > 0
          ? Array.from(this.selectedPaths)[0]
          : '';
      }
    } else {
      this.selectedPaths.add(node.path);
      this.lastSelectedPath = node.path;
    }
  }

  /** 右键单选「收录到团队素材库」入口 */
  async startCollectFromContext(): Promise<void> {
    if (!this.canSubmitCollectFromContext) {
      return;
    }
    this.closeContextMenu();
    this.collectModalSource = 'single';
    this.collectModalItems = this.collectPendingItemsUnderSelection();
    this.openCollectModal();
  }

  /** 右键单选「更新推送（覆盖待审内容）」入口：打开二次确认弹窗，确认后走原收录接口 */
  startUpdatePendingFromContext(): void {
    if (!this.canUpdatePendingFromContext) {
      return;
    }
    const selectedNode = this.getSelectedNodes()[0];
    if (!selectedNode || !this.updatePendingConfirmTpl || this.updatePendingConfirmModalRef) {
      return;
    }
    this.closeContextMenu();
    this.updatePendingTargetNode = selectedNode;
    this.updatePendingConfirmModalRef = this.modal.create({
      nzContent: this.updatePendingConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.updatePendingConfirmModalRef.afterClose.subscribe(() => {
      this.updatePendingConfirmModalRef = null;
      this.updatePendingTargetNode = null;
    });
  }

  /** 确认更新推送：调原收录接口（pending+modified 文件已放行进提交列表） */
  async confirmUpdatePending(): Promise<void> {
    if (this.updatingPendingCollect || !this.updatePendingTargetNode) {
      return;
    }
    const node = this.updatePendingTargetNode;
    this.updatingPendingCollect = true;
    try {
      const items = this.collectPendingItemsUnderSelection();
      if (items.length === 0) {
        this.message.error('无可提交的更新项');
        return;
      }
      const resp = await firstValueFrom(this.s3BrowserService.collectPersonalKb(items));
      this.applyCollectResponseEntries(resp.entries);
      if (this.updatePendingConfirmModalRef) {
        this.updatePendingConfirmModalRef.close();
        this.updatePendingConfirmModalRef = null;
      }
      this.updatePendingTargetNode = null;
      this.message.success(`「${node.name}」已更新推送，审核人将看到最新版本`);
      // 后台刷新元数据，不阻塞 UI 反馈；version guard 防竞态
      void this.refreshCollectionState(items, 'pending');
    } catch {
      this.message.error('更新推送失败，请稍后重试');
    } finally {
      this.updatingPendingCollect = false;
    }
  }

  /** 关闭更新推送确认弹窗 */
  closeUpdatePendingModal(): void {
    if (this.updatingPendingCollect) {
      return;
    }
    if (this.updatePendingConfirmModalRef) {
      this.updatePendingConfirmModalRef.close();
      this.updatePendingConfirmModalRef = null;
    }
    this.updatePendingTargetNode = null;
  }

  /** 多选模式下收录入口 */
  async startCollectFromMultiBar(): Promise<void> {
    if (!this.canSubmitCollectFromMultiBar) {
      return;
    }
    this.collectModalSource = 'multi';
    this.collectModalItems = this.collectPendingItemsUnderSelection();
    this.openCollectModal();
  }

  private openCollectModal(): void {
    if (!this.collectModalTpl || this.collectModalRef) {
      return;
    }
    // 拉取知识库配置以决定收录文案（personalReviewEnabled=true → 审核后入库）
    const groupName = (this.groupName || '').trim();
    if (groupName) {
      this.kbpilotConfigService
        .getConfig(groupName)
        .pipe(take(1))
        .subscribe({
          next: (cfg: KbConfig) => this.personalReviewEnabled = !!cfg.personalReviewEnabled,
          error: () => this.personalReviewEnabled = false,
        });
    }
    this.collectModalRef = this.modal.create({
      nzContent: this.collectModalTpl,
      nzFooter: null,
      nzClosable: false,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 624,
      nzClassName: 'knowledge-collect-modal-wrap',
      nzBodyStyle: { padding: '0' }
    });
    this.collectModalRef.afterClose.subscribe(() => {
      this.collectModalRef = null;
      this.collectModalItems = [];
    });
  }

  /** 关闭收录弹窗 */
  closeCollectModal(): void {
    if (this.submittingCollect) {
      return;
    }
    if (this.collectModalRef) {
      this.collectModalRef.close();
      this.collectModalRef = null;
    }
    this.collectModalItems = [];
  }

  /** 确认收录：调 POST 接口，成功后用响应里的 review_status 更新节点并刷新 tree */
  async confirmCollect(): Promise<void> {
    if (this.submittingCollect || this.collectModalItems.length === 0) {
      return;
    }
    this.submittingCollect = true;
    const items = this.collectModalItems.slice();
    const cameFromMulti = this.collectModalSource === 'multi';
    try {
      const resp = await firstValueFrom(this.s3BrowserService.collectPersonalKb(items));
      if (this.collectModalRef) {
        this.collectModalRef.close();
        this.collectModalRef = null;
      }
      this.collectModalItems = [];
      this.applyCollectResponseEntries(resp.entries);
      const okCount = resp.collectedCount;
      this.message.success(
        this.personalReviewEnabled
          ? `已提交 ${okCount} 项到团队素材库，管理员审核通过后将自动编译入库`
          : `已提交 ${okCount} 项到团队素材库，每天 17:00 自动编译入库`,
      );
      if (cameFromMulti) {
        this.exitMultiSelectMode();
      }
      // 后台刷新元数据，不阻塞 UI 反馈；version guard 防竞态
      void this.refreshCollectionState(items, 'pending');
    } catch {
      this.message.error('收录到团队素材库失败，请稍后重试');
    } finally {
      this.submittingCollect = false;
    }
  }

  /** 右键/按钮「撤回推送」入口：打开二次确认弹窗 */
  startWithdrawCollect(node: TreeNode): void {
    if (this.withdrawingCollect || !this.withdrawConfirmTpl || this.withdrawConfirmModalRef) {
      return;
    }
    this.withdrawTargetNode = node;
    this.withdrawConfirmModalRef = this.modal.create({
      nzContent: this.withdrawConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.withdrawConfirmModalRef.afterClose.subscribe(() => {
      this.withdrawConfirmModalRef = null;
      this.withdrawTargetNode = null;
    });
  }

  /** 右键菜单「撤回推送」入口 */
  startWithdrawFromContext(): void {
    if (!this.canWithdrawFromContext) {
      return;
    }
    const selectedNode = this.getSelectedNodes()[0];
    if (!selectedNode) {
      return;
    }
    this.closeContextMenu();
    this.startWithdrawCollect(selectedNode);
  }

  /** 确认撤回推送 */
  async confirmWithdrawCollect(): Promise<void> {
    if (this.withdrawingCollect || !this.withdrawTargetNode) {
      return;
    }
    const node = this.withdrawTargetNode;
    this.withdrawingCollect = true;
    try {
      await firstValueFrom(this.s3BrowserService.withdrawPersonalKbCollect([node.path]));
      node.collectStatus = 'not_collected';
      this.saveCurrentRootState();
      if (this.withdrawConfirmModalRef) {
        this.withdrawConfirmModalRef.close();
        this.withdrawConfirmModalRef = null;
      }
      this.withdrawTargetNode = null;
      this.message.success(`「${node.name}」已撤回推送`);
    } catch {
      this.message.error('撤回推送失败，请稍后重试');
    } finally {
      this.withdrawingCollect = false;
    }
  }

  /** 关闭撤回推送确认弹窗 */
  closeWithdrawModal(): void {
    if (this.withdrawingCollect) {
      return;
    }
    if (this.withdrawConfirmModalRef) {
      this.withdrawConfirmModalRef.close();
      this.withdrawConfirmModalRef = null;
    }
    this.withdrawTargetNode = null;
  }

  /** 收集选中顶层待收录 items（文件按状态过滤 / 文件夹无条件传，后端递归处理） */
  private collectPendingItemsUnderSelection(): PersonalKbCollectItem[] {
    const selectedNodes = this.getSelectedNodes();
    if (selectedNodes.length === 0) {
      return [];
    }
    const deduped = this.compressSelectionForAction(selectedNodes);
    const items: PersonalKbCollectItem[] = [];
    for (const node of deduped) {
      if (node.type === 'file') {
        // pending 已在审核队列；但 pending+modified 允许更新推送覆盖待审内容，故放行
        const status = this.getNodeCollectStatus(node);
        if (status !== 'pending' || node.modified === true) {
          items.push({ path: node.path, type: 'file' });
        }
      } else {
        // 文件夹：直接传 {path, type:'dir'}，后端负责递归收录与状态判断
        items.push({ path: node.path, type: 'dir' });
      }
    }
    return items;
  }

  /** 选中项下是否存在待收录项 */
  private hasPendingItemsUnderSelection(): boolean {
    return this.collectPendingItemsUnderSelection().length > 0;
  }

  /** 获取节点收录状态（文件直接读字段；文件夹聚合） */
  getNodeCollectStatus(node: TreeNode): CollectStatus {
    if (node.type === 'file') {
      return this.normalizeCollectStatus(node.collectStatus);
    }
    if (node.collectStatus !== undefined) {
      return node.collectStatus;
    }
    // 文件夹聚合：全 collected→已通过；任一 rejected→未通过；否则（含 pending）→未收录
    const stats = this.aggregateFolderCollect(node);
    if (stats.fileCount === 0) {
      return 'not_collected';
    }
    if (stats.collectedCount === stats.fileCount) {
      return 'collected';
    }
    if (stats.rejectedCount > 0) {
      return 'rejected';
    }
    return 'not_collected';
  }

  /**
   * 返回节点收录徽章信息（模板单次调用，避免热点方法重复执行）。
   * 返回 null 时不显示徽章；返回对象时按 status 渲染。
   */
  private readonly collectStatusLabel: Record<CollectStatus, string> = {
    not_collected: '未收录',
    collected: '已通过',
    pending: '待审核',
    rejected: '未通过',
  };

  getCollectBadge(node: TreeNode): { status: CollectStatus; label: string } | null {
    if (this.currentRoot !== 'personal' || !this.isCollectiblePath(node.path)) {
      return null;
    }
    const status = this.getNodeCollectStatus(node);
    return {
      status,
      label: this.collectStatusLabel[status],
    };
  }

  getNodeSource(node: TreeNode): { type: 'personal' | 'group'; label: string } | null {
    if (!this.isProtectedPath(node.path)) {
      return null;
    }
    if (this.currentRoot === 'personal') {
      return { type: 'personal', label: '知识库目录' };
    }
    return { type: 'group', label: '知识库目录' };
  }

  /** 聚合文件夹下所有递归后代文件的状态统计 */
  private aggregateFolderCollect(node: TreeNode): { fileCount: number; collectedCount: number; modifiedCount: number; pendingCount: number; rejectedCount: number } {
    const stats = { fileCount: 0, collectedCount: 0, modifiedCount: 0, pendingCount: 0, rejectedCount: 0 };
    if (node.type !== 'dir') {
      return stats;
    }
    const visit = (n: TreeNode): void => {
      if (n.type === 'file') {
        stats.fileCount++;
        const status = this.normalizeCollectStatus(n.collectStatus);
        if (status === 'collected') stats.collectedCount++;
        if (n.modified) stats.modifiedCount++;
        else if (status === 'pending') stats.pendingCount++;
        else if (status === 'rejected') stats.rejectedCount++;
        return;
      }
      for (const child of n.children) {
        visit(child);
      }
    };
    visit(node);
    return stats;
  }

  private normalizeCollectStatus(status: CollectStatus | undefined): CollectStatus {
    if (
      status === 'collected' ||
      status === 'pending' ||
      status === 'rejected' ||
      status === 'not_collected'
    ) {
      return status;
    }
    return 'not_collected';
  }

  private resolveMoveToGroupConflict(error: unknown): boolean {
    const err = error as { status?: number; error?: Record<string, unknown> } | null;
    if (!err) {
      return false;
    }
    if (err.status === 409) {
      return true;
    }
    const body = err.error;
    if (!body || typeof body !== 'object') {
      return false;
    }
    return body.conflict === true;
  }

  private resolveMoveToGroupErrorMessage(error: unknown): string {
    const err = error as { error?: Record<string, unknown> } | null;
    if (!err || !err.error || typeof err.error !== 'object') {
      return '';
    }
    const messageValue = err.error.message;
    return typeof messageValue === 'string' ? messageValue : '';
  }

  private async refreshGroupDirectoryCache(groupName: string): Promise<void> {
    if (!groupName) {
      return;
    }

    try {
      const list = await firstValueFrom(this.s3BrowserService.getTree(groupName, '', 'group'));
      const cached = this.rootStateCache.get('group');
      const rootNodes = list.map((item) => this.toTreeNode(item, '', 0));
      const nextState: RootState = {
        rootNodes,
        selectedPath: '',
        selectedPaths: [],
        lastSelectedPath: '',
        selectedFileData: null,
        fileCache: cached ? new Map(cached.fileCache) : new Map<string, S3BrowserFileResponse>()
      };
      this.rootStateCache.set('group', nextState);
    } catch {
      this.rootStateCache.delete('group');
      this.message.warning('组目录刷新失败，请稍后重试。');
    }
  }

  startCreateDirectoryFromContext(): void {
    if (!this.canCreateDirectoryFromContext) {
      return;
    }

    this.cancelCreateFile();

    const parentPath = this.resolveContextActionParentPath();
    const parentNode = parentPath ? this.findNodeByPath(parentPath) : null;

    if (parentNode?.type === 'dir') {
      parentNode.expanded = true;
      if (!parentNode.childrenLoaded && !parentNode.loadingChildren) {
        this.loadChildren(parentNode);
      }
    }

    this.creatingDir = true;
    this.creatingDirParentPath = parentPath;
    this.creatingDirName = '';
    this.creatingDirLevel = parentNode ? parentNode.level + 1 : 0;
    this.closeContextMenu();
    if (this.isMobileLayout) {
      this.mobilePane = 'tree';
    }

    this.focusCreateDirectoryInput();
  }

  startCreateFileFromContext(): void {
    if (!this.canCreateFileFromContext) {
      return;
    }

    this.cancelCreateDirectory();
    const parentPath = this.resolveContextActionParentPath();
    const parentNode = parentPath ? this.findNodeByPath(parentPath) : null;

    if (parentNode?.type === 'dir') {
      parentNode.expanded = true;
      if (!parentNode.childrenLoaded && !parentNode.loadingChildren) {
        this.loadChildren(parentNode);
      }
    }

    this.creatingFile = true;
    this.creatingFileParentPath = parentPath;
    this.creatingFileName = '';
    this.creatingFileLevel = parentNode ? parentNode.level + 1 : 0;
    this.closeContextMenu();
    if (this.isMobileLayout) {
      this.mobilePane = 'tree';
    }
    this.focusCreateFileInput();
  }

  startUploadFileFromContext(): void {
    if (!this.canUploadFileFromContext) {
      return;
    }
    this.closeContextMenu();
    this.cancelCreateDirectory();
    this.cancelCreateFile();

    const input = this.uploadFileInput?.nativeElement;
    if (!input) {
      return;
    }
    input.value = '';
    input.click();
  }

  async onUploadFileInputChange(event: Event): Promise<void> {
    const input = event.target as HTMLInputElement | null;
    const files = Array.from(input?.files ?? []);
    if (files.length === 0) {
      return;
    }

    const parentPath = this.resolveContextActionParentPath();
    const entries: S3BrowserBatchUploadEntry[] = files.map((file) => ({
      file,
      relativePath: file.name
    }));
    await this.uploadEntries(entries, parentPath, false);
  }

  onTreeDragOver(event: DragEvent): void {
    if (!this.hasExternalFiles(event) || this.uploadingFile || this.isProtectedUploadTarget(this.dragUploadTargetPath)) {
      return;
    }
    event.preventDefault();
    event.stopPropagation();
    event.dataTransfer!.dropEffect = 'copy';
    this.dragUploadActive = true;
    this.dragUploadTargetPath = '';
  }

  onTreeDragLeave(event: DragEvent): void {
    const currentTarget = event.currentTarget as HTMLElement | null;
    const related = event.relatedTarget as Node | null;
    if (currentTarget && related && currentTarget.contains(related)) {
      return;
    }

    this.clearDragUploadState();
  }

  onTreeDrop(event: DragEvent): void {
    const targetPath = this.dragUploadTargetPath || '';
    if (this.isProtectedUploadTarget(targetPath)) {
      return;
    }
    this.handleDropUpload(event, targetPath);
  }

  onNodeDragOver(node: TreeNode, event: DragEvent): void {
    if (this.isProtectedPath(node.path) || !this.hasExternalFiles(event) || this.uploadingFile) {
      return;
    }
    event.preventDefault();
    event.stopPropagation();
    event.dataTransfer!.dropEffect = 'copy';

    this.dragUploadActive = true;
    const targetPath = node.type === 'dir' ? node.path : this.getParentPath(node.path);
    this.dragUploadTargetPath = targetPath;
    if (targetPath) {
      this.selectedPaths.clear();
      this.selectedPaths.add(targetPath);
      this.lastSelectedPath = targetPath;
    }
  }

  onNodeDrop(node: TreeNode, event: DragEvent): void {
    if (this.isProtectedPath(node.path)) {
      return;
    }
    const targetPath = node.type === 'dir' ? node.path : this.getParentPath(node.path);
    this.handleDropUpload(event, targetPath);
  }

  private async handleDropUpload(event: DragEvent, targetPath: string): Promise<void> {
    if (this.isProtectedUploadTarget(targetPath) || !this.hasExternalFiles(event) || this.uploadingFile) {
      return;
    }

    event.preventDefault();
    event.stopPropagation();

    const entries = await this.extractDroppableEntries(event);
    this.clearDragUploadState();

    if (entries.length === 0) {
      this.message.warning('未检测到可上传文件，文件夹会被自动忽略');
      return;
    }

    await this.uploadEntries(entries, targetPath, false);
  }

  private hasExternalFiles(event: DragEvent): boolean {
    const types = Array.from(event.dataTransfer?.types || []);
    return types.includes('Files');
  }

  private async extractDroppableEntries(event: DragEvent): Promise<S3BrowserBatchUploadEntry[]> {
    const entries: S3BrowserBatchUploadEntry[] = [];
    const seen = new Set<string>();
    const items = Array.from(event.dataTransfer?.items || []);

    for (const item of items) {
      if (item.kind !== 'file') {
        continue;
      }

      const webkitEntry = (item as DataTransferItem & { webkitGetAsEntry?: () => unknown }).webkitGetAsEntry?.();
      if (webkitEntry) {
        await this.walkDroppedEntry(webkitEntry as FileSystemEntryLike, '', entries, seen);
        continue;
      }

      const file = item.getAsFile();
      if (!file) {
        continue;
      }
      this.pushUploadEntry(entries, seen, file, file.name);
    }

    if (entries.length > 0) {
      return entries;
    }

    const fallbackFiles = Array.from(event.dataTransfer?.files || []);
    for (const file of fallbackFiles) {
      this.pushUploadEntry(entries, seen, file, file.name);
    }

    return entries;
  }

  private walkDroppedEntry(
    entry: FileSystemEntryLike,
    parentRelativePath: string,
    output: S3BrowserBatchUploadEntry[],
    seen: Set<string>
  ): Promise<void> {
    if (entry.isFile) {
      return new Promise((resolve) => {
        const fileEntry = entry as FileSystemFileEntryLike;
        fileEntry.file(
          (file: File) => {
            const relativePath = parentRelativePath
              ? `${parentRelativePath}/${file.name}`
              : file.name;
            this.pushUploadEntry(output, seen, file, relativePath);
            resolve();
          },
          () => resolve()
        );
      });
    }

    if (!entry.isDirectory) {
      return Promise.resolve();
    }

    const dirEntry = entry as FileSystemDirectoryEntryLike;
    const nextParent = parentRelativePath
      ? `${parentRelativePath}/${dirEntry.name}`
      : dirEntry.name;

    return new Promise((resolve) => {
      const reader = dirEntry.createReader();
      const readBatch = (): void => {
        reader.readEntries(
          (batch: FileSystemEntryLike[]) => {
            if (!batch || batch.length === 0) {
              resolve();
              return;
            }

            Promise.all(batch.map((child) => this.walkDroppedEntry(child, nextParent, output, seen)))
              .then(() => readBatch())
              .catch(() => readBatch());
          },
          () => resolve()
        );
      };

      readBatch();
    });
  }

  private pushUploadEntry(
    entries: S3BrowserBatchUploadEntry[],
    seen: Set<string>,
    file: File,
    relativePath: string
  ): void {
    const normalizedRelativePath = this.normalizeRelativePath(relativePath || file.name);
    const key = `${normalizedRelativePath}|${file.size}|${file.lastModified}`;
    if (seen.has(key)) {
      return;
    }
    seen.add(key);
    entries.push({ file, relativePath: normalizedRelativePath });
  }

  private clearDragUploadState(): void {
    this.dragUploadActive = false;
    this.dragUploadTargetPath = '';
  }

  private async uploadEntries(
    entries: S3BrowserBatchUploadEntry[],
    parentPath: string,
    enterEditOnSingleUpload: boolean
  ): Promise<void> {
    const groupName = (this.groupName || '').trim();
    if (!groupName || entries.length === 0) {
      return;
    }

    const validEntries = await this.filterOversizedEntries(entries);
    if (!validEntries || validEntries.length === 0) {
      const uploadInput = this.uploadFileInput?.nativeElement;
      if (uploadInput) {
        uploadInput.value = '';
      }
      return;
    }

    this.uploadingFile = true;
    this.uploadProgressPercent = 0;
    this.uploadProgressText = `正在上传 0/${validEntries.length}`;
    this.downloadErrorText = '';

    try {
      await this.uploadBatchWithProgress(groupName, validEntries, parentPath);
      this.uploadProgressPercent = 100;
      this.uploadProgressText = `上传完成 ${validEntries.length}/${validEntries.length}`;

      if (validEntries.length === 1 && !validEntries[0].relativePath.includes('/')) {
        const file = validEntries[0].file;
        const fullPath = parentPath ? `${parentPath}/${validEntries[0].relativePath}` : validEntries[0].relativePath;
        const needApiPreview = this.isHtmlFileName(file.name) || this.isNonTextPreviewFile(file.name);
        const content = needApiPreview ? '' : await this.safeReadTextFile(file);
        this.afterUploadFileSuccess(fullPath, file, parentPath, content, enterEditOnSingleUpload);
      } else {
        this.loadTree(true);
      }
    } catch {
      this.downloadErrorText = '上传失败，请稍后重试。';
      this.message.error(this.downloadErrorText);
    } finally {
      this.uploadingFile = false;
      this.uploadProgressText = '';
      const uploadInput = this.uploadFileInput?.nativeElement;
      if (uploadInput) {
        uploadInput.value = '';
      }
    }
  }

  private uploadBatchWithProgress(
    groupName: string,
    entries: S3BrowserBatchUploadEntry[],
    parentPath: string
  ): Promise<void> {
    return new Promise((resolve, reject) => {
      this.s3BrowserService
        .uploadFilesWithRelativePathsWithProgress(groupName, entries, parentPath, this.currentRoot)
        .subscribe({
          next: (event: HttpEvent<unknown>) => {
            if (event.type === HttpEventType.UploadProgress) {
              const total = Math.max(0, event.total || 0);
              const loaded = Math.max(0, event.loaded || 0);
              this.uploadProgressPercent = total > 0
                ? Math.min(100, Math.round((loaded / total) * 100))
                : this.uploadProgressPercent;
              this.uploadProgressText = `正在上传 ${entries.length} 个文件`;
              return;
            }

            if (event.type === HttpEventType.Response) {
              resolve();
            }
          },
          error: () => reject(new Error('upload failed'))
        });
    });
  }

  private async filterOversizedEntries(entries: S3BrowserBatchUploadEntry[]): Promise<S3BrowserBatchUploadEntry[] | null> {
    const invalid = entries.filter((entry) => (entry.file.size || 0) > this.singleUploadLimitBytes);
    if (invalid.length === 0) {
      return entries;
    }

    const previewLines = invalid
      .slice(0, 12)
      .map((entry) => `${entry.relativePath}（${this.formatSize(entry.file.size)}）`)
      .join('\n');
    const extra = invalid.length > 12 ? `\n...另外 ${invalid.length - 12} 个文件` : '';
    const confirmed = window.confirm(
      `以下文件超过100MB，无法上传：\n${previewLines}${extra}\n\n是否过滤后继续上传？`
    );
    if (!confirmed) {
      return null;
    }

    const valid = entries.filter((entry) => (entry.file.size || 0) <= this.singleUploadLimitBytes);
    if (valid.length === 0) {
      this.message.warning('无可上传文件，已取消上传。');
      return null;
    }
    return valid;
  }

  private getParentPath(path: string): string {
    const normalized = (path || '').replace(/\/+$/, '');
    if (!normalized.includes('/')) {
      return '';
    }
    return normalized.replace(/\/[^/]+$/, '');
  }

  /** 右键/底部栏「新建/上传」的目标父目录：目录本身，或手机端文件的父路径，否则根 */
  private resolveContextActionParentPath(): string {
    if (this.contextMenuTargetType === 'dir') {
      return this.contextMenuTargetPath;
    }
    if (this.isMobileLayout && this.contextMenuTargetType === 'file') {
      return this.getParentPath(this.contextMenuTargetPath);
    }
    return '';
  }

  private normalizeRelativePath(path: string): string {
    const normalized = (path || '').replace(/\\/g, '/').replace(/^\/+/, '').replace(/\/{2,}/g, '/');
    return normalized;
  }

  private focusCreateDirectoryInput(retry = 0): void {
    const input = this.newDirInput?.nativeElement;
    if (input) {
      input.focus();
      input.select();
      return;
    }

    if (retry >= 8) {
      return;
    }

    setTimeout(() => this.focusCreateDirectoryInput(retry + 1), 30);
  }

  private focusCreateFileInput(retry = 0): void {
    const input = this.newFileInput?.nativeElement;
    if (input) {
      input.focus();
      input.select();
      return;
    }

    if (retry >= 8) {
      return;
    }

    setTimeout(() => this.focusCreateFileInput(retry + 1), 30);
  }

  async submitCreateDirectory(): Promise<void> {
    if (!this.creatingDir || this.creatingDirSubmitting) {
      return;
    }

    const groupName = (this.groupName || '').trim();
    const folderName = (this.creatingDirName || '').trim();
    if (!groupName) {
      this.cancelCreateDirectory();
      return;
    }
    if (!folderName) {
      this.cancelCreateDirectory();
      return;
    }

    const cleanName = folderName.replace(/^\/+|\/+$/g, '');
    if (!cleanName || cleanName.includes('/')) {
      this.cancelCreateDirectory();
      return;
    }

    const path = this.creatingDirParentPath
      ? `${this.creatingDirParentPath}/${cleanName}`
      : cleanName;

    this.creatingDirSubmitting = true;
    this.downloadErrorText = '';

    try {
      const result = await firstValueFrom(this.s3BrowserService.mkdir(groupName, path, this.currentRoot));
      if ((result?.message || '').trim() === 'Directory already exists') {
        this.message.warning('目录已存在');
      }
      this.creatingDirSubmitting = false;
      this.cancelCreateDirectory();
      this.loadTree(true);
    } catch {
      this.creatingDirSubmitting = false;
      this.downloadErrorText = `新建目录失败：${path}`;
      this.message.error(this.downloadErrorText);
      this.cancelCreateDirectory();
    }
  }

  async submitCreateFile(): Promise<void> {
    if (!this.creatingFile || this.creatingFileSubmitting) {
      return;
    }

    const groupName = (this.groupName || '').trim();
    const inputName = (this.creatingFileName || '').trim();
    if (!groupName) {
      this.cancelCreateFile();
      return;
    }
    if (!inputName) {
      this.cancelCreateFile();
      return;
    }

    const normalizedName = inputName.replace(/^\/+|\/+$/g, '');
    if (!normalizedName || normalizedName.includes('/')) {
      this.message.warning('当前不支持该类型文件的创建，请重新输入');
      this.focusCreateFileInput();
      return;
    }

    if (!this.isSupportedTextFilename(normalizedName)) {
      this.message.warning('当前不支持该类型文件的创建，请重新输入');
      this.focusCreateFileInput();
      return;
    }

    const fullPath = this.creatingFileParentPath
      ? `${this.creatingFileParentPath}/${normalizedName}`
      : normalizedName;

    const file = new File([''], normalizedName, { type: 'text/plain' });
    this.creatingFileSubmitting = true;
    this.downloadErrorText = '';

    try {
      const parentPath = this.creatingFileParentPath;
      await firstValueFrom(this.s3BrowserService.uploadFile(groupName, file, parentPath, this.currentRoot));
      this.creatingFileSubmitting = false;
      this.cancelCreateFile();
      this.afterCreateFileSuccess(fullPath, normalizedName, parentPath);
    } catch {
      this.creatingFileSubmitting = false;
      this.downloadErrorText = `新建文件失败：${fullPath}`;
      this.message.error(this.downloadErrorText);
      this.cancelCreateFile();
    }
  }

  cancelCreateDirectory(): void {
    this.creatingDir = false;
    this.creatingDirParentPath = '';
    this.creatingDirName = '';
    this.creatingDirLevel = 0;
    this.creatingDirSubmitting = false;
  }

  cancelCreateFile(): void {
    this.creatingFile = false;
    this.creatingFileParentPath = '';
    this.creatingFileName = '';
    this.creatingFileLevel = 0;
    this.creatingFileSubmitting = false;
  }

  onCreateDirectoryInputKeydown(event: KeyboardEvent): void {
    if (event.key === 'Enter') {
      event.preventDefault();
      this.submitCreateDirectory();
      return;
    }
    if (event.key === 'Escape') {
      event.preventDefault();
      this.cancelCreateDirectory();
    }
  }

  onCreateDirectoryInputBlur(): void {
    if (this.creatingDirSubmitting) {
      return;
    }
    this.submitCreateDirectory();
  }

  onCreateFileInputKeydown(event: KeyboardEvent): void {
    if (event.key === 'Enter') {
      event.preventDefault();
      this.submitCreateFile();
      return;
    }
    if (event.key === 'Escape') {
      event.preventDefault();
      this.cancelCreateFile();
    }
  }

  onCreateFileInputBlur(): void {
    if (this.creatingFileSubmitting) {
      return;
    }
    this.submitCreateFile();
  }

  startEditSelectedFile(): void {
    if (!this.canEditSelectedSingleTextFile || !this.selectedFileData) {
      return;
    }
    this.closeContextMenu();
    this.editMode = true;
    this.editErrorText = '';
    const content = this.textContent(this.selectedFileData);
    this.editContent = content;
    this.editOriginalContent = content;

    // 延迟创建编辑器，确保 *ngIf editPanel 的 DOM 已渲染
    setTimeout(() => {
      const filename = this.selectedFileData?.filename || '';
      const language = this.getMonacoLanguageFromFilename(filename);
      this.createMonacoEditor('monaco-editor-container', content, language);
    }, 0);
  }

  cancelEdit(): void {
    this.editMode = false;
    this.saving = false;
    this.editErrorText = '';
    this.editContent = this.editOriginalContent;
    this.disposeEditor();
  }

  async saveEdit(): Promise<void> {
    const groupName = (this.groupName || '').trim();
    const path = (this.selected?.path || '').trim();
    if (!groupName || !path || !this.editMode || this.saving || (this.currentRoot === 'group' && this.isProtectedPath(path))) {
      return;
    }

    // 获取编辑器内容
    const editorContent = this.monacoEditor ? this.monacoEditor.getValue() : this.editContent;

    this.saving = true;
    this.editErrorText = '';
    try {
      const result = await firstValueFrom(
        this.s3BrowserService.updateFileText(groupName, path, editorContent, this.currentRoot)
      );

      const previous = this.selectedFileData;
      const updated: S3BrowserFileResponse = {
        type: previous?.type || 'text',
        filename: previous?.filename || (path.split('/').pop() || ''),
        size: typeof result.size === 'number' ? result.size : previous?.size,
        lastModified: new Date().toISOString(),
        url: previous?.url,
        message: previous?.message,
        content: editorContent
      };

      this.fileCache.set(path, updated);
      if (this.selected?.path === path) {
        this.selectedFileData = updated;
        this.selected.size = updated.size;
        this.selected.lastModified = updated.lastModified;
        this.updateFileViewModel();
      }

      this.editOriginalContent = editorContent;
      this.editMode = false;
      this.saving = false;
      this.disposeEditor();
    } catch {
      this.saving = false;
      this.editErrorText = '提交更新失败，请稍后重试。';
      this.message.error(this.editErrorText);
    }
  }

  private applySelectionByMouse(node: TreeNode, event: MouseEvent): void {
    const withRange = event.shiftKey;
    const withToggle = event.ctrlKey || event.metaKey;

    if (withRange) {
      this.selectRange(node.path, withToggle);
      this.lastSelectedPath = node.path;
      return;
    }

    if (withToggle) {
      if (this.selectedPaths.has(node.path)) {
        this.selectedPaths.delete(node.path);
      } else {
        this.selectedPaths.add(node.path);
      }
      this.lastSelectedPath = node.path;
      return;
    }

    this.selectedPaths.clear();
    this.selectedPaths.add(node.path);
    this.lastSelectedPath = node.path;
  }

  private applySelectionByContextMenu(node: TreeNode, event: MouseEvent): void {
    const withRange = event.shiftKey;
    const withToggle = event.ctrlKey || event.metaKey;

    if (withRange || withToggle) {
      this.applySelectionByMouse(node, event);
      return;
    }

    // Keep current multi-selection when right-clicking an already selected item.
    if (this.selectedPaths.has(node.path)) {
      this.lastSelectedPath = node.path;
      return;
    }

    this.selectedPaths.clear();
    this.selectedPaths.add(node.path);
    this.lastSelectedPath = node.path;
  }

  private selectRange(path: string, append: boolean): void {
    const visibleNodes = this.getVisibleNodes();
    const currentIndex = visibleNodes.findIndex((node) => node.path === path);
    if (currentIndex < 0) {
      return;
    }

    const anchorPath = this.lastSelectedPath || path;
    const anchorIndex = visibleNodes.findIndex((node) => node.path === anchorPath);
    if (anchorIndex < 0) {
      if (!append) {
        this.selectedPaths.clear();
      }
      this.selectedPaths.add(path);
      return;
    }

    if (!append) {
      this.selectedPaths.clear();
    }

    const start = Math.min(anchorIndex, currentIndex);
    const end = Math.max(anchorIndex, currentIndex);
    for (let i = start; i <= end; i++) {
      this.selectedPaths.add(visibleNodes[i].path);
    }
  }

  private getVisibleNodes(): TreeNode[] {
    const ordered: TreeNode[] = [];
    const visit = (nodes: TreeNode[]): void => {
      for (const node of nodes) {
        ordered.push(node);
        if (node.type === 'dir' && node.expanded && node.children.length > 0) {
          visit(node.children);
        }
      }
    };

    visit(this.rootNodes);
    return ordered;
  }

  private getSelectedNodes(): TreeNode[] {
    const selected: TreeNode[] = [];
    const visit = (nodes: TreeNode[]): void => {
      for (const node of nodes) {
        if (this.selectedPaths.has(node.path)) {
          selected.push(node);
        }
        if (node.children.length > 0) {
          visit(node.children);
        }
      }
    };

    visit(this.rootNodes);
    return selected;
  }

  private compressSelectionForAction(nodes: TreeNode[]): TreeNode[] {
    const sorted = nodes
      .slice()
      .sort((a, b) => this.pathDepth(a.path) - this.pathDepth(b.path));

    const deduped: TreeNode[] = [];
    for (const node of sorted) {
      const covered = deduped.some((picked) => {
        if (picked.type !== 'dir') return false;
        return node.path === picked.path || node.path.startsWith(`${picked.path}/`);
      });
      if (!covered) {
        deduped.push(node);
      }
    }

    return deduped;
  }

  private pathDepth(path: string): number {
    const normalized = (path || '').trim();
    if (!normalized) return 0;
    return normalized.split('/').filter(Boolean).length;
  }

  private bumpRootVersion(root: 'personal' | 'group'): number {
    const version = (this.rootVersions.get(root) || 0) + 1;
    this.rootVersions.set(root, version);
    return version;
  }

  private getRootVersion(root: 'personal' | 'group'): number {
    return this.rootVersions.get(root) || 0;
  }

  /** 用收录响应里每个 entry 的 review_status 直接更新对应节点（文件按 path 精确匹配；目录递归下发） */
  private applyCollectResponseEntries(entries: PersonalKbCollectEntry[]): void {
    if (!entries || entries.length === 0) return;
    for (const entry of entries) {
      const normalizedPath = (entry.path || '').replace(/\/+$/, '');
      if (!normalizedPath) continue;
      const node = this.findNodeByPath(normalizedPath);
      if (!node) continue;
      if (node.type === 'file') {
        node.collectStatus = entry.reviewStatus;
        node.modified = false;
      } else {
        this.applyCollectionFallbackToDescendants(node, entry.reviewStatus);
      }
    }
  }

  private async refreshCollectionState(
    items: PersonalKbCollectItem[],
    fallbackStatus: CollectStatus
  ): Promise<void> {
    const root = this.currentRoot;
    const version = this.bumpRootVersion(root);
    const targets = new Map<string, 'dir' | 'file'>();
    for (const item of items) {
      const normalizedPath = (item.path || '').replace(/\/+$/, '');
      if (!normalizedPath || !this.isCollectiblePath(normalizedPath)) continue;
      const targetPath = item.type === 'dir'
        ? normalizedPath
        : normalizedPath.split('/').slice(0, -1).join('/');
      if (targetPath) {
        targets.set(targetPath, 'dir');
      }
    }

    const results = await Promise.allSettled(
      Array.from(targets.keys()).map(async (path) => ({
        path,
        list: await firstValueFrom(this.s3BrowserService.getTree((this.groupName || '').trim(), path, root))
      }))
    );

    if (this.getRootVersion(root) !== version) return;
    let failedCount = 0;
    for (let i = 0; i < results.length; i++) {
      const targetPath = Array.from(targets.keys())[i];
      const result = results[i];
      if (result.status === 'fulfilled') {
        this.mergeCollectionDirectory(targetPath, result.value.list);
      } else {
        failedCount++;
        this.applyCollectionFallback(items, fallbackStatus, targetPath);
      }
    }
    this.applyCollectionFallback(items, fallbackStatus);
    this.removeDeletedSelections();
    this.saveCurrentRootState();
    this.updateFileViewModel();
    if (failedCount > 0) {
      const message = failedCount === results.length
        ? '目录状态刷新失败，已使用本地状态更新'
        : '部分目录状态刷新失败，已使用本地状态更新';
      this.message.warning(message);
    }
  }

  private mergeCollectionDirectory(path: string, items: S3BrowserTreeItem[]): void {
    const parent = this.findNodeByPath(path);
    if (!parent || parent.type !== 'dir') return;
    const existing = new Map(parent.children.map((node) => [node.name, node]));
    const nextChildren = items.map((item) => {
      const previous = existing.get(item.name);
      if (!previous) return this.toTreeNode(item, path, parent.level + 1);
      if (item.collectStatus !== undefined) previous.collectStatus = item.collectStatus;
      previous.name = item.name;
      previous.type = item.type;
      previous.size = item.size;
      previous.lastModified = item.lastModified;
      return previous;
    });
    parent.children = nextChildren;
    parent.childrenLoaded = true;
    this.applyCollectionFallbackToDescendants(parent, undefined);
  }

  private applyCollectionFallback(items: PersonalKbCollectItem[], status: CollectStatus, targetPath?: string): void {
    for (const item of items) {
      const node = this.findNodeByPath(item.path);
      if (!node || (targetPath && !this.isPathWithin(item.path, targetPath))) continue;
      if (item.type === 'file') {
        node.collectStatus = status;
        node.modified = false;
      } else {
        this.applyCollectionFallbackToDescendants(node, status);
      }
    }
  }

  private applyCollectionFallbackToDescendants(node: TreeNode, status: CollectStatus | undefined): void {
    for (const child of node.children) {
      if (child.type === 'file') {
        if (status !== undefined) {
          child.collectStatus = status;
          child.modified = false;
        }
      } else {
        this.applyCollectionFallbackToDescendants(child, status);
      }
    }
  }

  private getProtectedDeleteMessage(): string {
    if (this.currentRoot === 'group') {
      const groupName = (this.groupName || '').trim();
      if (groupName) {
        return `${groupName}组qa知识库目录及其内部内容不允许删除`;
      }
    }
    return 'personal_kb 目录及其内部内容不允许删除';
  }

  private isPathWithin(path: string, parentPath: string): boolean {
    return path === parentPath || path.startsWith(`${parentPath}/`);
  }

  private removeDeletedSelections(): void {
    for (const path of Array.from(this.selectedPaths)) {
      if (!this.findNodeByPath(path)) this.selectedPaths.delete(path);
    }
    if (this.selected && !this.findNodeByPath(this.selected.path)) {
      this.selected = null;
      this.selectedFileData = null;
      this.fileLoading = false;
      this.updateFileViewModel();
    }
  }



  /** personal_kb 顶级目录名：仅此目录下的内容支持多选与收录 */
  private static readonly PERSONAL_KB_DIR = 'personal_kb';

  /** 路径是否位于 personal_kb 目录下（严格后代，不含 personal_kb 本身） */
  private isCollectiblePath(path: string | undefined | null): boolean {
    const prefix = `${KnowledgeDirectoryPreviewComponent.PERSONAL_KB_DIR}/`;
    return !!path && path.startsWith(prefix);
  }

  private isProtectedPath(path: string | undefined | null): boolean {
    const normalizedPath = (path || '').trim();
    if (!normalizedPath) {
      return false;
    }
    if (this.currentRoot === 'personal') {
      return normalizedPath === KnowledgeDirectoryPreviewComponent.PERSONAL_KB_DIR
        || this.isCollectiblePath(normalizedPath);
    }
    if (this.currentRoot === 'group') {
      const groupName = (this.groupName || '').trim();
      if (!groupName) {
        return false;
      }
      const protectedDir = `${groupName}组qa知识库`;
      return normalizedPath === protectedDir || normalizedPath.startsWith(`${protectedDir}/`);
    }
    return false;
  }

  private isProtectedContextTarget(): boolean {
    return this.contextMenuTargetType !== 'blank' && this.isProtectedPath(this.contextMenuTargetPath);
  }

  private isProtectedUploadTarget(path: string): boolean {
    return this.currentRoot !== 'personal' && this.isProtectedPath(path);
  }

  /** 节点是否可多选/收录（personal 根 + 位于 personal_kb 目录下） */
  isNodeCollectible(node: TreeNode): boolean {
    return this.currentRoot === 'personal' && this.isCollectiblePath(node.path);
  }

  private hasPersonalKbNode(): boolean {
    return this.rootNodes.some(
      (n) => n.type === 'dir' && n.path === KnowledgeDirectoryPreviewComponent.PERSONAL_KB_DIR
    );
  }

  private triggerLinkDownload(fileRes: S3BrowserDownloadFileResponse): void {
    if (!fileRes?.url) {
      throw new Error('download url missing');
    }

    const anchor = document.createElement('a');
    anchor.href = fileRes.url;
    anchor.target = '_blank';
    anchor.rel = 'noopener noreferrer';
    if (fileRes.filename) {
      anchor.download = fileRes.filename;
    }
    document.body.appendChild(anchor);
    anchor.click();
    document.body.removeChild(anchor);
  }

  private triggerBlobDownload(blob: Blob, filename: string): void {
    const objectUrl = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = objectUrl;
    anchor.download = filename;
    document.body.appendChild(anchor);
    anchor.click();
    document.body.removeChild(anchor);
    URL.revokeObjectURL(objectUrl);
  }

  private getDirectoryZipFilename(path: string): string {
    const normalized = (path || '').replace(/\/+$/, '');
    const fallback = 'directory';
    const folderName = normalized.split('/').filter(Boolean).pop() || fallback;
    return `${folderName}.zip`;
  }

  private openContextMenu(x: number, y: number, targetPath: string, targetType: 'dir' | 'file' | 'blank'): void {
    this.contextMenuAnchorX = x;
    this.contextMenuAnchorY = y;
    this.contextMenuX = x;
    this.contextMenuY = y;
    this.contextMenuTargetPath = targetPath;
    this.contextMenuTargetType = targetType;
    // 手机端用底部图标栏，不弹浮动右键菜单
    if (this.isMobileLayout) {
      this.contextMenuVisible = false;
      this.cdr.markForCheck();
      return;
    }
    this.contextMenuVisible = true;

    requestAnimationFrame(() => this.repositionContextMenuWithinViewport());
  }

  private syncMobileActionTarget(node: TreeNode | null): void {
    if (!this.isMobileLayout) {
      return;
    }
    if (!node) {
      this.contextMenuTargetPath = '';
      this.contextMenuTargetType = 'blank';
      return;
    }
    this.contextMenuTargetPath = node.path;
    this.contextMenuTargetType = node.type;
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
      this.mobilePane = 'tree';
    }
  }

  private closeContextMenu(): void {
    this.contextMenuVisible = false;
  }

  private repositionContextMenuWithinViewport(): void {
    if (!this.contextMenuVisible) {
      return;
    }

    const el = this.contextMenuRef?.nativeElement;
    if (!el) {
      return;
    }

    const rect = el.getBoundingClientRect();
    const viewportWidth = window.innerWidth;
    const viewportHeight = window.innerHeight;
    const gap = 8;

    let nextX = this.contextMenuAnchorX;
    let nextY = this.contextMenuAnchorY;

    if (nextX + rect.width + gap > viewportWidth) {
      nextX = viewportWidth - rect.width - gap;
    }
    if (nextX < gap) {
      nextX = gap;
    }

    if (nextY + rect.height + gap > viewportHeight) {
      nextY = this.contextMenuAnchorY - rect.height;
    }
    if (nextY < gap) {
      nextY = gap;
    }

    this.contextMenuX = Math.round(nextX);
    this.contextMenuY = Math.round(nextY);
  }

  private findNodeByPath(path: string): TreeNode | null {
    const normalizedPath = (path || '').trim();
    if (!normalizedPath) {
      return null;
    }

    const stack = [...this.rootNodes];
    while (stack.length > 0) {
      const current = stack.shift()!;
      if (current.path === normalizedPath) {
        return current;
      }
      if (current.children.length > 0) {
        stack.unshift(...current.children);
      }
    }
    return null;
  }

  private confirmLeaveEditIfNeeded(nextPath: string): boolean {
    if (!this.isEditingDirty) {
      return true;
    }

    const currentPath = (this.selected?.path || '').trim();
    if (currentPath && nextPath === currentPath) {
      return true;
    }

    const confirmed = window.confirm('离开该页面将丢失所有修改，是否离开？');
    if (confirmed) {
      this.cancelEdit();
    }
    return confirmed;
  }

  private isEditableTextFile(data: S3BrowserFileResponse | null): boolean {
    if (!data) return false;
    if (this.isImageFile(data) || this.isBinaryFile(data)) return false;
    return this.isTextFile(data);
  }

  private selectItem(node: TreeNode): void {
    const changed = this.selected?.path !== node.path;
    if (changed) {
      this.cancelEdit();
      this.cancelCreateDirectory();
      this.cancelCreateFile();
      this.selected = node;
      this.fileErrorText = '';
      this.selectedFileData = null;
      this.updateFileViewModel();
      if (node.type === 'file') {
        this.loadFileDetail(node.path);
      }
    } else {
      // 同一节点：仅同步 selected 引用（node 可能是新对象实例），不重新加载详情
      this.selected = node;
    }
  }

  toggleExpand(node: TreeNode, event: MouseEvent): void {
    event.stopPropagation();
    this.closeContextMenu();
    if (node.type !== 'dir') return;
    if (node.expanded) {
      node.expanded = false;
      return;
    }

    node.expanded = true;
    if (node.childrenLoaded || node.loadingChildren) {
      return;
    }
    this.loadChildren(node);
  }

  trackByNodePath = (_: number, node: TreeNode): string => node.path;

  trackByFilePath = (_: number, path: string): string => path;

  trackByCollectItem = (_: number, item: PersonalKbCollectItem): string => `${item.type}::${item.path}`;

  childIndent(level: number): number {
    return Math.max(0, level) * 14;
  }

  formatDateTime(input?: string): string {
    if (!input) return '-';
    const date = new Date(input);
    if (Number.isNaN(date.getTime())) return input;
    return date.toLocaleString();
  }

  formatSize(size?: number): string {
    if (typeof size !== 'number' || size < 0) return '-';
    if (size < 1024) return `${size} B`;
    if (size < 1024 * 1024) return `${(size / 1024).toFixed(1)} KB`;
    return `${(size / 1024 / 1024).toFixed(1)} MB`;
  }

  selectedFileLastModified(node: TreeNode | null): string | undefined {
    return this.selectedFileData?.lastModified || node?.lastModified;
  }

  hasChildren(node: TreeNode): boolean {
    return node.type === 'dir' && ((node.children?.length ?? 0) > 0 || node.loadingChildren || !node.childrenLoaded);
  }

  nodeTypeText(node: TreeNode): string {
    return node.type === 'dir' ? '文件夹' : '文件';
  }

  isImageFile(data: S3BrowserFileResponse | null): boolean {
    return data?.type === 'image';
  }

  isBinaryFile(data: S3BrowserFileResponse | null): boolean {
    return data?.type === 'binary';
  }

  isVideoBinary(data: S3BrowserFileResponse | null): boolean {
    if (!data || data.type !== 'binary') return false;
    return this.isVideoFilename(data.filename || '');
  }

  isTextFile(data: S3BrowserFileResponse | null): boolean {
    return data?.type === 'text' || (!!data?.content && data.type !== 'image' && data.type !== 'binary');
  }

  isMarkdownFile(data: S3BrowserFileResponse | null): boolean {
    const name = (data?.filename || '').toLowerCase();
    return name.endsWith('.md') || name.endsWith('.markdown');
  }

  isHtmlFile(data: S3BrowserFileResponse | null): boolean {
    const name = (data?.filename || '').toLowerCase();
    return name.endsWith('.html') || name.endsWith('.htm');
  }

  /** 根据文件名判断是否为 HTML 文件 */
  private isHtmlFileName(name: string): boolean {
    const lower = (name || '').toLowerCase();
    return lower.endsWith('.html') || lower.endsWith('.htm');
  }

  /**
   * 根据文件名判断是否为需要通过 API 获取预览数据的非文本文件（图片、视频、二进制）。
   * 这些文件不能当作 text 读取，否则会产生乱码。
   */
  private isNonTextPreviewFile(name: string): boolean {
    const lower = (name || '').toLowerCase();
    return /\.(png|jpe?g|gif|webp|svg|bmp|ico|tiff?|avif)$/.test(lower)
      || /\.(mp4|webm|ogg|mov|m4v|avi|mkv|wmv|flv|3gp|ts|m2ts)$/.test(lower)
      || /\.(pdf|zip|rar|7z|tar|gz|bz2|xz|docx?|xlsx?|pptx?|odt|ods|odp|psd|ai|aep|exe|dmg|iso|woff2?|ttf|eot|otf)$/.test(lower);
  }

  /**
   * 解析 HTML 中的相对路径图片/资源，通过 S3 预览接口获取带签名的完整 URL 替换后，
   * 赋值给 htmlPreviewFile 供 resource-preview-html 组件渲染。
   */
  private async resolveHtmlWithSignedImageUrls(data: S3BrowserFileResponse, node: TreeNode): Promise<void> {
    const seq = ++this.htmlResolveSeq;
    const htmlContent = data.content || '';
    const htmlFilePath = node.path; // 相对根目录的 HTML 文件路径
    const groupName = (this.groupName || '').trim();

    if (!groupName || !htmlContent) {
      this.setHtmlPreviewFile(data, node, htmlContent, seq);
      return;
    }

    // 计算 HTML 文件所在的目录（相对根目录），用于解析相对路径
    const htmlDir = htmlFilePath.substring(0, htmlFilePath.lastIndexOf('/') + 1);

    // 提取 HTML 中所有资源的相对路径（img src, link href, source src, video/audio poster 等）
    // 排除绝对路径（http://, https://, data:, blob:, //）和锚点
    const resourcePattern = /(?:src|href|poster)\s*=\s*["']([^"']+)["']/gi;
    const relativePaths = new Map<string, string>(); // 相对路径 → 相对根目录的路径

    let match: RegExpExecArray | null;
    while ((match = resourcePattern.exec(htmlContent)) !== null) {
      const rawPath = match[1];
      // 跳过绝对 URL、data URI、blob、锚点、协议相对
      if (/^(https?:|data:|blob:|\/\/|#|mailto:)/i.test(rawPath)) continue;
      // 将相对于 HTML 文件的路径转换为相对于根目录的路径
      const resolvedPath = this.resolveRelativePath(htmlDir, rawPath);
      if (resolvedPath) {
        relativePaths.set(rawPath, resolvedPath);
      }
    }

    // 无需替换的情况
    if (relativePaths.size === 0) {
      this.setHtmlPreviewFile(data, node, htmlContent, seq);
      return;
    }

    // 批量请求签名 URL
    const urlMap = new Map<string, string>(); // 原始相对路径 → 签名 URL
    const entries = Array.from(relativePaths.entries());

    // 并发请求所有资源的签名 URL（限制并发数避免过多请求）
    const CONCURRENCY = 6;
    for (let i = 0; i < entries.length; i += CONCURRENCY) {
      if (seq !== this.htmlResolveSeq) return; // 已切换文件，放弃

      const batch = entries.slice(i, i + CONCURRENCY);
      const results = await Promise.allSettled(
        batch.map(([rawPath, resolvedPath]) =>
          firstValueFrom(this.s3BrowserService.getFile(groupName, resolvedPath, this.currentRoot))
            .then(res => ({ rawPath, signedUrl: res.url || '' }))
        )
      );

      for (const result of results) {
        if (result.status === 'fulfilled' && result.value.signedUrl) {
          urlMap.set(result.value.rawPath, result.value.signedUrl);
        }
      }
    }

    if (seq !== this.htmlResolveSeq) return; // 已切换文件，放弃

    // 替换 HTML 中的相对路径为签名 URL
    let resolvedHtml = htmlContent;
    for (const [rawPath, signedUrl] of urlMap) {
      // 转义正则特殊字符
      const escaped = rawPath.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      resolvedHtml = resolvedHtml.replace(new RegExp(escaped, 'g'), signedUrl);
    }

    this.setHtmlPreviewFile(data, node, resolvedHtml, seq);
  }

  /** 赋值 htmlPreviewFile，带序列号防并发 */
  private setHtmlPreviewFile(data: S3BrowserFileResponse, node: TreeNode, content: string, seq: number): void {
    if (seq !== this.htmlResolveSeq) return;
    this.htmlPreviewFile = {
      name: data.filename || node.name || '',
      size: data.size ?? node.size ?? 0,
      type: 'text/html',
      content
    };
  }

  /**
   * 将相对于 HTML 文件目录的路径，解析为相对于根目录的路径。
   * 支持 ./ 和 ../ 等相对路径语法。
   * @param htmlDir HTML 文件所在目录（相对根目录，以 / 结尾或为空）
   * @param relativePath 资源相对于 HTML 文件的路径
   */
  private resolveRelativePath(htmlDir: string, relativePath: string): string {
    // 去掉开头的 ./
    let path = relativePath.replace(/^\.\//, '');

    // 拼接 HTML 目录
    const parts = (htmlDir + path).split('/');

    // 解析 .. 上级目录
    const resolved: string[] = [];
    for (const part of parts) {
      if (part === '..') {
        resolved.pop();
      } else if (part !== '' && part !== '.') {
        resolved.push(part);
      }
    }

    return resolved.join('/');
  }

  private getMonacoLanguageFromFilename(filename: string): string {
    const ext = filename.split('.').pop()?.toLowerCase() || '';
    const languageMap: { [key: string]: string } = {
      md: 'markdown',
      markdown: 'markdown',
      txt: 'plaintext',
      text: 'plaintext',
      log: 'plaintext',
      json: 'json',
      yml: 'yaml',
      yaml: 'yaml',
      xml: 'xml',
      html: 'html',
      htm: 'html',
      css: 'css',
      scss: 'scss',
      less: 'less',
      js: 'javascript',
      jsx: 'javascript',
      ts: 'typescript',
      tsx: 'typescript',
      py: 'python',
      sql: 'sql',
      sh: 'shell',
      bash: 'shell',
      csv: 'plaintext',
      conf: 'plaintext',
      ini: 'ini',
      properties: 'plaintext',
      toml: 'plaintext',
      java: 'java',
      go: 'go',
      rs: 'rust',
      c: 'c',
      cpp: 'cpp',
      php: 'php'
    };
    return languageMap[ext] || 'plaintext';
  }

  private ensureMonacoLoaded(): void {
    if (this.monacoLoaded) {
      return;
    }

    if ((window as any).monaco) {
      this.monacoLoaded = true;
      return;
    }

    // Load Monaco loader script
    const loaderScript = document.createElement('script');
    loaderScript.src = 'https://cdnjs.cloudflare.com/ajax/libs/monaco-editor/0.45.0/min/vs/loader.min.js';
    loaderScript.async = true;
    
    loaderScript.onload = () => {
      // Configure Monaco paths after loader is ready
      const _window = window as any;
      if (_window.require && !_window._monacoConfigured) {
        _window.require.config({ 
          paths: { 
            vs: 'https://cdnjs.cloudflare.com/ajax/libs/monaco-editor/0.45.0/min/vs' 
          } 
        });
        _window._monacoConfigured = true;
      }
      
      // Load Monaco main module
      if (_window.require) {
        _window.require(['vs/editor/editor.main'], () => {
          this.monacoLoaded = true;
        });
      } else {
        setTimeout(() => this.ensureMonacoLoaded(), 100);
      }
    };
    
    loaderScript.onerror = () => {
      console.warn('Failed to load Monaco Editor loader');
      setTimeout(() => this.ensureMonacoLoaded(), 2000);
    };
    
    document.head.appendChild(loaderScript);
  }

  private disposeEditor(): void {
    if (this.monacoEditor) {
      this.monacoEditor.dispose();
      this.monacoEditor = null;
    }
  }

  private createMonacoEditor(containerId: string, content: string, language: string, retry = 0): void {
    this.disposeEditor();

    if (typeof (window as any).monaco === 'undefined') {
      if (retry >= 20) {
        return;
      }
      setTimeout(() => this.createMonacoEditor(containerId, content, language, retry + 1), 100);
      return;
    }

    const container = document.getElementById(containerId);
    if (!container) {
      // 新建文件后立刻进编辑态时，edit 面板可能尚未挂到 DOM
      if (retry >= 20) {
        return;
      }
      setTimeout(() => this.createMonacoEditor(containerId, content, language, retry + 1), 50);
      return;
    }

    this.monacoEditor = (window as any).monaco.editor.create(container, {
      value: content,
      language: language,
      theme: 'vs',
      minimap: { enabled: false },
      fontSize: 13,
      lineHeight: 1.6,
      wordWrap: 'on',
      automaticLayout: true,
      scrollBeyondLastLine: false
    });

    // 程序化进入编辑态（新建文件）时没有用户点击编辑器，必须主动 focus；
    // 同时容器尺寸可能尚未稳定，补 layout，否则会出现“已编辑但无光标”。
    this.revealMonacoEditor();
  }

  /** 稳定布局并聚焦，确保光标可见 */
  private revealMonacoEditor(retry = 0): void {
    if (!this.monacoEditor || !this.editMode) {
      return;
    }
    try {
      this.monacoEditor.layout();
      this.monacoEditor.focus();
    } catch {
      // ignore
    }
    if (retry >= 3) {
      return;
    }
    requestAnimationFrame(() => this.revealMonacoEditor(retry + 1));
  }

  textContent(data: S3BrowserFileResponse | null): string {
    return data?.content || '';
  }

  /**
   * 统一更新文件预览区的 view model 属性。
   * 在 selectedFileData / selected 变化时调用，避免模板内重复方法调用。
   */
  private updateFileViewModel(): void {
    const data = this.selectedFileData;
    const node = this.selected;

    // 文件类型
    if (!data) {
      this.fileViewType = 'unknown';
    } else if (this.isImageFile(data)) {
      this.fileViewType = 'image';
    } else if (this.isVideoBinary(data)) {
      this.fileViewType = 'video';
    } else if (this.isBinaryFile(data) && isFileViewerPreviewable(data.filename || node?.name)) {
      this.fileViewType = 'document';
    } else if (this.isBinaryFile(data)) {
      this.fileViewType = 'binary';
    } else if (this.isTextFile(data) && this.isHtmlFile(data)) {
      this.fileViewType = 'html';
    } else if (this.isTextFile(data) && this.isMarkdownFile(data)) {
      this.fileViewType = 'markdown';
    } else if (this.isTextFile(data)) {
      this.fileViewType = 'text';
    } else {
      this.fileViewType = 'unknown';
    }

    // 文本内容
    this.fileTextContent = data?.content || '';

    // HTML 预览文件适配：异步解析图片相对路径为带签名的完整 URL
    if (this.fileViewType === 'html' && data?.content && node) {
      this.htmlPreviewFile = null; // 先清空，等解析完成后再赋值
      this.resolveHtmlWithSignedImageUrls(data, node);
    } else {
      this.htmlPreviewFile = null;
    }

    // 文件大小格式化
    const size = node?.type === 'file' ? node.size : undefined;
    this.fileSizeFormatted = this.formatSize(size);

    // 文件最后修改时间格式化
    const lastModified = data?.lastModified || node?.lastModified;
    this.fileLastModifiedFormatted = this.formatDateTime(lastModified);

    // 目录详情 view model
    if (node && node.type === 'dir') {
      this.selectedDirTypeText = '文件夹';
      this.selectedDirLastModifiedFormatted = this.formatDateTime(node.lastModified);
    } else if (node && node.type === 'file') {
      this.selectedDirTypeText = '文件';
      this.selectedDirLastModifiedFormatted = this.formatDateTime(node.lastModified);
    } else {
      this.selectedDirTypeText = '';
      this.selectedDirLastModifiedFormatted = '-';
    }
  }

  private isVideoFilename(filename: string): boolean {
    const name = (filename || '').toLowerCase();
    return /\.(mp4|webm|ogg|mov|m4v|avi|mkv|wmv|flv|3gp|ts|m2ts)$/.test(name);
  }

  private loadChildren(node: TreeNode): void {
    const groupName = (this.groupName || '').trim();
    if (!groupName || node.type !== 'dir') return;
    node.loadingChildren = true;
    node.childrenError = '';
    this.s3BrowserService.getTree(groupName, node.path, this.currentRoot).subscribe({
      next: (list) => {
        node.children = list.map((item) => this.toTreeNode(item, node.path, node.level + 1));
        node.childrenLoaded = true;
        node.loadingChildren = false;
        this.cdr.markForCheck();
      },
      error: () => {
        node.children = [];
        node.childrenLoaded = false;
        node.loadingChildren = false;
        node.childrenError = '加载失败';
        this.message.error('目录加载失败，请稍后重试。');
        this.cdr.markForCheck();
      }
    });
  }

  /**
   * 展开并加载某个目录节点的子节点，返回 Promise（已加载则直接 resolve）。
   */
  private loadChildrenAsync(node: TreeNode): Promise<void> {
    if (node.childrenLoaded) return Promise.resolve();
    const groupName = (this.groupName || '').trim();
    if (!groupName || node.type !== 'dir') return Promise.resolve();
    return new Promise((resolve, reject) => {
      node.loadingChildren = true;
      node.childrenError = '';
      this.s3BrowserService.getTree(groupName, node.path, this.currentRoot).subscribe({
        next: (list) => {
          node.children = list.map((item) => this.toTreeNode(item, node.path, node.level + 1));
          node.childrenLoaded = true;
          node.loadingChildren = false;
          this.cdr.markForCheck();
          resolve();
        },
        error: () => {
          node.children = [];
          node.childrenLoaded = false;
          node.loadingChildren = false;
          node.childrenError = '加载失败';
          this.cdr.markForCheck();
          reject(new Error('load children failed'));
        }
      });
    });
  }

  /**
   * 根据路径逐级展开目录树并选中目标节点。
   * - 路径格式：`dir1/dir2/filename.ext`（相对于根目录）
   * - 如果目标是文件，自动加载文件详情
   * - 路径不存在时返回 false，并通过 NzMessageService 提示
   */
  async navigateToPath(path: string): Promise<boolean> {
    if (!path) return false;
    const segments = path.split('/').filter(Boolean);
    if (segments.length === 0) return false;

    let nodes = this.rootNodes;
    let node: TreeNode | null = null;
    let fullyMatched = true;

    for (let i = 0; i < segments.length; i++) {
      const seg = segments[i];
      const found = nodes.find((n) => n.name === seg);
      if (!found) {
        fullyMatched = false;
        break;
      }

      node = found;

      if (i < segments.length - 1) {
        // 中间目录节点：展开并加载子节点
        node.expanded = true;
        if (!node.childrenLoaded) {
          try {
            await this.loadChildrenAsync(node);
          } catch {
            fullyMatched = false;
            break;
          }
        }
        nodes = node.children;
      }
    }

    if (!fullyMatched || !node) {
      this.message.error(`文件/目录「${path}」不存在`);
      return false;
    }

    // 选中目标节点
    this.selected = node;
    this.selectedPaths.clear();
    this.selectedPaths.add(node.path);
    this.lastSelectedPath = node.path;
    this.fileErrorText = '';
    this.selectedFileData = null;
    this.updateFileViewModel();
    this.syncMobileActionTarget(node);

    if (node.type === 'file') {
      this.loadFileDetail(node.path);
      if (this.isMobileLayout) {
        this.mobilePane = 'preview';
      }
    } else if (this.isMobileLayout) {
      this.mobilePane = 'tree';
    }
    this.cdr.markForCheck();

    return true;
  }

  private toTreeNode(item: S3BrowserTreeItem, parentPath: string, level: number): TreeNode {
    const currentPath = parentPath ? `${parentPath}/${item.name}` : item.name;
    return {
      ...item,
      path: currentPath,
      level,
      expanded: false,
      loadingChildren: false,
      childrenLoaded: false,
      childrenError: '',
      children: []
    };
  }

  private loadTree(preserveLayout = false): void {
    const root = this.currentRoot;
    const version = this.bumpRootVersion(root);
    const groupName = (this.groupName || '').trim();
    if (!groupName) {
      this.rootStateCache.clear();
      this.rootNodes = [];
      this.selected = null;
      this.selectedPaths.clear();
      this.lastSelectedPath = '';
      this.fileLoading = false;
      this.fileErrorText = '';
      this.downloadErrorText = '';
      this.selectedFileData = null;
      this.cancelCreateDirectory();
      this.cancelCreateFile();
      this.fileCache.clear();
      this.errorText = '缺少 groupName，无法加载目录。';
      this.loading = false;
      this.treeLoading = false;
      this.updateFileViewModel();
      this.cdr.markForCheck();
      return;
    }

    const useOverlayLoading = preserveLayout && this.rootNodes.length > 0;
    this.loading = !useOverlayLoading;
    this.treeLoading = useOverlayLoading;
    this.errorText = '';
    this.fileCache.clear();
    this.cdr.markForCheck();
    this.s3BrowserService.getTree(groupName, '', root).subscribe({
      next: (list) => {
        if (this.getRootVersion(root) !== version) return;
        this.rootNodes = list.map((item) => this.toTreeNode(item, '', 0));
        this.selected = this.rootNodes.length > 0 ? this.rootNodes[0] : null;
        this.selectedPaths.clear();
        this.lastSelectedPath = this.selected?.path || '';
        if (this.selected) {
          this.selectedPaths.add(this.selected.path);
        }
        this.fileLoading = false;
        this.fileErrorText = '';
        this.cancelEdit();
        this.cancelCreateDirectory();
        this.cancelCreateFile();
        this.selectedFileData = null;
        this.updateFileViewModel();
        if (this.selected?.type === 'file') {
          this.loadFileDetail(this.selected.path);
        }
        this.saveCurrentRootState();
        this.loading = false;
        this.treeLoading = false;
        this.syncMobileActionTarget(this.selected);

        // 如果有 initialPath，覆盖默认选中，定位到指定路径
        if (this.initialPath) {
          this.navigateToPath(this.initialPath).catch(() => {});
        }
        this.cdr.markForCheck();
      },
      error: () => {
        if (this.getRootVersion(root) !== version) return;
        this.rootNodes = [];
        this.selected = null;
        this.selectedPaths.clear();
        this.lastSelectedPath = '';
        this.fileLoading = false;
        this.fileErrorText = '';
        this.cancelEdit();
        this.cancelCreateDirectory();
        this.cancelCreateFile();
        this.selectedFileData = null;
        this.updateFileViewModel();
        this.errorText = '目录加载失败，请稍后重试。';
        this.message.error(this.errorText);
        this.rootStateCache.delete(this.currentRoot);
        this.loading = false;
        this.treeLoading = false;
        this.cdr.markForCheck();
      }
    });
  }

  private saveCurrentRootState(): void {
    const selectedPaths = Array.from(this.selectedPaths);
    const state: RootState = {
      rootNodes: this.rootNodes,
      selectedPath: this.selected?.path || '',
      selectedPaths,
      lastSelectedPath: this.lastSelectedPath,
      selectedFileData: this.selectedFileData,
      fileCache: new Map(this.fileCache)
    };
    this.rootStateCache.set(this.currentRoot, state);
  }

  private restoreRootState(root: 'personal' | 'group'): boolean {
    const state = this.rootStateCache.get(root);
    if (!state) {
      return false;
    }

    this.rootNodes = state.rootNodes;
    this.fileCache = new Map(state.fileCache);
    this.selectedPaths = new Set(state.selectedPaths);
    this.lastSelectedPath = state.lastSelectedPath;
    this.selectedFileData = state.selectedFileData;
    this.fileLoading = false;
    this.fileErrorText = '';
    this.cancelEdit();

    if (state.selectedPath) {
      this.selected = this.findNodeByPath(state.selectedPath);
      if (!this.selected && this.rootNodes.length > 0) {
        this.selected = this.rootNodes[0];
      }
    } else {
      this.selected = this.rootNodes.length > 0 ? this.rootNodes[0] : null;
    }

    if (this.selected && this.selectedPaths.size === 0) {
      this.selectedPaths.add(this.selected.path);
    }

    this.updateFileViewModel();

    if (this.selected?.type === 'file' && !this.selectedFileData) {
      this.loadFileDetail(this.selected.path);
    }

    return true;
  }

  private loadFileDetail(path: string): void {
    const groupName = (this.groupName || '').trim();
    const normalizedPath = (path || '').trim();
    if (!groupName || !normalizedPath) return;

    this.fileLoading = true;
    this.fileErrorText = '';
    this.selectedFileData = null;
    this.updateFileViewModel();
    this.cdr.markForCheck();

    const filename =
      this.selected?.path === normalizedPath
        ? this.selected.name
        : normalizedPath.split('/').filter(Boolean).pop() || normalizedPath;

    // File Viewer 预览（zip/pdf/office 等）只需要签名下载地址。
    // 避免走 /s3-browser/file：该接口在部分环境下会对大文件极慢甚至挂起。
    if (isFileViewerPreviewable(filename)) {
      this.s3BrowserService.getDownloadFile(groupName, normalizedPath, this.currentRoot).subscribe({
        next: (fileRes) => {
          const data: S3BrowserFileResponse = {
            type: 'binary',
            filename: fileRes.filename || filename,
            size: fileRes.size ?? this.selected?.size,
            url: fileRes.url,
          };
          this.fileCache.set(normalizedPath, data);
          if (this.selected?.path === normalizedPath) {
            this.selectedFileData = data;
            this.fileLoading = false;
            this.updateFileViewModel();
            this.cdr.markForCheck();
          }
        },
        error: () => {
          if (this.selected?.path === normalizedPath) {
            this.fileLoading = false;
            this.fileErrorText = '文件内容加载失败，请稍后重试。';
            this.selectedFileData = null;
            this.updateFileViewModel();
            this.message.error(this.fileErrorText);
            this.cdr.markForCheck();
          }
        },
      });
      return;
    }

    this.s3BrowserService.getFile(groupName, normalizedPath, this.currentRoot).subscribe({
      next: (data) => {
        this.fileCache.set(normalizedPath, data);
        if (this.selected?.path === normalizedPath) {
          this.selectedFileData = data;
          this.fileLoading = false;
          this.updateFileViewModel();
          this.cdr.markForCheck();
        }
      },
      error: () => {
        if (this.selected?.path === normalizedPath) {
          this.fileLoading = false;
          this.fileErrorText = '文件内容加载失败，请稍后重试。';
          this.selectedFileData = null;
          this.updateFileViewModel();
          this.message.error(this.fileErrorText);
          this.cdr.markForCheck();
        }
      }
    });
  }

  private isSupportedTextFilename(filename: string): boolean {
    const lower = (filename || '').toLowerCase();
    const dotIndex = lower.lastIndexOf('.');
    if (dotIndex <= 0 || dotIndex === lower.length - 1) {
      return false;
    }
    const ext = lower.slice(dotIndex + 1);
    const allowed = new Set([
      'txt', 'md', 'markdown', 'log', 'json', 'csv', 'tsv',
      'yaml', 'yml', 'xml', 'html', 'htm', 'css', 'scss', 'less',
      'js', 'jsx', 'ts', 'tsx', 'py', 'java', 'go', 'rs', 'php',
      'sql', 'sh', 'bash', 'zsh', 'ini', 'conf', 'cfg', 'toml',
      'properties', 'env', 'gitignore', 'dockerfile', 'makefile'
    ]);
    return allowed.has(ext);
  }

  private afterCreateFileSuccess(fullPath: string, fileName: string, parentPath: string): void {
    const parentNode = parentPath ? this.findNodeByPath(parentPath) : null;
    const level = parentNode ? parentNode.level + 1 : 0;
    const createdNode: TreeNode = {
      name: fileName,
      type: 'file',
      size: 0,
      lastModified: new Date().toISOString(),
      path: fullPath,
      level,
      expanded: false,
      loadingChildren: false,
      childrenLoaded: false,
      childrenError: '',
      children: []
    };

    if (parentNode && parentNode.type === 'dir') {
      parentNode.expanded = true;
      if (!parentNode.childrenLoaded) {
        parentNode.childrenLoaded = true;
      }
      const exists = parentNode.children.some((item) => item.path === fullPath);
      if (!exists) {
        parentNode.children = [...parentNode.children, createdNode];
      }
    } else {
      const exists = this.rootNodes.some((item) => item.path === fullPath);
      if (!exists) {
        this.rootNodes = [...this.rootNodes, createdNode];
      }
    }

    const targetNode = this.findNodeByPath(fullPath) || createdNode;
    this.selected = targetNode;
    this.selectedPaths.clear();
    this.selectedPaths.add(fullPath);
    this.lastSelectedPath = fullPath;

    const initialData: S3BrowserFileResponse = {
      type: 'text',
      filename: fileName,
      size: 0,
      lastModified: createdNode.lastModified,
      content: ''
    };
    this.fileCache.set(fullPath, initialData);
    this.selectedFileData = initialData;
    this.fileLoading = false;
    this.fileErrorText = '';
    this.updateFileViewModel();

    this.startEditSelectedFile();
    this.saveCurrentRootState();
  }

  private async safeReadTextFile(file: File): Promise<string> {
    try {
      return await file.text();
    } catch {
      return '';
    }
  }

  private afterUploadFileSuccess(
    fullPath: string,
    file: File,
    parentPath: string,
    content: string,
    enterEditMode: boolean
  ): void {
    const parentNode = parentPath ? this.findNodeByPath(parentPath) : null;
    const level = parentNode ? parentNode.level + 1 : 0;
    const updatedAt = new Date().toISOString();

    const existing = this.findNodeByPath(fullPath);
    let targetNode: TreeNode;
    if (existing) {
      existing.size = typeof file.size === 'number' ? file.size : existing.size;
      existing.lastModified = updatedAt;
      targetNode = existing;
    } else {
      const createdNode: TreeNode = {
        name: file.name,
        type: 'file',
        size: typeof file.size === 'number' ? file.size : 0,
        lastModified: updatedAt,
        path: fullPath,
        level,
        expanded: false,
        loadingChildren: false,
        childrenLoaded: false,
        childrenError: '',
        children: []
      };

      if (parentNode && parentNode.type === 'dir') {
        parentNode.expanded = true;
        if (!parentNode.childrenLoaded) {
          parentNode.childrenLoaded = true;
        }
        parentNode.children = [...parentNode.children, createdNode];
      } else {
        this.rootNodes = [...this.rootNodes, createdNode];
      }
      targetNode = createdNode;
    }

    this.selected = targetNode;
    this.selectedPaths.clear();
    this.selectedPaths.add(fullPath);
    this.lastSelectedPath = fullPath;

    // HTML、图片、视频、二进制等需要签名 URL 或非文本预览的文件，直接请求预览接口获取完整数据
    if (this.isHtmlFileName(file.name) || this.isNonTextPreviewFile(file.name)) {
      this.loadFileDetail(fullPath);
    } else {
      const initialData: S3BrowserFileResponse = {
        type: 'text',
        filename: file.name,
        size: typeof file.size === 'number' ? file.size : targetNode.size,
        lastModified: updatedAt,
        content
      };
      this.fileCache.set(fullPath, initialData);
      this.selectedFileData = initialData;
      this.fileLoading = false;
      this.fileErrorText = '';
      this.updateFileViewModel();
    }

    if (enterEditMode) {
      this.startEditSelectedFile();
    }
    this.saveCurrentRootState();
  }

  // ==================== 目录栏拖拽调宽 ====================

  onResizeStart(event: MouseEvent): void {
    event.preventDefault();
    this.resizing = true;
    this.resizeStartX = event.clientX;
    this.resizeStartWidth = this.treeWidth;

    this.boundResizeMove = (e: MouseEvent) => this.onResizeMove(e);
    this.boundResizeEnd = () => this.onResizeEnd();

    document.addEventListener('mousemove', this.boundResizeMove);
    document.addEventListener('mouseup', this.boundResizeEnd);
    document.body.style.cursor = 'col-resize';
    document.body.style.userSelect = 'none';
  }

  private onResizeMove(event: MouseEvent): void {
    if (!this.resizing) return;
    const delta = event.clientX - this.resizeStartX;
    const newWidth = Math.min(this.TREE_MAX_WIDTH, Math.max(this.TREE_MIN_WIDTH, this.resizeStartWidth + delta));
    this.treeWidth = newWidth;
  }

  private onResizeEnd(): void {
    this.resizing = false;
    this.cleanupResize();
    document.body.style.cursor = '';
    document.body.style.userSelect = '';
  }

  private cleanupResize(): void {
    if (this.boundResizeMove) {
      document.removeEventListener('mousemove', this.boundResizeMove);
      this.boundResizeMove = null;
    }
    if (this.boundResizeEnd) {
      document.removeEventListener('mouseup', this.boundResizeEnd);
      this.boundResizeEnd = null;
    }
  }
}

interface TreeNode extends S3BrowserTreeItem {
  path: string;
  level: number;
  expanded: boolean;
  loadingChildren: boolean;
  childrenLoaded: boolean;
  childrenError: string;
  children: TreeNode[];
}

interface RootState {
  rootNodes: TreeNode[];
  selectedPath: string;
  selectedPaths: string[];
  lastSelectedPath: string;
  selectedFileData: S3BrowserFileResponse | null;
  fileCache: Map<string, S3BrowserFileResponse>;
}

interface FileSystemEntryLike {
  isFile: boolean;
  isDirectory: boolean;
  name: string;
}

interface FileSystemFileEntryLike extends FileSystemEntryLike {
  file(success: (file: File) => void, error?: (error: unknown) => void): void;
}

interface FileSystemDirectoryReaderLike {
  readEntries(
    success: (entries: FileSystemEntryLike[]) => void,
    error?: (error: unknown) => void
  ): void;
}

interface FileSystemDirectoryEntryLike extends FileSystemEntryLike {
  createReader(): FileSystemDirectoryReaderLike;
}
