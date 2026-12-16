import {
  AfterViewChecked,
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  ElementRef,
  Input,
  OnChanges,
  OnDestroy,
  QueryList,
  SimpleChanges,
  TemplateRef,
  ViewChild,
  ViewChildren,
} from '@angular/core';
import { MermaidAPI } from 'ngx-markdown';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { TaskTabsPreviewItem, ResourcePreviewService } from '../../../../services/preview/resource-preview.service';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { isAppFeatureEnabled } from '@config/app.config.helpers';
import { LogReportTaskBlock, WorkspaceFileEntry } from '../reports.types';

@Component({
  selector: 'app-workflow-subtask-panel',
  templateUrl: './workflow-subtask-panel.component.html',
  styleUrls: ['./workflow-subtask-panel.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class WorkflowSubtaskPanelComponent implements OnChanges, AfterViewChecked, OnDestroy {
  @Input() activeTab: TaskTabsPreviewItem | null = null;
  @Input() taskTabsOpenKey = 0;
  @Input() activeTaskBlocks: LogReportTaskBlock[] = [];
  @Input() previewMermaidOptions: MermaidAPI.Config = {};
  @Input() thinking: { event: string; content: string } | null = null;

  /** 合并手动展开态后的展示列表（避免模板热点方法） */
  displayTaskBlocks: LogReportTaskBlock[] = [];

  intermediateContentCollapsed = true;

  private wsEnhanceObserver?: MutationObserver;
  private wsEnhanceTimer: number | null = null;
  private readonly reasoningScrollObservers = new Map<HTMLElement, MutationObserver>();
  private reasoningScrollRafId: number | null = null;
  private readonly reasoningManualExpandedById: Record<string, boolean> = {};

  @ViewChild('switchGroupConfirmTpl') switchGroupConfirmTpl!: TemplateRef<void>;
  @ViewChildren('reasoningScrollBody')
  private reasoningScrollBodies?: QueryList<ElementRef<HTMLDivElement>>;

  readonly knowledgeDirectoryEnabled = isAppFeatureEnabled('knowledgeDirectory');

  pendingSwitchGroupName = '';
  private pendingSwitchGroupAction: (() => void) | null = null;
  private pendingSwitchModalRef: NzModalRef | null = null;

  constructor(
    private chatState: AgentChatStateService,
    private previewService: ResourcePreviewService,
    private message: NzMessageService,
    private modal: NzModalService,
    private userRoleService: UserRoleService,
    private hostRef: ElementRef<HTMLElement>,
    private cdr: ChangeDetectorRef,
  ) {}

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['taskTabsOpenKey'] && !changes['taskTabsOpenKey'].firstChange) {
      this.scrollContentToTop();
      for (const key of Object.keys(this.reasoningManualExpandedById)) {
        delete this.reasoningManualExpandedById[key];
      }
    }
    if (changes['activeTaskBlocks'] || changes['activeTab'] || changes['taskTabsOpenKey']) {
      this.rebuildDisplayTaskBlocks();
    }
  }

  private rebuildDisplayTaskBlocks(): void {
    this.displayTaskBlocks = (this.activeTaskBlocks ?? []).map((block) => {
      if (block.type !== 'reasoning') {
        return block;
      }
      if (block.streaming) {
        delete this.reasoningManualExpandedById[block.id];
      }
      return {
        ...block,
        expanded: !!block.streaming || this.reasoningManualExpandedById[block.id] === true,
      };
    });
  }

  toggleReasoningExpanded(block: LogReportTaskBlock): void {
    if (block.type !== 'reasoning' || block.streaming) {
      return;
    }
    this.reasoningManualExpandedById[block.id] = !block.expanded;
    this.rebuildDisplayTaskBlocks();
    this.cdr.markForCheck();
  }

  ngAfterViewChecked(): void {
    this.syncReasoningScrollObservers();
    if (!this.wsEnhanceObserver) {
      this.enhanceWorkspaceFilesBlocks();
      this.ensureWsEnhanceObserver();
    }
  }

  ngOnDestroy(): void {
    if (this.wsEnhanceObserver) {
      this.wsEnhanceObserver.disconnect();
      this.wsEnhanceObserver = undefined;
    }
    if (this.wsEnhanceTimer != null) {
      clearTimeout(this.wsEnhanceTimer);
      this.wsEnhanceTimer = null;
    }
    for (const observer of this.reasoningScrollObservers.values()) {
      observer.disconnect();
    }
    this.reasoningScrollObservers.clear();
    if (this.reasoningScrollRafId != null) {
      cancelAnimationFrame(this.reasoningScrollRafId);
      this.reasoningScrollRafId = null;
    }
  }

  private syncReasoningScrollObservers(): void {
    const live = new Set<HTMLElement>();
    this.reasoningScrollBodies?.forEach((bodyRef) => {
      const el = bodyRef.nativeElement;
      live.add(el);
      if (!this.reasoningScrollObservers.has(el)) {
        const observer = new MutationObserver(() => this.scheduleReasoningScrollToBottom());
        observer.observe(el, { childList: true, subtree: true, characterData: true });
        this.reasoningScrollObservers.set(el, observer);
      }
    });
    for (const [el, observer] of this.reasoningScrollObservers) {
      if (!live.has(el)) {
        observer.disconnect();
        this.reasoningScrollObservers.delete(el);
      }
    }
    this.scrollReasoningBodiesToBottom();
  }

  private scheduleReasoningScrollToBottom(): void {
    if (this.reasoningScrollRafId != null) return;
    this.reasoningScrollRafId = requestAnimationFrame(() => {
      this.reasoningScrollRafId = null;
      this.scrollReasoningBodiesToBottom();
    });
  }

  private scrollReasoningBodiesToBottom(): void {
    this.reasoningScrollBodies?.forEach((bodyRef) => {
      const el = bodyRef.nativeElement;
      if (el.dataset['autoscroll'] !== '1') return;
      el.scrollTop = el.scrollHeight;
    });
  }

  private scrollContentToTop(): void {
    const scrollable = this.hostRef.nativeElement.closest(
      '.resource-preview-window__tab-scrollable',
    ) as HTMLElement | null;
    if (scrollable) scrollable.scrollTop = 0;
  }

  toggleIntermediateContent(): void {
    this.intermediateContentCollapsed = !this.intermediateContentCollapsed;
  }

  onMarkdownReady(): void {
    requestAnimationFrame(() => {
      const links = document.querySelectorAll('.resource-preview-window__tab-content a');
      links.forEach((a) => {
        if (!a.getAttribute('href') || a.getAttribute('href')!.startsWith('#')) return;
        a.setAttribute('target', '_blank');
        a.setAttribute('rel', 'noopener noreferrer');
      });
    });
  }

  openWorkspaceFile(file: WorkspaceFileEntry): void {
    this.openWorkspaceInDirectory(file);
  }

  private openWorkspaceInDirectory(file: { filepath: string; source?: string; type?: string }): void {
    if (!isAppFeatureEnabled('knowledgeDirectory')) {
      return;
    }
    const sessionGroup = this.chatState.getState().activeSessionGroup;
    if (!sessionGroup) {
      this.message.error('无法获取当前会话所属组信息');
      return;
    }
    const currentGroup = this.userRoleService.getSelectTeam() || '';
    const initialRoot = file.source === 'workspace_personal' ? 'personal' : 'group';
    const doOpen = () => {
      this.previewService.openKnowledgeDirectoryPreview({
        groupName: sessionGroup,
        initialPath: file.filepath,
        initialRoot,
      });
    };

    if (currentGroup === sessionGroup) {
      doOpen();
      return;
    }

    this.pendingSwitchGroupName = sessionGroup;
    this.pendingSwitchGroupAction = doOpen;
    const ref: NzModalRef = this.modal.create({
      nzContent: this.switchGroupConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.pendingSwitchModalRef = ref;
  }

  confirmSwitchGroup(): void {
    const groupName = this.pendingSwitchGroupName;
    const action = this.pendingSwitchGroupAction;
    this.pendingSwitchModalRef?.close();
    this.pendingSwitchModalRef = null;
    this.pendingSwitchGroupAction = null;
    if (groupName) this.userRoleService.changeSelectTeam(groupName);
    action?.();
  }

  cancelSwitchGroup(): void {
    this.pendingSwitchModalRef?.close();
    this.pendingSwitchModalRef = null;
    this.pendingSwitchGroupAction = null;
  }

  trackByTaskBlock = (_: number, block: { id: string }): string => block.id;

  private enhanceWorkspaceFilesBlocks(): void {
    const root = this.hostRef.nativeElement;
    const MARKER = 'workspace-files';
    const preNodes = root.querySelectorAll<HTMLElement>('.resource-preview-window__tab-content pre');
    preNodes.forEach((pre) => {
      if (pre.dataset['workspaceFilesEnhanced'] === '1') return;
      const code = pre.querySelector('code');
      if (!code) return;
      const hasClass = code.classList.contains('language-workspace-files');
      const text = code.textContent ?? '';
      const startsWithMarker =
        text.trimStart().startsWith(MARKER + '\n') || text.trimStart().startsWith(MARKER + '\r\n');
      if (!hasClass && !startsWithMarker) return;
      const jsonText = hasClass ? text.trim() : text.trimStart().slice(MARKER.length).trim();
      let files: Array<{ filepath: string; source?: string }>;
      try {
        files = JSON.parse(jsonText);
        if (!Array.isArray(files)) return;
      } catch { return; }
      pre.dataset['workspaceFilesEnhanced'] = '1';
      const fileList = document.createElement('div');
      fileList.className = 'workspace-files-list';
      files.forEach((file) => fileList.appendChild(this.createWorkspaceFileItem(file)));
      pre.parentNode?.insertBefore(fileList, pre);
      pre.remove();
    });
  }

  private ensureWsEnhanceObserver(): void {
    if (this.wsEnhanceObserver) return;
    const root = this.hostRef.nativeElement;
    this.wsEnhanceObserver = new MutationObserver(() => {
      if (this.wsEnhanceTimer != null) return;
      this.wsEnhanceTimer = window.setTimeout(() => {
        this.wsEnhanceTimer = null;
        this.enhanceWorkspaceFilesBlocks();
      }, 50);
    });
    this.wsEnhanceObserver.observe(root, { childList: true, subtree: true });
  }

  private createWorkspaceFileItem(file: { filepath: string; source?: string; type?: string }): HTMLElement {
    const isDir = file.type === 'dir';
    const item = document.createElement('div');
    item.className = 'workspace-file-item';
    const icon = document.createElement('span');
    icon.className = 'workspace-file-icon workspace-file-icon--emoji';
    icon.textContent = isDir ? '📁' : '📄';
    icon.setAttribute('aria-hidden', 'true');
    item.appendChild(icon);
    const pathSpan = document.createElement('span');
    pathSpan.className = 'workspace-file-path';
    pathSpan.textContent = file.filepath;
    pathSpan.title = file.filepath;
    item.appendChild(pathSpan);
    const badge = document.createElement('span');
    badge.className = 'workspace-file-badge';
    if (file.source === 'workspace_personal') {
      badge.textContent = '个人';
      badge.classList.add('workspace-file-badge--personal');
    } else {
      badge.textContent = '组';
      badge.classList.add('workspace-file-badge--group');
    }
    item.appendChild(badge);
    if (this.knowledgeDirectoryEnabled) {
      item.addEventListener('click', () => this.openWorkspaceInDirectory(file));
    } else {
      item.classList.add('workspace-file-item--static');
    }
    return item;
  }
}
