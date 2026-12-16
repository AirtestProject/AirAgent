import {
  Component,
  OnInit,
  OnDestroy,
  OnChanges,
  SimpleChanges,
  ChangeDetectorRef,
  ViewChild,
  Input,
  Output,
  EventEmitter,
  TemplateRef,
} from '@angular/core';
import { DomSanitizer, SafeUrl } from '@angular/platform-browser';
import { Subject, Subscription } from 'rxjs';
import { takeUntil, take, debounceTime, distinctUntilChanged, finalize, timeout } from 'rxjs/operators';

import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { DigitalWorkerService, EvalTemplate } from '../../../../services/digital-worker/digital-worker.service';
import { UtilsService } from '../../../../services/core/utils.service';
import { JwtKeyService, JwtKey } from '../../../../services/jwt/jwt-key.service';
import { GlobalStateService } from '../../../../services/core/globalState.service';
import { AgentSkillsService } from '../../../../services/settings/agent-skills.service';
import { ChatMountStateService } from '../../../../services/chat/chat-mount-state.service';
import { EVAL_MODULE_ENABLED } from '@domain/mount';
import {
  DwCategory,
  DigitalWorker,
  DwEvalConfig,
  GroupUser,
  DwVisibility,
  DwEditableBy,
  DW_VISIBILITY_OPTIONS,
  ScopeGroupOption,
  ScopeUserOption,
  JwksKey,
  DwGenerateDocRequest,
} from '@domain/digital-worker';

@Component({
  selector: 'app-dw-worker-form-modal',
  templateUrl: './worker-form-modal.component.html',
  styleUrls: ['./worker-form-modal.component.less'],
})
export class WorkerFormModalComponent implements OnInit, OnChanges, OnDestroy {
  private destroy$ = new Subject<void>();

  // ── Inputs ────────────────────────────────────
  @Input() visible = false;
  @Input() formMode: 'create' | 'edit' = 'create';
  @Input() categories: DwCategory[] = [];
  @Input() canAssignCreator = false;
  @Input() creatorOptions: GroupUser[] = [];
  @Input() creatorOptionsLoading = false;
  @Input() initialFormData: {
    id: number;
    name: string;
    displayName: string;
    description: string;
    avatar: string;
    category: number | null;
    groupName: string;
    agentType: 'default' | 'skills';
    agentUrl: string;
    skills: string[];
    cli: 'claudecode' | '';
    gitRepo: string;
    samplePrompt: string;
    manual: string;
    visibility: DwVisibility;
    createdBy: number | null;
    authEnabled: boolean;
    signingKeyId: number | null;
    signingKeyName: string | null;
  } | null = null;

  // ── Outputs ───────────────────────────────────
  @Output() visibleChange = new EventEmitter<boolean>();
  @Output() saved = new EventEmitter<void>();
  /** 保存成功且确认为 AI 评测：父页负责发 WS / 等 RunStarted / 跳转 */
  @Output() aiEvalRequested = new EventEmitter<string>();

  // ── ViewChild ─────────────────────────────────
  @ViewChild('interruptGenerateTpl', { static: true }) interruptGenerateTpl!: TemplateRef<unknown>;
  @ViewChild('aiEvalLeaveConfirmTpl', { static: true }) aiEvalLeaveConfirmTpl!: TemplateRef<unknown>;
  @ViewChild('deleteMineEvalTplConfirmTpl', { static: true }) deleteMineEvalTplConfirmTpl!: TemplateRef<unknown>;
  @ViewChild('saveEvalTplModalTpl') saveEvalTplModalTpl!: TemplateRef<unknown>;

  // ── Form state ────────────────────────────────
  workerFormSaving = false;
  workerDetailLoading = false;
  workerFormData: {
    id: number;
    name: string;
    displayName: string;
    description: string;
    avatar: string;
    category: number | null;
    groupName: string;
    agentType: 'default' | 'skills';
    agentUrl: string;
    skills: string[];
    cli: 'claudecode' | '';
    gitRepo: string;
    samplePrompt: string;
    manual: string;
    visibility: DwVisibility;
    createdBy: number | null;
    authEnabled: boolean;
    signingKeyId: number | null;
    signingKeyName: string | null;
  } = this.getEmptyWorkerForm();

  // ── JWT ───────────────────────────────────────
  jwtKeys: JwtKey[] = [];
  jwtKeysLoading = false;
  editingSigningKey = false;
  workerAuthManageable = true;
  private workerAuthEnabledOnOpen = false;
  workerAuthPublicKey: string | null = null;
  workerAuthJwks: { keys: JwksKey[] } | null = null;
  workerJustSavedWithAuth = false;

  // ── Generate manual ───────────────────────────
  generateManualLoading = false;
  readonly generateManualLoadingHint = '生成中，关闭弹窗会中断生成';
  private generateDocSub?: Subscription;
  private interruptGenerateModalRef: NzModalRef | null = null;

  // ── Save eval tpl ─────────────────────────────
  private saveEvalTplModalRef: NzModalRef | null = null;
  private aiEvalLeaveConfirmRef: NzModalRef | null = null;
  private deleteMineEvalTplConfirmRef: NzModalRef | null = null;
  /** 删除确认弹窗展示用的模板名 */
  pendingDeleteMineEvalTplName = '';
  private pendingDeleteMineEvalTpl: EvalTemplate | null = null;
  /** 确认「AI 对话生成模板」后：保存成功即关闭编辑弹窗，由父页发 WS 再跳转 */
  private pendingLeaveForAiEval = false;
  newEvalTplName = '';
  saveEvalTplLoading = false;
  updateEvalTplLoading = false;

  // ── Langfuse ──────────────────────────────────
  langfuseSecretKey = '';
  langfusePublicKey = '';
  langfuseSecretVisible = false;

  // ── Auth example ──────────────────────────────
  authExampleModalRef: NzModalRef | null = null;
  authExampleCopied = false;
  private authExampleCopiedTimer: ReturnType<typeof setTimeout> | null = null;
  readonly authExampleCode = `from agno.os.config import AuthorizationConfig

# 从环境变量读取 RS256 公钥（PEM 格式），用于验签平台签发的 JWT
# .env 中换行符存为字面量 \\\\n，这里还原为真换行
_vk = os.getenv("JWT_VERIFICATION_KEY", "")
_vk = _vk.replace("\\\\n", "\\n").strip()

# 也支持通过 JWKS 文件提供公钥（与 verification_keys 二选一即可）
_jwks_file = os.getenv("JWT_JWKS_FILE", "")

# 创建 AgentOS，开启 JWT 鉴权
# authorization=True 会自动挂载 JWTMiddleware，无有效 token → 401
# AuthorizationConfig 指定验签公钥和算法
agent_os = AgentOS(
    agents=agents,
    tracing=True,
    authorization=True,
    authorization_config=AuthorizationConfig(
        verification_keys=[_vk] if _vk else None,  # PEM 公钥列表
        jwks_file=_jwks_file or None,               # JWKS 文件路径
        algorithm="RS256",                          # 签名算法
    )
)`;

  visibilityOptions = DW_VISIBILITY_OPTIONS;

  // ── Skills ────────────────────────────────────
  skillOptions: { skillId: string; displayName?: string; skillName?: string }[] = [];
  skillOptionsLoading = true;
  skillHasMore = false;
  private skillPageSize = 20;
  private skillOffset = 0;
  private skillSearchTerm = '';
  private skillSearchSubject$ = new Subject<string>();
  skillLoadingMore = false;
  private skillNameMap = new Map<string, { skillName: string; displayName: string }>();
  private skillLoadSub?: Subscription;
  skillSelectOpen = false;
  private workerModalScrollHandler: (() => void) | null = null;

  // ── Scope ─────────────────────────────────────
  scopeGroups: string[] = [];
  scopeUsers: string[] = [];
  scopeUserDisplayMap: Record<string, string> = {};
  currentUsername = '';

  scopeGroupSearch = '';
  scopeGroupOptions: ScopeGroupOption[] = [];
  scopeGroupSearchLoading = false;
  showScopeGroupDropdown = false;
  scopeGroupDropdownStyle: Record<string, string> = {};
  scopeGroupActiveIndex = -1;
  private scopeGroupSearch$ = new Subject<string>();
  private scopeGroupBlurTimer: ReturnType<typeof setTimeout> | null = null;

  scopeUserSearch = '';
  scopeUserOptions: ScopeUserOption[] = [];
  scopeUserSearchLoading = false;
  showScopeUserDropdown = false;
  scopeUserDropdownStyle: Record<string, string> = {};
  scopeUserActiveIndex = -1;
  private scopeUserSearch$ = new Subject<string>();
  private scopeUserBlurTimer: ReturnType<typeof setTimeout> | null = null;

  // ── Editable by ───────────────────────────────
  workerEditableByProject = false;
  editableUsers: string[] = [];
  editableUserDisplayMap: Record<string, string> = {};
  editableCreatorUsername = '';
  private editableByOnOpen: DwEditableBy = 'specified';
  private editableUsersOnOpen: string[] = [];

  editableUserSearch = '';
  editableUserOptions: ScopeUserOption[] = [];
  editableUserSearchLoading = false;
  showEditableUserDropdown = false;
  editableUserDropdownStyle: Record<string, string> = {};
  editableUserActiveIndex = -1;
  private editableUserSearch$ = new Subject<string>();
  private editableUserBlurTimer: ReturnType<typeof setTimeout> | null = null;

  // ── Avatar picker ─────────────────────────────
  avatarPickerVisible = false;
  avatarPickerTab: 'default' | 'custom' = 'default';
  selectedDefaultAvatar = '';
  readonly defaultAvatarList: string[] = Array.from({ length: 20 }, (_, i) => `assets/defaultHeaderIcons/${i + 1}.png`);
  customAvatarOriginalSrc = '';
  customAvatarZoom = 1;
  customAvatarOffset = { x: 0, y: 0 };
  customAvatarDragging = false;
  cropDragging = false;
  private naturalImgWidth = 0;
  private naturalImgHeight = 0;
  private cropDragActive = false;
  private cropDragStart = { x: 0, y: 0 };
  private cropDragStartOffset = { x: 0, y: 0 };

  // ── Eval ──────────────────────────────────────
  readonly evalModuleEnabled = EVAL_MODULE_ENABLED;

  evalTemplatesLoading = false;
  platformEvalTemplates: EvalTemplate[] = [];
  /** AI 对话生成的模板（type=agent），展示在通用模板右侧 */
  agentEvalTemplates: EvalTemplate[] = [];
  mineEvalTemplates: EvalTemplate[] = [];
  selectedEvalTplId: number | null = null;
  /** 当前选中是否为「我的模板」（更新模板按钮可用） */
  selectedEvalTplIsMine = false;
  evalCriteria: Array<{ name: string; weight: number; ratio: number; rules: string[] }> = [];
  evalCriteriaErrors: string[] = [];
  expandedCriteriaIndex: number | null = null;

  get evalHasWeightError(): boolean {
    return this.evalCriteriaErrors.some(e => e !== '');
  }

  get evalWeightTotal(): number {
    return this.evalCriteria.reduce((sum, item) => sum + (item.weight || 0), 0);
  }

  get evalRatioTotal(): number {
    return this.evalCriteria.reduce((sum, item) => sum + (item.ratio || 0), 0);
  }

  /** 当前组名（父组件通过 userRole.getSelectTeam() 获取，新建时默认值用） */
  private get groupName(): string {
    return this.userRole.getSelectTeam() || '_demo';
  }

  constructor(
    private dwService: DigitalWorkerService,
    private cdr: ChangeDetectorRef,
    private sanitizer: DomSanitizer,
    private message: NzMessageService,
    private modal: NzModalService,
    public userRole: UserRoleService,
    private utilsService: UtilsService,
    private jwtKeyService: JwtKeyService,
    private globalState: GlobalStateService,
    private agentSkillsService: AgentSkillsService,
    private chatMountState: ChatMountStateService,
  ) { }

  ngOnInit(): void {
    // 初始化当前用户名
    const initInfo = this.userRole.userInfo;
    if (initInfo?.username) {
      this.currentUsername = initInfo.username;
      this.scopeUserDisplayMap[initInfo.username] = initInfo.lastName || initInfo.firstName || initInfo.username;
    }
    this.userRole.userInfoChange.pipe(takeUntil(this.destroy$)).subscribe((info) => {
      if (info?.username && !this.currentUsername) {
        this.currentUsername = info.username;
        this.scopeUserDisplayMap[info.username] = info.lastName || info.firstName || info.username;
      }
    });

    // 技能搜索防抖
    this.skillSearchSubject$
      .pipe(debounceTime(150), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe((term) => {
        this.skillSearchTerm = term;
        this.loadSkillOptions(true);
      });

    // 可见范围「指定项目」搜索防抖
    this.scopeGroupSearch$.pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$)).subscribe((kw) => {
      const text = kw.trim();
      if (!text) {
        this.scopeGroupOptions = [];
        this.scopeGroupSearchLoading = false;
        this.showScopeGroupDropdown = false;
        this.cdr.markForCheck();
        return;
      }
      this.scopeGroupSearchLoading = true;
      this.showScopeGroupDropdown = true;
      this.dwService.searchGroups(text).pipe(takeUntil(this.destroy$)).subscribe({
        next: (res) => {
          this.scopeGroupOptions = (res || []).filter((g) => !this.scopeGroups.includes(g.name));
          this.scopeGroupSearchLoading = false;
          this.scopeGroupActiveIndex = -1;
          this.cdr.markForCheck();
        },
        error: () => {
          this.scopeGroupOptions = [];
          this.scopeGroupSearchLoading = false;
          this.cdr.markForCheck();
        },
      });
    });

    // 可见范围「指定人员」搜索防抖
    this.scopeUserSearch$.pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$)).subscribe((kw) => {
      const text = kw.trim();
      if (!text) {
        this.scopeUserOptions = [];
        this.scopeUserSearchLoading = false;
        this.showScopeUserDropdown = false;
        this.cdr.markForCheck();
        return;
      }
      this.scopeUserSearchLoading = true;
      this.showScopeUserDropdown = true;
      this.dwService.searchUsers(text).pipe(takeUntil(this.destroy$)).subscribe({
        next: (res) => {
          this.scopeUserOptions = (res || []).filter((u) => !this.scopeUsers.includes(u.username));
          this.scopeUserSearchLoading = false;
          this.scopeUserActiveIndex = -1;
          this.cdr.markForCheck();
        },
        error: () => {
          this.scopeUserOptions = [];
          this.scopeUserSearchLoading = false;
          this.cdr.markForCheck();
        },
      });
    });

    // 编辑权限「指定人员」搜索防抖
    this.editableUserSearch$.pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$)).subscribe((kw) => {
      const text = kw.trim();
      if (!text) {
        this.editableUserOptions = [];
        this.editableUserSearchLoading = false;
        this.showEditableUserDropdown = false;
        this.cdr.markForCheck();
        return;
      }
      this.editableUserSearchLoading = true;
      this.showEditableUserDropdown = true;
      this.dwService.searchUsers(text).pipe(takeUntil(this.destroy$)).subscribe({
        next: (res) => {
          this.editableUserOptions = (res || []).filter((u) => !this.editableUsers.includes(u.username));
          this.editableUserSearchLoading = false;
          this.editableUserActiveIndex = -1;
          this.cdr.markForCheck();
        },
        error: () => {
          this.editableUserOptions = [];
          this.editableUserSearchLoading = false;
          this.cdr.markForCheck();
        },
      });
    });
  }

  ngOnChanges(changes: SimpleChanges): void {
    // 监听 visible 变为 true：按 formMode 初始化表单
    if (changes['visible'] && this.visible && !changes['visible'].previousValue) {
      if (this.formMode === 'create') {
        this._initCreate();
      } else if (this.formMode === 'edit' && this.initialFormData) {
        this._initEdit();
      }
    }
  }

  ngOnDestroy(): void {
    this.interruptGenerateModalRef?.close();
    this.aiEvalLeaveConfirmRef?.close();
    this.deleteMineEvalTplConfirmRef?.close();
    this.generateDocSub?.unsubscribe();
    this.destroy$.next();
    this.destroy$.complete();
    this._removeWorkerModalScrollListener();
    if (this.scopeGroupBlurTimer) clearTimeout(this.scopeGroupBlurTimer);
    if (this.scopeUserBlurTimer) clearTimeout(this.scopeUserBlurTimer);
    if (this.editableUserBlurTimer) clearTimeout(this.editableUserBlurTimer);
    if (this.authExampleCopiedTimer) clearTimeout(this.authExampleCopiedTimer);
  }

  // ══════════════════════════════
  // 初始化逻辑
  // ══════════════════════════════

  private _initCreate(): void {
    this.workerFormData = this.getEmptyWorkerForm();
    this.workerAuthManageable = true;
    this.workerAuthEnabledOnOpen = false;
    this.workerAuthPublicKey = null;
    this.workerAuthJwks = null;
    this.workerJustSavedWithAuth = false;
    this.editingSigningKey = false;
    this.scopeGroups = this.groupName ? [this.groupName] : [];
    this.scopeUsers = this.currentUsername ? [this.currentUsername] : [];
    this._resetScopeSearch();
    this.workerEditableByProject = false;
    this.editableCreatorUsername = this.currentUsername;
    this.editableUsers = this.currentUsername ? [this.currentUsername] : [];
    this.editableUserDisplayMap = this.currentUsername
      ? { [this.currentUsername]: this.resolveUserDisplayName(this.currentUsername) }
      : {};
    this.editableByOnOpen = 'specified';
    this.editableUsersOnOpen = [...this.editableUsers];
    this._resetEditableUserSearch();
    this.loadJwtKeys();
    this.loadSkillOptions(true);
    if (this.evalModuleEnabled) {
      this.loadEvalTemplates();
    }
    this.evalCriteria = [];
    this.evalCriteriaErrors = [];
    this.langfusePublicKey = '';
    this.langfuseSecretKey = '';
    this.selectedEvalTplId = null;
    this.selectedEvalTplIsMine = false;
  }

  private _initEdit(): void {
    if (!this.initialFormData) return;
    // 从父组件注入的 initialFormData 只携带基本字段；详细数据通过接口加载
    this.workerFormData = { ...this.getEmptyWorkerForm(), ...this.initialFormData };
    this.workerJustSavedWithAuth = false;
    this.editingSigningKey = false;
    this.evalCriteria = [];
    this.evalCriteriaErrors = [];
    this.langfusePublicKey = '';
    this.langfuseSecretKey = '';
    this.selectedEvalTplId = null;
    this.selectedEvalTplIsMine = false;
    this.loadJwtKeys();
    this.loadSkillOptions(true);
    if (this.evalModuleEnabled) {
      this.loadEvalTemplates();
    }
    this.workerDetailLoading = true;
    // 鉴权设置权限
    this.workerAuthManageable = (this.initialFormData as any)._authManageable === true;

    this.dwService
      .getWorkerDetail(this.initialFormData.id, { groupName: this.initialFormData.groupName || this.groupName })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => { this.workerDetailLoading = false; }),
      )
      .subscribe({
        next: (detail) => { this._fillEditWorkerForm(detail); },
        error: () => {
          this.message.error('加载数字员工详情失败，请重新打开编辑弹窗');
          this.visibleChange.emit(false);
        },
      });
  }

  private _fillEditWorkerForm(worker: DigitalWorker): void {
    this.workerFormData = {
      id: worker.id,
      name: worker.name,
      displayName: worker.displayName,
      description: worker.description || '',
      avatar: worker.avatar || '',
      category: worker.category,
      agentType: worker.workerType === 'skills' ? 'skills' : 'default',
      agentUrl: worker.agentUrl || '',
      skills: (() => {
        const raw = worker.skills ?? [];
        const ids: string[] = [];
        const seed: { skillId: string; displayName?: string; skillName?: string }[] = [];
        raw.forEach((s) => {
          const id = s.skillId;
          const name = s.skillName;
          const display = s.displayName;
          if (id) {
            ids.push(id);
            this.skillNameMap.set(id, { skillName: name || '', displayName: display || '' });
            seed.push({ skillId: id, displayName: display, skillName: name });
          }
        });
        this.skillOptions = seed;
        return ids;
      })(),
      gitRepo: worker.gitRepo || '',
      cli: (worker.cli as 'claudecode' | '') || 'claudecode',
      samplePrompt: worker.samplePrompt || '',
      manual: worker.manual || '',
      visibility: worker.visibility === 'private' || worker.visibility === 'project' ? 'private' : 'global',
      createdBy: worker.createdBy ?? null,
      groupName: worker.groupName || localStorage.getItem('selectTeam') || '_demo',
      authEnabled: worker.authEnabled === true,
      signingKeyId: worker.signingKey ?? null,
      signingKeyName: worker.signingKeyName ?? null,
    };
    this.workerAuthEnabledOnOpen = worker.authEnabled === true;
    this.workerAuthPublicKey = worker.publicKey || null;
    this.workerAuthJwks = worker.jwt || null;
    // 可见范围 scope
    this.scopeGroups = worker.scopeGroupNames ? [...worker.scopeGroupNames] : this.groupName ? [this.groupName] : [];
    if (worker.scopeUsernames?.length) {
      this.scopeUsers = worker.scopeUsernames.map((u) => u.username);
      worker.scopeUsernames.forEach((u) => {
        this.scopeUserDisplayMap[u.username] = u.lastName || u.username;
      });
    } else {
      this.scopeUsers = this.currentUsername ? [this.currentUsername] : [];
    }
    if (this.currentUsername && !this.scopeUsers.includes(this.currentUsername)) {
      this.scopeUsers = [this.currentUsername, ...this.scopeUsers];
    }
    this._resetScopeSearch();
    // 编辑权限
    const editableBy: DwEditableBy = worker.editableBy === 'project' ? 'project' : 'specified';
    this.workerEditableByProject = editableBy === 'project';
    this.editableCreatorUsername = worker.createdByUsername || this.currentUsername || '';
    this.editableUserDisplayMap = {};
    let editableNames: string[] = [];
    if (Array.isArray(worker.editableUsernames)) {
      worker.editableUsernames.forEach((u) => {
        if (u?.username) {
          editableNames.push(u.username);
          this.editableUserDisplayMap[u.username] = u.lastName || u.username;
        }
      });
    }
    if (this.editableCreatorUsername && !editableNames.includes(this.editableCreatorUsername)) {
      editableNames = [this.editableCreatorUsername, ...editableNames];
    }
    this.editableUsers = editableNames;
    this.editableUsers.forEach((u) => {
      if (!this.editableUserDisplayMap[u]) {
        this.editableUserDisplayMap[u] = this.resolveUserDisplayName(u);
      }
    });
    this.editableByOnOpen = editableBy;
    this.editableUsersOnOpen = [...this.editableUsers];
    this._resetEditableUserSearch();
    // 评测配置
    this._applyEvalConfig(worker.evalConfig);
    this.cdr.markForCheck();
  }

  // ══════════════════════════════
  // 工具方法
  // ══════════════════════════════

  private getEmptyWorkerForm() {
    return {
      id: 0,
      name: '',
      displayName: '',
      description: '',
      avatar: '',
      category: null as number | null,
      groupName: this.userRole.getSelectTeam() || '_demo',
      agentType: 'default' as 'default' | 'skills',
      agentUrl: '',
      skills: [] as string[],
      cli: 'claudecode' as 'claudecode' | '',
      gitRepo: '',
      samplePrompt: '',
      manual: '',
      visibility: 'private' as DwVisibility,
      createdBy: null as number | null,
      authEnabled: false,
      signingKeyId: null as number | null,
      signingKeyName: null as string | null,
    };
  }

  getAvatarSrc(avatar: string): SafeUrl {
    if (avatar?.startsWith('data:')) {
      return this.sanitizer.bypassSecurityTrustUrl(avatar);
    }
    return avatar;
  }

  getVisibilityLabel(value: DwVisibility): string {
    const normalizedValue = value === 'project' ? 'private' : value;
    const opt = this.visibilityOptions.find((o) => o.value === normalizedValue);
    return opt ? opt.label : normalizedValue;
  }

  trackBySkillId(_index: number, item: { skillId: string }): string {
    return item.skillId;
  }

  trackByIndex(index: number): number {
    return index;
  }

  // ══════════════════════════════
  // JWT / 鉴权
  // ══════════════════════════════

  private loadJwtKeys(): void {
    this.jwtKeysLoading = true;
    this.jwtKeyService.list().pipe(takeUntil(this.destroy$)).subscribe({
      next: (keys) => {
        this.jwtKeys = keys ?? [];
        this.jwtKeysLoading = false;
        this.cdr.markForCheck();
      },
      error: () => {
        this.jwtKeys = [];
        this.jwtKeysLoading = false;
        this.cdr.markForCheck();
      },
    });
  }

  openJwtManager(): void {
    this.globalState.notify('agno.openJwtManager', true);
    const sub = this.globalState.subscribe('agno.jwtKeysChanged', (v: unknown) => {
      if (v !== undefined && this.visible) {
        this.loadJwtKeys();
      }
    });
    const checkClose = setInterval(() => {
      if (!this.visible) {
        sub.unsubscribe();
        clearInterval(checkClose);
      }
    }, 500);
  }

  async copyAuthPublicKey(publicKey: string | null | undefined): Promise<void> {
    if (!publicKey) return;
    const ok = await this.utilsService.copyText(publicKey);
    if (ok) {
      this.message.success('公钥已复制到剪贴板');
    } else {
      this.message.error('复制失败，请稍后重试');
    }
  }

  downloadAuthJwks(jwks: { keys: JwksKey[] } | null | undefined, workerName?: string): void {
    if (!jwks) return;
    const content = JSON.stringify(jwks, null, 2);
    const blob = new Blob([content], { type: 'application/json' });
    const fileName = `${workerName || 'digital-worker'}-jwks.json`;
    const objectUrl = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = objectUrl;
    anchor.download = fileName;
    document.body.appendChild(anchor);
    anchor.click();
    document.body.removeChild(anchor);
    URL.revokeObjectURL(objectUrl);
  }

  openAuthExampleModal(tpl: TemplateRef<unknown>): void {
    this.authExampleModalRef = this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: true,
      nzWidth: 560,
      nzClassName: 'dw-auth-example-modal',
    });
  }

  closeAuthExampleModal(): void {
    this.authExampleModalRef?.close();
    this.authExampleCopied = false;
    if (this.authExampleCopiedTimer) {
      clearTimeout(this.authExampleCopiedTimer);
      this.authExampleCopiedTimer = null;
    }
  }

  async copyAuthExample(): Promise<void> {
    const ok = await this.utilsService.copyText(this.authExampleCode);
    if (!ok) {
      this.message.error('复制失败，请稍后重试');
      return;
    }
    this.authExampleCopied = true;
    if (this.authExampleCopiedTimer) clearTimeout(this.authExampleCopiedTimer);
    this.authExampleCopiedTimer = setTimeout(() => {
      this.authExampleCopied = false;
      this.authExampleCopiedTimer = null;
    }, 1600);
  }

  // ══════════════════════════════
  // 技能下拉
  // ══════════════════════════════

  private loadSkillOptions(reset = false): void {
    if (reset) {
      this.skillLoadSub?.unsubscribe();
    } else if (this.skillOptionsLoading || this.skillLoadingMore) {
      return;
    }
    if (reset) {
      this.skillOffset = 0;
      this.skillHasMore = false;
      const selectedSet = new Set(this.workerFormData.skills);
      this.skillOptions = this.skillOptions.filter((s) => selectedSet.has(s.skillId));
    }
    const isMore = !reset;
    if (isMore) {
      if (!this.skillHasMore) return;
      this.skillLoadingMore = true;
    } else {
      if (!this.skillOptionsLoading) {
        this.skillOptionsLoading = true;
        this.cdr.markForCheck();
      }
    }
    const params: any = {
      group_name: this.groupName,
      limit: this.skillPageSize,
      offset: this.skillOffset,
    };
    if (this.skillSearchTerm) params.search = this.skillSearchTerm;
    this.skillLoadSub = this.agentSkillsService
      .getSkillList(params)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          const items = (res.items ?? []).map((s: any) => ({
            skillId: s.id,
            displayName: s.displayName,
            skillName: s.name,
          }));
          const selectedSet = new Set(this.workerFormData.skills);
          const inPage = new Set(items.map((s) => s.skillId));
          const keep = this.skillOptions.filter((s) => selectedSet.has(s.skillId) && !inPage.has(s.skillId));
          this.skillOptions = reset ? [...keep, ...items] : [...this.skillOptions, ...items];
          items.forEach((s) => this.skillNameMap.set(s.skillId, { skillName: s.skillName || '', displayName: s.displayName || '' }));
          this.skillOffset += items.length;
          this.skillHasMore = items.length >= this.skillPageSize;
          this.skillOptionsLoading = false;
          this.skillLoadingMore = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.skillOptionsLoading = false;
          this.skillLoadingMore = false;
          this.cdr.markForCheck();
        },
      });
  }

  onSkillSearch(term: string): void {
    const t = (term || '').trim();
    if (!t) return;
    const selectedSet = new Set(this.workerFormData.skills);
    this.skillOptions = this.skillOptions.filter((s) => selectedSet.has(s.skillId));
    this.skillOptionsLoading = true;
    this.cdr.markForCheck();
    this.skillSearchSubject$.next(t);
  }

  onSkillScrollToBottom(): void {
    if (this.skillHasMore && !this.skillOptionsLoading && !this.skillLoadingMore) {
      this.loadSkillOptions(false);
    }
  }

  onSkillOpenChange(open: boolean): void {
    this.skillSelectOpen = open;
    if (open) {
      const modalBody = document.querySelector('.wk-worker-modal .ant-modal-body') as HTMLElement;
      if (modalBody && !this.workerModalScrollHandler) {
        this.workerModalScrollHandler = () => {
          if (this.skillSelectOpen) {
            this.skillSelectOpen = false;
            this.cdr.markForCheck();
          }
        };
        modalBody.addEventListener('scroll', this.workerModalScrollHandler, { passive: true });
      }
      this.skillSearchTerm = '';
      const selectedSet = new Set(this.workerFormData.skills);
      this.skillOptions = this.skillOptions.filter((s) => selectedSet.has(s.skillId));
      this.skillOptionsLoading = true;
      this.cdr.markForCheck();
      this.loadSkillOptions(true);
    } else {
      this._removeWorkerModalScrollListener();
    }
  }

  private _removeWorkerModalScrollListener(): void {
    const modalBody = document.querySelector('.wk-worker-modal .ant-modal-body') as HTMLElement;
    if (modalBody && this.workerModalScrollHandler) {
      modalBody.removeEventListener('scroll', this.workerModalScrollHandler);
      this.workerModalScrollHandler = null;
    }
  }

  getWorkerModalContainer = (_trigger: HTMLElement): HTMLElement =>
    (document.querySelector('.wk-worker-modal .ant-modal-body') as HTMLElement) ?? document.body;

  // ══════════════════════════════
  // 弹窗关闭 / 保存
  // ══════════════════════════════

  closeWorkerModal(): void {
    if (this.generateManualLoading) {
      this.visibleChange.emit(true);
      this.cdr.markForCheck();
      this.confirmInterruptGenerateThenClose();
      return;
    }
    this.forceCloseWorkerModal();
  }

  private confirmInterruptGenerateThenClose(): void {
    if (this.interruptGenerateModalRef) return;
    this.interruptGenerateModalRef = this.modal.create({
      nzContent: this.interruptGenerateTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.interruptGenerateModalRef.afterClose.pipe(take(1), takeUntil(this.destroy$)).subscribe((result) => {
      this.interruptGenerateModalRef = null;
      if (result === 'confirm') {
        this.forceCloseWorkerModal();
        return;
      }
      if (this.generateManualLoading) {
        this.visibleChange.emit(true);
        this.cdr.markForCheck();
      }
    });
  }

  private forceCloseWorkerModal(): void {
    this.generateDocSub?.unsubscribe();
    this.generateDocSub = undefined;
    this.generateManualLoading = false;
    this.workerFormSaving = false;
    this.workerJustSavedWithAuth = false;
    this.closeAuthExampleModal();
    this.visibleChange.emit(false);
  }

  saveWorker(): void {
    const { name, displayName, category, groupName, visibility, agentType, agentUrl, skills, description } = this.workerFormData;
    const errors: string[] = [];
    if (!name.trim()) errors.push('ID');
    if (!displayName.trim()) errors.push('展示名称');
    if (!category) errors.push('分类');
    if (!groupName) errors.push('归属项目');
    if (!visibility) errors.push('可见范围');
    if (!agentType) errors.push('类型');
    if (agentType === 'default' && !agentUrl.trim()) errors.push('Agent URL');
    if (agentType === 'skills' && (!skills || skills.length === 0)) errors.push('技能');
    if (!description.trim()) errors.push('简述');
    if (errors.length) {
      this.message.warning(`${errors.join('、')}不能为空`);
      this.pendingLeaveForAiEval = false;
      return;
    }
    if (visibility === 'private' && this.scopeGroups.length === 0 && this.scopeUsers.length === 0) {
      this.message.warning('请至少选择一个项目组或指定人员');
      this.pendingLeaveForAiEval = false;
      return;
    }
    if (this.workerAuthManageable && this.workerFormData.authEnabled && !this.workerFormData.signingKeyId) {
      this.message.warning('开启接口鉴权后需选择 JWT 密钥');
      this.pendingLeaveForAiEval = false;
      return;
    }
    if (this.evalModuleEnabled) {
      if (this.formMode === 'edit' && this.evalCriteria.length === 0) {
        this.message.warning('至少需要保留 1 个评测标准项');
        this.pendingLeaveForAiEval = false;
        return;
      }
      const emptyNameIdx = this.evalCriteria.findIndex(c => !c.name.trim());
      if (emptyNameIdx !== -1) {
        this.message.warning(`第 ${emptyNameIdx + 1} 个评测标准项名称不能为空`);
        this.pendingLeaveForAiEval = false;
        return;
      }
    }

    this.workerFormSaving = true;
    const payload: any = {
      name: name.trim(),
      displayName: displayName.trim(),
      description: this.workerFormData.description.trim(),
      avatar: this.workerFormData.avatar.trim(),
      worker_type: this.workerFormData.agentType,
      agent_url: this.workerFormData.agentType === 'default' ? this.workerFormData.agentUrl.trim() : '',
      skills: this.workerFormData.agentType === 'skills'
        ? this.workerFormData.skills.map((id) => {
          const m = this.skillNameMap.get(id);
          return {
            skill_id: id,
            skill_name: m?.skillName || '',
            display_name: m?.displayName || '',
          };
        })
        : [],
      git_repo: this.workerFormData.gitRepo.trim(),
      cli: this.workerFormData.agentType === 'skills' ? (this.workerFormData.cli || null) : null,
      samplePrompt: this.workerFormData.samplePrompt.trim(),
      manual: this.workerFormData.manual.trim(),
      visibility: this.workerFormData.visibility,
      groupName: this.workerFormData.groupName,
    };
    if (this.workerFormData.category) {
      payload.category = this.workerFormData.category;
    }
    if (this.canAssignCreator && this.workerFormData.createdBy != null) {
      payload.createdBy = this.workerFormData.createdBy;
    }
    if (this.workerFormData.visibility === 'private') {
      payload.scopeGroupNames = [...this.scopeGroups];
      payload.scopeUsernames = [...this.scopeUsers];
    } else {
      payload.scopeGroupNames = [];
      payload.scopeUsernames = [];
    }
    const editableBy: DwEditableBy = this.workerEditableByProject ? 'project' : 'specified';
    if (!this.workerEditableByProject && this.editableUsers.length === 0) {
      this.message.warning('请至少指定一名可编辑人员');
      this.workerFormSaving = false;
      this.pendingLeaveForAiEval = false;
      return;
    }
    const editableChanged =
      this.formMode === 'create' ||
      editableBy !== this.editableByOnOpen ||
      JSON.stringify(this.editableUsers) !== JSON.stringify(this.editableUsersOnOpen);
    if (editableChanged) {
      payload.editableBy = editableBy;
      payload.editableUsernames = this.editableUsers.filter((u) => u !== this.editableCreatorUsername);
    }
    if (this.workerAuthManageable) {
      payload.authEnabled = this.workerFormData.authEnabled;
      payload.signingKey = this.workerFormData.authEnabled ? (this.workerFormData.signingKeyId ?? null) : null;
    }
    if (this.evalModuleEnabled) {
      payload.evalConfig = {
        configSnapshot: this.evalCriteria.map(c => ({
          name: c.name,
          weight: c.weight,
          rules: c.rules.filter(r => r.trim() !== ''),
        })),
        langfusePublicKey: this.langfusePublicKey || '',
        langfuseSecretKey: this.langfuseSecretKey || '',
        ...(this.selectedEvalTplId !== null ? { template: this.selectedEvalTplId } : {}),
      };
    }

    const req$ =
      this.formMode === 'create'
        ? this.dwService.createWorker(payload)
        : this.dwService.updateWorker(this.workerFormData.id, payload);

    req$.pipe(takeUntil(this.destroy$)).subscribe({
      next: (saved) => {
        const leaveForAiEval = this.pendingLeaveForAiEval;
        this.pendingLeaveForAiEval = false;
        const authJustTurnedOn = this.workerAuthManageable && this.workerFormData.authEnabled && !this.workerAuthEnabledOnOpen;
        this.message.success(this.buildSaveSuccessMessage());
        // 通知父组件刷新列表
        this.saved.emit();

        // AI 对话生成模板：保存后关闭编辑弹窗，交由父页发 WS 并等 RunStarted 再跳转
        if (leaveForAiEval) {
          const workerName = (this.workerFormData.name || '').trim();
          this.forceCloseWorkerModal();
          this.aiEvalRequested.emit(workerName);
          return;
        }

        if (authJustTurnedOn) {
          this.formMode = 'edit';
          this.workerFormData.id = saved.id;
          this.workerAuthPublicKey = saved.publicKey || null;
          this.workerAuthJwks = saved.jwt || null;
          this.workerAuthEnabledOnOpen = true;
          this.workerJustSavedWithAuth = true;
          this.workerFormSaving = false;
          this.cdr.markForCheck();
        } else {
          this.forceCloseWorkerModal();
        }
      },
      error: (err) => {
        this.pendingLeaveForAiEval = false;
        const errBody = err?.error;
        const msg =
          typeof errBody === 'string'
            ? errBody
            : errBody?.error || errBody?.detail || errBody?.message || err?.message || '操作失败，请重试';
        this.message.error(typeof msg === 'string' ? msg : JSON.stringify(msg));
        this.workerFormSaving = false;
        this.cdr.markForCheck();
      },
    });
  }

  private buildSaveSuccessMessage(): string {
    const base = this.formMode === 'create' ? '数字员工创建成功' : '数字员工更新成功';
    if (!this.workerAuthManageable) return base;
    const authTurnedOn = this.workerFormData.authEnabled && !this.workerAuthEnabledOnOpen;
    const authTurnedOff = !this.workerFormData.authEnabled && this.workerAuthEnabledOnOpen;
    if (authTurnedOn) return `${base}，认证密钥已生成`;
    if (authTurnedOff) return `${base}，已关闭鉴权`;
    return base;
  }

  // ══════════════════════════════
  // 生成使用说明书
  // ══════════════════════════════

  onGenerateManual(): void {
    if (this.generateManualLoading) return;
    const name = this.workerFormData.name.trim();
    if (!name) { this.message.warning('请先填写 ID'); return; }
    if (this.workerFormData.agentType === 'default' && !this.workerFormData.agentUrl.trim()) {
      this.message.warning('请先填写 Agent URL'); return;
    }
    if (this.workerFormData.agentType === 'skills' && !this.workerFormData.skills?.length) {
      this.message.warning('请先选择技能'); return;
    }

    const payload: DwGenerateDocRequest = { name };
    if (this.formMode === 'edit' && this.workerFormData.id) {
      payload.id = this.workerFormData.id;
    }
    const currentDoc = this.workerFormData.manual.trim() || this.workerFormData.description.trim();
    if (currentDoc) payload.currentDoc = currentDoc;
    if (this.workerFormData.agentType === 'default') {
      payload.agentUrl = this.workerFormData.agentUrl.trim();
    }
    if (this.workerFormData.agentType === 'skills') {
      payload.skills = this.workerFormData.skills.map((id) => {
        const m = this.skillNameMap.get(id);
        return { skillId: id, skillName: m?.skillName || '' };
      });
    }
    if (this.formMode === 'create') {
      if (this.workerFormData.groupName) payload.groupName = this.workerFormData.groupName;
      payload.authEnabled = this.workerFormData.authEnabled;
      if (this.workerFormData.authEnabled && this.workerFormData.signingKeyId) {
        payload.signingKey = this.workerFormData.signingKeyId;
      }
    }

    this.generateManualLoading = true;
    this.generateDocSub?.unsubscribe();
    this.generateDocSub = this.dwService
      .generateWorkerDoc(payload)
      .pipe(
        timeout(70000),
        takeUntil(this.destroy$),
        finalize(() => {
          this.generateManualLoading = false;
          this.generateDocSub = undefined;
          this.interruptGenerateModalRef?.close('cancel');
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (res) => {
          if (res?.success && res.doc) {
            this.workerFormData.manual = res.doc;
            this.message.success('说明书已生成，保存后才会写入');
            return;
          }
          this.message.error(res?.message || this.generateDocErrorText(res?.errorCode));
        },
        error: (err) => {
          if (err?.name === 'TimeoutError') {
            this.message.error('说明书生成超时，请稍后重试');
            return;
          }
          if (err?.status === 403) {
            this.message.error('无编辑权限，无法生成说明书');
            return;
          }
          this.message.error(this.extractGenerateDocError(err));
        },
      });
  }

  private generateDocErrorText(code?: string): string {
    switch (code) {
      case 'invalid_params': return '请先填写 ID';
      case 'not_found': return '数字员工不存在';
      case 'name_conflict': return '该 ID 已被占用';
      case 'insufficient_source': return '名称与能力信息不足以生成说明书，请先完善 Agent URL 或技能';
      case 'invalid_output': return '说明书生成结果不符合规范，请重试';
      case 'generate_failed': return '说明书生成失败，请稍后重试';
      default: return '说明书生成失败，请稍后重试';
    }
  }

  private extractGenerateDocError(err: unknown): string {
    const errBody = (err as { error?: unknown })?.error;
    if (typeof errBody === 'string' && errBody.trim()) return errBody;
    if (errBody && typeof errBody === 'object') {
      const body = errBody as { message?: string; detail?: string; error?: string; errorCode?: string; error_code?: string };
      const msg = body.message || body.detail || (typeof body.error === 'string' ? body.error : '');
      if (typeof msg === 'string' && msg.trim()) return msg;
      return this.generateDocErrorText(body.errorCode || body.error_code);
    }
    return '说明书生成失败，请稍后重试';
  }

  // ══════════════════════════════
  // Scope 搜索
  // ══════════════════════════════

  private _resetScopeSearch(): void {
    this.scopeGroupSearch = '';
    this.scopeGroupOptions = [];
    this.showScopeGroupDropdown = false;
    this.scopeUserSearch = '';
    this.scopeUserOptions = [];
    this.showScopeUserDropdown = false;
  }

  private _scrollDropdownItem(dropdownId: string, index: number): void {
    requestAnimationFrame(() => {
      const dropdown = document.querySelector(`[data-dropdown-id="${dropdownId}"]`);
      if (!dropdown) return;
      const items = dropdown.querySelectorAll('.wk-scope-dropdown__item');
      const item = items[index] as HTMLElement;
      if (item) item.scrollIntoView({ block: 'nearest' });
    });
  }

  private _calcDropdownPos(el: HTMLElement, type: 'group' | 'user' | 'editable-user'): void {
    const rect = el.getBoundingClientRect();
    const style: Record<string, string> = {
      position: 'fixed',
      top: `${rect.bottom + 4}px`,
      left: `${rect.left}px`,
      minWidth: `${Math.max(rect.width, 240)}px`,
    };
    if (type === 'group') {
      this.scopeGroupDropdownStyle = style;
    } else if (type === 'editable-user') {
      this.editableUserDropdownStyle = style;
    } else {
      this.scopeUserDropdownStyle = style;
    }
  }

  onScopeGroupInput(value: string): void {
    this.scopeGroupSearch = value;
    this.scopeGroupSearch$.next(value);
  }

  onScopeGroupFocus(event: FocusEvent): void {
    if (this.scopeGroupBlurTimer) { clearTimeout(this.scopeGroupBlurTimer); this.scopeGroupBlurTimer = null; }
    this._calcDropdownPos(event.target as HTMLElement, 'group');
  }

  onScopeGroupBlur(): void {
    this.scopeGroupBlurTimer = setTimeout(() => {
      this.showScopeGroupDropdown = false;
      this.scopeGroupBlurTimer = null;
      this.cdr.markForCheck();
    }, 200);
  }

  onScopeGroupKeydown(event: KeyboardEvent): void {
    const opts = this.scopeGroupOptions;
    if (event.key === 'ArrowDown') {
      event.preventDefault();
      if (!this.showScopeGroupDropdown || !opts.length) return;
      this.scopeGroupActiveIndex = (this.scopeGroupActiveIndex + 1) % opts.length;
      this._scrollDropdownItem('scope-group-dropdown', this.scopeGroupActiveIndex);
      this.cdr.markForCheck();
    } else if (event.key === 'ArrowUp') {
      event.preventDefault();
      if (!this.showScopeGroupDropdown || !opts.length) return;
      this.scopeGroupActiveIndex = (this.scopeGroupActiveIndex - 1 + opts.length) % opts.length;
      this._scrollDropdownItem('scope-group-dropdown', this.scopeGroupActiveIndex);
      this.cdr.markForCheck();
    } else if (event.key === 'Enter') {
      event.preventDefault();
      if (this.showScopeGroupDropdown && this.scopeGroupActiveIndex >= 0 && opts[this.scopeGroupActiveIndex]) {
        this.addScopeGroup(opts[this.scopeGroupActiveIndex].name);
      } else {
        const text = this.scopeGroupSearch.trim();
        const matched = opts.find((g) => g.name === text);
        if (matched) this.addScopeGroup(matched.name);
      }
    } else if (event.key === ' ') {
      const text = this.scopeGroupSearch.trim();
      if (!text) return;
      const matched = opts.find((g) => g.name === text);
      if (matched) { this.addScopeGroup(matched.name); event.preventDefault(); }
    } else if (event.key === 'Escape') {
      this.showScopeGroupDropdown = false;
      this.scopeGroupActiveIndex = -1;
      this.cdr.markForCheck();
    }
  }

  selectScopeGroup(group: ScopeGroupOption): void {
    this.addScopeGroup(group.name);
  }

  private addScopeGroup(name: string): void {
    if (!name || this.scopeGroups.includes(name)) return;
    this.scopeGroups = [...this.scopeGroups, name];
    this.scopeGroupSearch = '';
    this.scopeGroupOptions = [];
    this.showScopeGroupDropdown = false;
    this.scopeGroupActiveIndex = -1;
    this.cdr.markForCheck();
  }

  removeScopeGroup(name: string): void {
    this.scopeGroups = this.scopeGroups.filter((g) => g !== name);
    this.cdr.markForCheck();
  }

  onScopeUserInput(value: string): void {
    this.scopeUserSearch = value;
    this.scopeUserSearch$.next(value);
  }

  onScopeUserFocus(event: FocusEvent): void {
    if (this.scopeUserBlurTimer) { clearTimeout(this.scopeUserBlurTimer); this.scopeUserBlurTimer = null; }
    this._calcDropdownPos(event.target as HTMLElement, 'user');
  }

  onScopeUserBlur(): void {
    this.scopeUserBlurTimer = setTimeout(() => {
      this.showScopeUserDropdown = false;
      this.scopeUserBlurTimer = null;
      this.cdr.markForCheck();
    }, 200);
  }

  onScopeUserKeydown(event: KeyboardEvent): void {
    const opts = this.scopeUserOptions;
    if (event.key === 'ArrowDown') {
      event.preventDefault();
      if (!this.showScopeUserDropdown || !opts.length) return;
      this.scopeUserActiveIndex = (this.scopeUserActiveIndex + 1) % opts.length;
      this._scrollDropdownItem('scope-user-dropdown', this.scopeUserActiveIndex);
      this.cdr.markForCheck();
    } else if (event.key === 'ArrowUp') {
      event.preventDefault();
      if (!this.showScopeUserDropdown || !opts.length) return;
      this.scopeUserActiveIndex = (this.scopeUserActiveIndex - 1 + opts.length) % opts.length;
      this._scrollDropdownItem('scope-user-dropdown', this.scopeUserActiveIndex);
      this.cdr.markForCheck();
    } else if (event.key === 'Enter') {
      event.preventDefault();
      if (this.showScopeUserDropdown && this.scopeUserActiveIndex >= 0 && opts[this.scopeUserActiveIndex]) {
        this.addScopeUser(opts[this.scopeUserActiveIndex].username);
      } else {
        const text = this.scopeUserSearch.trim();
        const matched = opts.find((u) => u.username === text);
        if (matched) this.addScopeUser(matched.username);
      }
    } else if (event.key === ' ') {
      const text = this.scopeUserSearch.trim();
      if (!text) return;
      const matched = opts.find((u) => u.username === text);
      if (matched) { this.addScopeUser(matched.username); event.preventDefault(); }
    } else if (event.key === 'Escape') {
      this.showScopeUserDropdown = false;
      this.scopeUserActiveIndex = -1;
      this.cdr.markForCheck();
    }
  }

  selectScopeUser(user: ScopeUserOption): void {
    this.addScopeUser(user.username, user);
  }

  private addScopeUser(username: string, option?: ScopeUserOption): void {
    if (!username || this.scopeUsers.includes(username)) return;
    if (option) {
      this.scopeUserDisplayMap[username] = option.lastName || option.firstName || username;
    } else if (!this.scopeUserDisplayMap[username]) {
      const found = this.scopeUserOptions.find((u) => u.username === username);
      this.scopeUserDisplayMap[username] = found ? found.lastName || found.firstName || username : username;
    }
    this.scopeUsers = [...this.scopeUsers, username];
    this.scopeUserSearch = '';
    this.scopeUserOptions = [];
    this.showScopeUserDropdown = false;
    this.scopeUserActiveIndex = -1;
    this.cdr.markForCheck();
  }

  removeScopeUser(username: string): void {
    if (username === this.currentUsername) return;
    this.scopeUsers = this.scopeUsers.filter((u) => u !== username);
    this.cdr.markForCheck();
  }

  // ══════════════════════════════
  // Editable user 搜索
  // ══════════════════════════════

  onEditableUserInput(value: string): void {
    this.editableUserSearch = value;
    this.editableUserSearch$.next(value);
  }

  onEditableUserFocus(event: FocusEvent): void {
    if (this.editableUserBlurTimer) { clearTimeout(this.editableUserBlurTimer); this.editableUserBlurTimer = null; }
    this._calcDropdownPos(event.target as HTMLElement, 'editable-user');
  }

  onEditableUserBlur(): void {
    this.editableUserBlurTimer = setTimeout(() => {
      this.showEditableUserDropdown = false;
      this.editableUserBlurTimer = null;
      this.cdr.markForCheck();
    }, 200);
  }

  onEditableUserKeydown(event: KeyboardEvent): void {
    const opts = this.editableUserOptions;
    if (event.key === 'ArrowDown') {
      event.preventDefault();
      if (!this.showEditableUserDropdown || !opts.length) return;
      this.editableUserActiveIndex = (this.editableUserActiveIndex + 1) % opts.length;
      this._scrollDropdownItem('editable-user-dropdown', this.editableUserActiveIndex);
      this.cdr.markForCheck();
    } else if (event.key === 'ArrowUp') {
      event.preventDefault();
      if (!this.showEditableUserDropdown || !opts.length) return;
      this.editableUserActiveIndex = (this.editableUserActiveIndex - 1 + opts.length) % opts.length;
      this._scrollDropdownItem('editable-user-dropdown', this.editableUserActiveIndex);
      this.cdr.markForCheck();
    } else if (event.key === 'Enter') {
      event.preventDefault();
      if (this.showEditableUserDropdown && this.editableUserActiveIndex >= 0 && opts[this.editableUserActiveIndex]) {
        this.addEditableUser(opts[this.editableUserActiveIndex].username);
      } else {
        const text = this.editableUserSearch.trim();
        const matched = opts.find((u) => u.username === text);
        if (matched) this.addEditableUser(matched.username);
      }
    } else if (event.key === ' ') {
      const text = this.editableUserSearch.trim();
      if (!text) return;
      const matched = opts.find((u) => u.username === text);
      if (matched) { this.addEditableUser(matched.username); event.preventDefault(); }
    } else if (event.key === 'Escape') {
      this.showEditableUserDropdown = false;
      this.editableUserActiveIndex = -1;
      this.cdr.markForCheck();
    }
  }

  selectEditableUser(user: ScopeUserOption): void {
    this.addEditableUser(user.username, user);
  }

  private addEditableUser(username: string, option?: ScopeUserOption): void {
    if (!username || this.editableUsers.includes(username)) return;
    if (option) {
      this.editableUserDisplayMap[username] = option.lastName || option.firstName || username;
    } else if (!this.editableUserDisplayMap[username]) {
      this.editableUserDisplayMap[username] = this.resolveUserDisplayName(username);
    }
    this.editableUsers = [...this.editableUsers, username];
    this.editableUserSearch = '';
    this.editableUserOptions = [];
    this.showEditableUserDropdown = false;
    this.editableUserActiveIndex = -1;
    this.cdr.markForCheck();
  }

  removeEditableUser(username: string): void {
    if (username === this.editableCreatorUsername) return;
    this.editableUsers = this.editableUsers.filter((u) => u !== username);
    this.cdr.markForCheck();
  }

  private _resetEditableUserSearch(): void {
    this.editableUserSearch = '';
    this.editableUserOptions = [];
    this.showEditableUserDropdown = false;
    this.editableUserActiveIndex = -1;
  }

  private resolveUserDisplayName(username: string): string {
    const g = this.creatorOptions.find((u) => u.username === username || u.user.username === username);
    if (g) return g.user.lastName || g.user.firstName || username;
    return username;
  }

  // ══════════════════════════════
  // 头像选择器
  // ══════════════════════════════

  openAvatarPicker(): void {
    const current = this.workerFormData.avatar;
    if (current && current.startsWith('assets/defaultHeaderIcons/')) {
      this.avatarPickerTab = 'default';
      this.selectedDefaultAvatar = current;
    } else if (current) {
      this.avatarPickerTab = 'custom';
      this.customAvatarOriginalSrc = current;
      this.customAvatarZoom = 1;
      this.customAvatarOffset = { x: 0, y: 0 };
    } else {
      this.avatarPickerTab = 'default';
      this.selectedDefaultAvatar = '';
      this.customAvatarOriginalSrc = '';
    }
    this.avatarPickerVisible = true;
  }

  closeAvatarPicker(): void {
    this.avatarPickerVisible = false;
  }

  confirmAvatarPicker(): void {
    if (this.avatarPickerTab === 'default') {
      this.workerFormData.avatar = this.selectedDefaultAvatar;
      this.closeAvatarPicker();
      this.cdr.markForCheck();
    } else {
      if (!this.customAvatarOriginalSrc) {
        this.message.warning('请先上传图片');
        return;
      }
      this.exportCroppedAvatar().then((base64) => {
        this.workerFormData.avatar = base64;
        this.closeAvatarPicker();
        this.cdr.markForCheck();
      });
    }
  }

  selectDefaultAvatar(path: string): void {
    this.selectedDefaultAvatar = path;
  }

  onCustomAvatarFileChange(event: Event): void {
    const input = event.target as HTMLInputElement;
    const file = input?.files?.[0];
    if (!file) return;
    if (file.size > 2 * 1024 * 1024) {
      this.message.warning('图片大小不能超过 2MB');
      return;
    }
    this.loadCustomAvatarFile(file);
    input.value = '';
  }

  private loadCustomAvatarFile(file: File): void {
    const reader = new FileReader();
    reader.onload = () => {
      const src = reader.result as string;
      const img = new Image();
      img.onload = () => {
        this.naturalImgWidth = img.naturalWidth;
        this.naturalImgHeight = img.naturalHeight;
        this.customAvatarOriginalSrc = src;
        this.customAvatarZoom = 1;
        this.customAvatarOffset = { x: 0, y: 0 };
        this.cdr.markForCheck();
      };
      img.src = src;
    };
    reader.readAsDataURL(file);
  }

  onCustomAvatarDragOver(event: DragEvent): void {
    event.preventDefault();
    this.customAvatarDragging = true;
  }

  onCustomAvatarDragLeave(): void {
    this.customAvatarDragging = false;
  }

  onCustomAvatarDrop(event: DragEvent): void {
    event.preventDefault();
    this.customAvatarDragging = false;
    const file = event.dataTransfer?.files?.[0];
    if (!file || !file.type.startsWith('image/')) return;
    if (file.size > 2 * 1024 * 1024) {
      this.message.warning('图片大小不能超过 2MB');
      return;
    }
    this.loadCustomAvatarFile(file);
  }

  getCropImgStyle(): Record<string, string> {
    if (!this.naturalImgWidth || !this.naturalImgHeight) return {};
    const circle = 200;
    const baseScale = Math.max(circle / this.naturalImgWidth, circle / this.naturalImgHeight);
    const zoom = this.customAvatarZoom;
    const displayW = this.naturalImgWidth * baseScale * zoom;
    const displayH = this.naturalImgHeight * baseScale * zoom;
    const left = (circle - displayW) / 2 + this.customAvatarOffset.x;
    const top = (circle - displayH) / 2 + this.customAvatarOffset.y;
    return {
      position: 'absolute',
      width: displayW + 'px',
      height: displayH + 'px',
      left: left + 'px',
      top: top + 'px',
      'pointer-events': 'none',
      'user-select': 'none',
    };
  }

  onZoomChange(): void {
    this.clampCropOffset();
    this.cdr.markForCheck();
  }

  increaseZoom(): void {
    this.customAvatarZoom = Math.min(3, Math.round((this.customAvatarZoom + 0.1) * 100) / 100);
    this.clampCropOffset();
    this.cdr.markForCheck();
  }

  decreaseZoom(): void {
    this.customAvatarZoom = Math.max(1, Math.round((this.customAvatarZoom - 0.1) * 100) / 100);
    this.clampCropOffset();
    this.cdr.markForCheck();
  }

  private clampCropOffset(): void {
    if (!this.naturalImgWidth || !this.naturalImgHeight) return;
    const circle = 200;
    const baseScale = Math.max(circle / this.naturalImgWidth, circle / this.naturalImgHeight);
    const zoom = this.customAvatarZoom;
    const displayW = this.naturalImgWidth * baseScale * zoom;
    const displayH = this.naturalImgHeight * baseScale * zoom;
    const maxOffsetX = (displayW - circle) / 2;
    const maxOffsetY = (displayH - circle) / 2;
    this.customAvatarOffset.x = Math.max(-maxOffsetX, Math.min(maxOffsetX, this.customAvatarOffset.x));
    this.customAvatarOffset.y = Math.max(-maxOffsetY, Math.min(maxOffsetY, this.customAvatarOffset.y));
  }

  onCropDragStart(event: MouseEvent): void {
    this.cropDragActive = true;
    this.cropDragging = true;
    this.cropDragStart = { x: event.clientX, y: event.clientY };
    this.cropDragStartOffset = { ...this.customAvatarOffset };
    event.preventDefault();
  }

  onCropDragMove(event: MouseEvent): void {
    if (!this.cropDragActive) return;
    this.customAvatarOffset.x = this.cropDragStartOffset.x + event.clientX - this.cropDragStart.x;
    this.customAvatarOffset.y = this.cropDragStartOffset.y + event.clientY - this.cropDragStart.y;
    this.clampCropOffset();
    this.cdr.markForCheck();
  }

  onCropDragEnd(): void {
    this.cropDragActive = false;
    this.cropDragging = false;
  }

  private exportCroppedAvatar(): Promise<string> {
    return new Promise((resolve) => {
      const size = 200;
      const canvas = document.createElement('canvas');
      canvas.width = size;
      canvas.height = size;
      const ctx = canvas.getContext('2d')!;
      ctx.beginPath();
      ctx.arc(size / 2, size / 2, size / 2, 0, Math.PI * 2);
      ctx.clip();
      const img = new Image();
      img.onload = () => {
        const baseScale = Math.max(size / img.naturalWidth, size / img.naturalHeight);
        const zoom = this.customAvatarZoom;
        const displayW = img.naturalWidth * baseScale * zoom;
        const displayH = img.naturalHeight * baseScale * zoom;
        ctx.drawImage(
          img,
          (size - displayW) / 2 + this.customAvatarOffset.x,
          (size - displayH) / 2 + this.customAvatarOffset.y,
          displayW,
          displayH
        );
        resolve(canvas.toDataURL('image/png'));
      };
      img.src = this.customAvatarOriginalSrc;
    });
  }

  // ══════════════════════════════
  // 评测模块
  // ══════════════════════════════

  private _applyEvalConfig(evalConfig?: DwEvalConfig): void {
    if (!evalConfig) return;
    if (evalConfig.configSnapshot?.length) {
      const total = evalConfig.configSnapshot.reduce((s, i) => s + (i.weight || 0), 0);
      this.evalCriteria = evalConfig.configSnapshot.map(item => ({
        name: item.name,
        weight: item.weight,
        ratio: total > 0 ? (item.weight / total) * 100 : 0,
        rules: item.rules ? [...item.rules] : [],
      }));
      this.evalCriteriaErrors = this.evalCriteria.map(() => '');
    }
    this.langfusePublicKey = evalConfig.langfusePublicKey ?? evalConfig.langfuse?.publicKey ?? '';
    this.langfuseSecretKey = evalConfig.langfuseSecretKey ?? evalConfig.langfuse?.secretKey ?? '';
    this.selectedEvalTplId = evalConfig.template ?? (evalConfig.configSnapshot?.length ? null : (this.platformEvalTemplates[0]?.id ?? null));
    this.syncSelectedEvalTplIsMine();
  }

  loadEvalTemplates(autoSelectId?: number): void {
    this.evalTemplatesLoading = true;
    const digitalWorkerName = (this.workerFormData.name || '').trim();
    this.dwService.getEvalTemplates(digitalWorkerName).pipe(
      takeUntil(this.destroy$),
      finalize(() => { this.evalTemplatesLoading = false; }),
    ).subscribe({
      next: (templates) => {
        const mapped = templates.map(t => {
          // AI 模板简介用接口 name；通用/我的仍用「侧重于…」文案
          if (t.type === 'agent') {
            return { ...t, desc: t.name || '' };
          }
          const names = t.items.slice(0, 3).map(i => i.name);
          const suffix = t.items.length > 3 ? '等方面' : '方面';
          return { ...t, desc: `侧重于评测 Agent 的${names.join('、')}${suffix}` };
        });
        this.platformEvalTemplates = mapped.filter(t => t.type === 'platform');
        // AI 模板一般只有一条，取 type=agent 的结果
        this.agentEvalTemplates = mapped.filter(t => t.type === 'agent');
        this.mineEvalTemplates = mapped.filter(t => t.type === 'mine');
        if (autoSelectId !== undefined) {
          const target = mapped.find(t => t.id === autoSelectId);
          if (target) this.selectEvalTemplate(target);
        } else if (this.selectedEvalTplId != null) {
          const current = mapped.find(t => t.id === this.selectedEvalTplId);
          if (current) this.selectEvalTemplate(current);
          else this.syncSelectedEvalTplIsMine();
        } else if (this.platformEvalTemplates.length > 0) {
          this.selectEvalTemplate(this.platformEvalTemplates[0]);
        } else if (this.agentEvalTemplates.length > 0) {
          this.selectEvalTemplate(this.agentEvalTemplates[0]);
        } else {
          this.syncSelectedEvalTplIsMine();
        }
      },
      error: () => { this.message.error('加载评测模板失败'); },
    });
  }

  selectEvalTemplate(tpl: EvalTemplate): void {
    this.selectedEvalTplId = tpl.id;
    this.selectedEvalTplIsMine = tpl.type === 'mine';
    const total = tpl.items.reduce((sum, item) => sum + (item.weight || 0), 0);
    this.evalCriteria = tpl.items.map(item => ({
      name: item.name,
      weight: item.weight,
      ratio: total > 0 ? (item.weight / total) * 100 : 0,
      rules: [...item.rules],
    }));
    this.evalCriteriaErrors = this.evalCriteria.map(() => '');
    this.expandedCriteriaIndex = null;
  }

  /** 按当前选中 id 同步「是否我的模板」（编辑回填时未必走 selectEvalTemplate） */
  private syncSelectedEvalTplIsMine(): void {
    this.selectedEvalTplIsMine =
      this.selectedEvalTplId != null &&
      this.mineEvalTemplates.some((t) => t.id === this.selectedEvalTplId);
  }

  /** 更新当前选中的「我的模板」：PATCH /evaluate/templates/{id} */
  updateSelectedEvalTemplate(): void {
    if (!this.selectedEvalTplIsMine || this.selectedEvalTplId == null || this.updateEvalTplLoading) return;
    if (this.evalHasWeightError) {
      this.message.warning('请先修正评测标准权重');
      return;
    }
    if (this.evalCriteria.length === 0) {
      this.message.warning('请至少保留一项评测标准');
      return;
    }
    const current = this.mineEvalTemplates.find((t) => t.id === this.selectedEvalTplId);
    const name = (current?.name || '').trim();
    if (!name) {
      this.message.warning('缺少模板名称，无法更新');
      return;
    }
    const id = this.selectedEvalTplId;
    const items = this.evalCriteria.map((c) => ({ name: c.name, weight: c.weight, rules: c.rules }));
    this.updateEvalTplLoading = true;
    this.cdr.markForCheck();
    this.dwService.updateEvalTemplate(id, { name, items }).pipe(
      takeUntil(this.destroy$),
      finalize(() => {
        this.updateEvalTplLoading = false;
        this.cdr.markForCheck();
      }),
    ).subscribe({
      next: () => {
        this.message.success('模板已更新');
        this.loadEvalTemplates(id);
      },
      error: (err) => {
        const msg = err?.error?.name?.[0] || err?.error?.detail || err?.error?.message || '更新失败，请重试';
        this.message.error(typeof msg === 'string' ? msg : '更新失败，请重试');
      },
    });
  }

  /** 删除「我的模板」：二次确认后调 DELETE /evaluate/templates/{id} */
  onDeleteMineEvalTemplate(tpl: EvalTemplate, event: Event): void {
    event.stopPropagation();
    if (this.deleteMineEvalTplConfirmRef) return;
    this.pendingDeleteMineEvalTpl = tpl;
    this.pendingDeleteMineEvalTplName = tpl.name || '该模板';
    this.deleteMineEvalTplConfirmRef = this.modal.create({
      nzContent: this.deleteMineEvalTplConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.deleteMineEvalTplConfirmRef.afterClose.pipe(take(1), takeUntil(this.destroy$)).subscribe((result) => {
      this.deleteMineEvalTplConfirmRef = null;
      const target = this.pendingDeleteMineEvalTpl;
      this.pendingDeleteMineEvalTpl = null;
      this.pendingDeleteMineEvalTplName = '';
      if (result !== 'confirm' || !target) return;
      this.submitDeleteMineEvalTemplate(target);
    });
  }

  private submitDeleteMineEvalTemplate(tpl: EvalTemplate): void {
    const digitalWorkerName = (this.workerFormData.name || '').trim();
    if (!digitalWorkerName) {
      this.message.warning('缺少数字员工 name，无法删除模板');
      return;
    }
    const deletedId = tpl.id;
    this.dwService.deleteEvalTemplate(deletedId, digitalWorkerName).pipe(
      takeUntil(this.destroy$),
    ).subscribe({
      next: () => {
        this.message.success('模板已删除');
        const wasSelected = this.selectedEvalTplId === deletedId;
        // 若删的是当前选中，回退到通用/AI 模板；都没有则清空标准
        const reselectId = wasSelected
          ? (this.platformEvalTemplates[0]?.id ?? this.agentEvalTemplates[0]?.id)
          : undefined;
        if (wasSelected) {
          this.selectedEvalTplId = null;
          this.selectedEvalTplIsMine = false;
          if (reselectId === undefined) {
            this.evalCriteria = [];
            this.evalCriteriaErrors = [];
            this.expandedCriteriaIndex = null;
          }
        }
        this.loadEvalTemplates(reselectId);
      },
      error: (err) => {
        const msg = err?.error?.detail || err?.error?.message || '删除失败，请重试';
        this.message.error(typeof msg === 'string' ? msg : '删除失败，请重试');
      },
    });
  }

  toggleCriteriaRules(index: number): void {
    this.expandedCriteriaIndex = this.expandedCriteriaIndex === index ? null : index;
  }

  addEvalCriteriaRule(criteriaIndex: number): void {
    this.evalCriteria[criteriaIndex].rules = [...this.evalCriteria[criteriaIndex].rules, ''];
  }

  removeEvalCriteriaRule(criteriaIndex: number, ruleIndex: number): void {
    this.evalCriteria[criteriaIndex].rules = this.evalCriteria[criteriaIndex].rules.filter((_, i) => i !== ruleIndex);
  }

  onEvalWeightChange(): void {
    this.evalCriteriaErrors = this.evalCriteria.map(item => {
      const v = item.weight;
      if (v === null || v === undefined || isNaN(v)) return '请填写权重';
      if (v <= 0) return '权重须大于 0';
      if (Math.round(v * 10) / 10 !== v) return '最多支持 1 位小数';
      return '';
    });
    const total = this.evalWeightTotal;
    if (total > 0) {
      this.evalCriteria.forEach(item => {
        item.ratio = (item.weight / total) * 100;
      });
    }
  }

  addEvalCriteria(): void {
    this.evalCriteria = [...this.evalCriteria, { name: '', weight: 0, ratio: 0, rules: [] }];
    this.onEvalWeightChange();
  }

  removeEvalCriteria(index: number): void {
    this.evalCriteria = this.evalCriteria.filter((_, i) => i !== index);
    this.evalCriteriaErrors = this.evalCriteriaErrors.filter((_, i) => i !== index);
    this.onEvalWeightChange();
  }

  saveAsNewEvalTemplate(): void {
    this.newEvalTplName = '';
    this.saveEvalTplModalRef = this.modal.create({
      nzContent: this.saveEvalTplModalTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
  }

  closeSaveEvalTplModal(): void {
    this.saveEvalTplModalRef?.close();
    this.saveEvalTplModalRef = null;
  }

  submitSaveEvalTemplate(): void {
    const name = this.newEvalTplName.trim();
    if (!name) { this.message.warning('请输入模板名称'); return; }
    this.saveEvalTplLoading = true;
    const items = this.evalCriteria.map(c => ({ name: c.name, weight: c.weight, rules: c.rules }));
    this.dwService.createEvalTemplate({ name, items }).pipe(
      takeUntil(this.destroy$),
      finalize(() => { this.saveEvalTplLoading = false; }),
    ).subscribe({
      next: (created) => {
        this.message.success('模板已保存');
        this.closeSaveEvalTplModal();
        this.loadEvalTemplates(created.id);
      },
      error: (err) => {
        const msg = err?.error?.name?.[0] || err?.error?.detail || '保存失败，请重试';
        this.message.error(msg);
      },
    });
  }

  generateEvalTemplateByAI(): void {
    if (!this.evalModuleEnabled) return;
    if (this.workerFormSaving || this.aiEvalLeaveConfirmRef) return;
    this.aiEvalLeaveConfirmRef = this.modal.create({
      nzContent: this.aiEvalLeaveConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.aiEvalLeaveConfirmRef.afterClose.pipe(take(1), takeUntil(this.destroy$)).subscribe((result) => {
      this.aiEvalLeaveConfirmRef = null;
      if (result !== 'confirm') return;

      const groupName = (this.userRole.getSelectTeam() || '').trim();
      if (!groupName) {
        this.message.warning('请先选择项目组');
        return;
      }

      // 先确保评测 skill（digital-worker-eval-metrics）已启用为手动调用，再创建/保存并关闭弹窗
      this.workerFormSaving = true;
      this.cdr.markForCheck();
      this.chatMountState.ensureEvalRuleSkillEnabled(groupName).pipe(take(1), takeUntil(this.destroy$)).subscribe((ok) => {
        if (!ok) {
          this.workerFormSaving = false;
          this.cdr.markForCheck();
          this.message.error('评测技能启用失败，请稍后重试');
          return;
        }
        this.pendingLeaveForAiEval = true;
        // 交由 saveWorker 自行接管 loading；校验失败时不应残留 saving 状态
        this.workerFormSaving = false;
        this.saveWorker();
      });
    });
  }
}
