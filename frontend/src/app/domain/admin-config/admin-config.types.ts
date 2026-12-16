/**
 * 管理员自助配置（人员管理 / 二级部门管理）类型契约。
 *
 * 字段为前端先行制定，待后端接口就绪后以后端字段为准重新对照。
 * 命名遵循前端 camelCase；HttpClientService 会自动做 snake_case ↔ camelCase 转换。
 */

/** 管理员类型：L1=一级管理员，L2=二级部门管理员 */
export type AdminType = 'L1' | 'L2';

/** 角色筛选值：all=全部，L1=一级部门管理员，number=指定二级部门 id */
export type RoleFilter = 'all' | 'L1' | number;

/** 二级部门（基础信息，用于下拉、筛选） */
export interface Department {
  id: number;
  name: string;
}

/** 二级部门管理列表行（含关联统计，用于删除校验展示） */
export interface DepartmentRow extends Department {
  /** 该部门的管理员人数 */
  adminCount: number;
  /** 该部门关联的项目数（任务 + 项目组） */
  projectCount: number;
  /** 当前管理员中文名列表 */
  adminNames: string[];
  /** 关联项目名称列表（用于悬浮 tooltip 展示） */
  projectNames: string[];
}

/** 单条管理员角色 */
export interface AdminRole {
  type: AdminType;
  /** type === 'L2' 时有值 */
  departmentId?: number;
  /** type === 'L2' 时有值，冗余部门名便于直接渲染标签 */
  departmentName?: string;
}

/** 人员管理列表行 */
export interface AdminUserRow {
  id: number;
  /** 中文名 */
  name: string;
  /** 用户账号 */
  account: string;
  /** 用户邮箱 */
  email: string;
  /** 角色列表，可同时担任多个部门管理员；空数组表示普通成员 */
  roles: AdminRole[];
  /** 加入时间 */
  joinedAt: string;
  /** 最后登录时间，从未登录为 null */
  lastLoginAt: string | null;
}

/** 人员列表查询入参 */
export interface AdminUserQuery {
  /** 姓名或账号模糊搜索 */
  keyword?: string;
  /** 是否仅看管理员 */
  onlyAdmin?: boolean;
  /** 角色筛选 */
  role?: RoleFilter;
  /**
   * 二级管理员视角：仅返回本部门用户。
   * 一级管理员视角不传此字段（查看全部）。
   */
  departmentId?: number;
  /**
   * 部门筛选时传部门名称字符串（后端 department 参数）。
   * 由调用方通过 departmentId 查 departments 列表后传入。
   */
  departmentName?: string;
  page?: number;
  pageSize?: number;
}

/** 通用分页结果 */
export interface PageResult<T> {
  count: number;
  results: T[];
}

/** 新增管理员入参 */
export interface AddAdminPayload {
  /** 用户邮箱（必填，唯一字段；域名白名单由配置注入，见 `isEmailDomainAllowed`） */
  email: string;
  type: AdminType;
  /** type === 'L2' 时必填 */
  departmentId?: number;
  /** type === 'L2' 时必填，后端 set_permission 需要部门名称字符串 */
  departmentName?: string;
}

/** 移除管理员角色入参（仅移除角色，不删除账号） */
export interface RemoveAdminRolePayload {
  userId: number;
  /** 用户邮箱，后端 set_permission 以邮箱为唯一标识 */
  email: string;
  type: AdminType;
  /** type === 'L2' 时必填 */
  departmentId?: number;
  /** type === 'L2' 时必填，后端 set_permission 需要部门名称字符串 */
  departmentName?: string;
}

/** 部门删除校验结果 */
export interface DeleteDeptResult {
  /** 是否允许删除 */
  ok: boolean;
  /** ok === false 时的拦截原因（如「请先移除该部门的所有管理员」） */
  reason?: string;
}

/**
 * 邮箱基本格式（只校验结构，不限制域名）。
 * 域名白名单由调用方注入（见 `isEmailDomainAllowed`），domain 层不感知具体域名。
 */
export const EMAIL_FORMAT_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

/**
 * 归一化邮箱域名白名单：`trim` / 转小写 / 补 `@` 前缀 / 去空 / 去重。
 * 入参可为 `'corp.example.com'` 或 `'@corp.example.com'` 两种写法。
 */
export function normalizeEmailDomains(allowedDomains: readonly string[] | null | undefined): string[] {
  const result: string[] = [];
  (allowedDomains ?? []).forEach((raw) => {
    const value = String(raw ?? '').trim().toLowerCase();
    if (!value) {
      return;
    }
    const domain = value.startsWith('@') ? value : `@${value}`;
    if (!result.includes(domain)) {
      result.push(domain);
    }
  });
  return result;
}

/**
 * 按域名白名单校验邮箱。
 *
 * - 白名单为空 = 不限制域名（仍校验基本邮箱格式）
 * - 域名比较不区分大小写，且为精确域名匹配（`@corp.example.com` 不会放过 `x@evil-corp.example.com`）
 * - 用 `endsWith('@domain')` 做后缀判断，不构造动态正则，避免域名转义问题
 */
export function isEmailDomainAllowed(
  email: string,
  allowedDomains: readonly string[] | null | undefined
): boolean {
  const value = String(email ?? '').trim().toLowerCase();
  if (!EMAIL_FORMAT_RE.test(value)) {
    return false;
  }
  const domains = normalizeEmailDomains(allowedDomains);
  if (domains.length === 0) {
    return true;
  }
  return domains.some((domain) => value.endsWith(domain));
}

// ─── 后端原始响应类型（HttpClientService 自动 camelCase 转换后） ──────────────

/** 后端用户列表响应单条（/api/user-manage） */
export interface ApiUserItem {
  id: number;
  username: string;
  /** 自动 camelCase from first_name */
  firstName: string;
  /** 自动 camelCase from last_name */
  lastName: string;
  email: string;
  permissions: string[];
  /** 自动 camelCase from date_joined */
  dateJoined: string | null;
  /** 自动 camelCase from last_login */
  lastLogin: string | null;
}

/** 后端部门响应单条（/api/department） */
export interface ApiDepartment {
  id: number;
  /** 部门名称（后端字段名为 department，非 name） */
  department: string;
  /** 总监姓名 */
  name: string;
  /** 总监邮箱 */
  email: string;
  admins: Array<{ username: string; email: string }>;
  /** 关联分组列表 */
  groups: string[];
}
