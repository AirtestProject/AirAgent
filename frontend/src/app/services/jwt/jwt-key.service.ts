import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';

/** JWKS 标准结构 */
export interface JwtJwks {
  keys: Array<{
    kty: string;
    use: string;
    alg: string;
    kid: string;
    n: string;
    e: string;
  }>;
}

/** 密钥绑定的数字员工摘要 */
export interface JwtLinkedWorker {
  id: number;
  name: string;
  displayName: string;
}

/** 密钥对象（列表/单条同构） */
export interface JwtKey {
  id: number;
  kid: string;
  name: string;
  isActive: boolean;
  publicKeyPem: string;
  jwks: JwtJwks;
  createdAt: string;
  linkedWorkers?: JwtLinkedWorker[];
}

/** DELETE 400 时被绑定的数字员工 */
export interface JwtBoundWorker {
  id: number;
  name: string;
  displayName: string;
}

/** DELETE 400 错误体 */
export interface JwtDeleteBoundError {
  error: string;
  boundWorkers: JwtBoundWorker[];
}

const BASE_URL = `${environment.serverHost}/agent/jwt/keys`;

@Injectable({ providedIn: 'root' })
export class JwtKeyService {
  constructor(private http: HttpClientService) {}

  /** 列表查询，只返回自己创建的 key */
  list(): Observable<JwtKey[]> {
    return this.http.get(BASE_URL) as Observable<JwtKey[]>;
  }

  /** 创建密钥（后端自动生成 RS256 密钥对，新密钥 is_active=true） */
  create(name: string): Observable<JwtKey> {
    return this.http.post(BASE_URL, { name }) as Observable<JwtKey>;
  }

  /** 获取单条 */
  get(id: number): Observable<JwtKey> {
    return this.http.get(`${BASE_URL}/${id}`) as Observable<JwtKey>;
  }

  /** 部分更新（PATCH：不改 name 或传同名不触发重复校验） */
  rename(id: number, name: string): Observable<JwtKey> {
    return this.http.patch(`${BASE_URL}/${id}`, { name }) as Observable<JwtKey>;
  }

  /** 删除（204 成功；400 = 被数字员工绑定，body 含 bound_workers） */
  delete(id: number): Observable<void> {
    return this.http.delete(`${BASE_URL}/${id}`) as Observable<void>;
  }

  /** 一键解绑所有关联数字员工 */
  unbindWorkers(id: number): Observable<void> {
    return this.http.post(`${BASE_URL}/${id}/unbind-workers`, {}) as Observable<void>;
  }
}
