import { HttpClient, HttpErrorResponse, HttpHeaders, HttpParams } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { UtilsService } from './utils.service';
import * as _ from 'lodash';
import { Observable } from 'rxjs';
import { catchError, map } from 'rxjs/operators';
import { QA_TOKEN_GLOBAL_KEY } from '@domain/plugin';
import { getAuthToken, isAbsoluteServerHost } from '@config/app.config.helpers';
import { GlobalStateService } from './globalState.service';

@Injectable({
  providedIn: 'root'
})
export class HttpClientService {

  constructor(
    private http: HttpClient,
    private utils: UtilsService,
    private globalState: GlobalStateService,
  ) {
  }

  transKeys(data, format) {
    if (_.isArray(data)) {
      _.each(data, d => {
        this.transKeys(d, format);
      });
    } else if (_.isObject(data)) {
      _.forIn(data, (value, key) => {
        this.transKeys(value, format);
        const newKey = this.transFormat(key, format);
        if (newKey !== key) {
          data[newKey] = value;
          delete data[key];
        }
      });
    }
    return data;
  }

  transFormat(value: string, format: string) {
    if (format === 'camelCase') {
      return _.camelCase(value);
    } else if (format === 'snakeCase') {
      return _.snakeCase(value);
    } else {
      return value;
    }
  }

  parseParams(queryParams: object) {
    let params: HttpParams = new HttpParams({});
    _.forIn(queryParams, (value, key) => {
      params = params.set(key.toString(), value);
    });
    return params;
  }

  createOptions(params?: object, headerParams?: object): any {
    let headers = new HttpHeaders({});

    let token = getAuthToken();
    if (!token) {
      // 作为插件嵌入时：使用 host.ready 下发的平台用户 Token
      token = this.globalState.getValue<string>(QA_TOKEN_GLOBAL_KEY) ?? '';
    }
    if (!!token) {
      headers = headers.set('Authorization', `Token ${token}`);
    }
    if (!!headerParams) {
      _.forEach(headerParams, (k, v) => {
        headers = headers.set(v, k);
      });
    }
    const options: any = {
      headers,
      withCredentials: isAbsoluteServerHost(),
    };

    if (!!params) {
      options.params = this.parseParams(params);
    }

    return options;
  }
  getBlob(url: string, params?: any): Observable<Blob> {
    const transParams = this.utils.transKeys(params, 'snakeCase');
    const options: any = { ...this.createOptions(transParams), responseType: 'blob' };
    return this.http.get(url, options).pipe(catchError(this.basicCatchError));
  }

  public get(url: string, params?: any, headerParams?: any): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    return this.http.get(url, this.createOptions(transParams, headerParams)).pipe(
      map(res => this.transKeys(res, 'camelCase')),
      catchError(this.basicCatchError)
    );
  }

  public getRaw(url: string, params?: any, headerParams?: any): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    return this.http.get(url, this.createOptions(transParams, headerParams)).pipe(
      catchError(this.basicCatchError)
    );
  }

  public postRaw(
    url: string,
    data: any,
    params?: any,
    headerParams?: any,
    extraOptions?: {
      observe?: 'body' | 'response' | 'events';
      responseType?: 'json' | 'text' | 'blob';
      skipTransformData?: boolean;
      reportProgress?: boolean;
    }
  ): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    const payload = extraOptions?.skipTransformData ? data : this.transKeys(data, 'snakeCase');
    const options: any = {
      ...this.createOptions(transParams, headerParams),
      observe: extraOptions?.observe ?? 'body',
      responseType: extraOptions?.responseType ?? 'json'
    };
    if (extraOptions?.observe === 'events') {
      options.reportProgress = extraOptions.reportProgress !== false;
    }

    return this.http.post(url, payload, options).pipe(
      catchError(this.basicCatchError)
    );
  }

  post(url: string, data: any, params?: any): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    const transData = this.transKeys(data, 'snakeCase');
    return this.http.post(url, transData, this.createOptions(transParams)).pipe(
      map(res => this.transKeys(res, 'camelCase')),
      catchError(this.basicCatchError)
    );
  }

  put(url: string, data: any, params?: any): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    const transData = this.transKeys(data, 'snakeCase');
    return this.http.put(url, transData, this.createOptions(transParams)).pipe(
      map(res => this.transKeys(res, 'camelCase')),
      catchError(this.basicCatchError)
    );
  }

  putRaw(url: string, data: any, params?: any): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    return this.http.put(url, data, this.createOptions(transParams)).pipe(
      catchError(this.basicCatchError)
    );
  }

  patch(url: string, data: any, params?: any): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    const transData = this.transKeys(data, 'snakeCase');
    return this.http.patch(url, transData, this.createOptions(transParams)).pipe(
      map(res => this.transKeys(res, 'camelCase')),
      catchError(this.basicCatchError)
    );
  }

  delete(url: string, params?: any): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    return this.http.delete(url, this.createOptions(transParams)).pipe(
      map(res => this.transKeys(res, 'camelCase')),
      catchError(this.basicCatchError)
    );
  }

  /** DELETE 携带 body（部分后端接口要求 DELETE 在 body 传参） */
  deleteWithBody(url: string, body?: any, params?: any): Observable<any> {
    const transParams = this.transKeys(params, 'snakeCase');
    const transBody = this.transKeys(body, 'snakeCase');
    const options: any = { ...this.createOptions(transParams), body: transBody };
    return this.http.delete(url, options).pipe(
      map(res => this.transKeys(res, 'camelCase')),
      catchError(this.basicCatchError)
    );
  }

  /**
   * 错误捕获函数
   * @param {HttpErrorResponse} err - http请求的报错
   * @returns {Observable<any>} - 返回的Observable对象
   */
  basicCatchError(err: HttpErrorResponse): Observable<any> {
    // 隐藏404，403以及500报错，并返回一个undefined的数据
    // 其余错误抛出
    // if (err.status === 404 || err.status === 403 || err.status === 500) {
    //   return of(undefined);
    // } else {
    //   throw err;
    // }
    throw err;
  }
}
