import { Injectable } from '@angular/core';
import { firstValueFrom } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

/**
 * 上传凭证接口。
 * HttpClient 会把 snake_case 转成 camelCase（storage_type → storageType）。
 */
export interface FileTokenResponse {
	storageType?: string;
	method?: string;
	url: string;
	/** s3：上传成功后对外使用的预签名 GET 地址 */
	downloadUrl?: string;
	key?: string;
	contentType?: string;
}

export interface FileUploadDebugResponse {
	tokenResponse: FileTokenResponse;
	uploadUrl: string;
	status: number;
	rawBody: string | null;
	parsedBody?: unknown;
	uploadBody?: FileUploadBody;
}

export interface FileUploadBody {
	url: string;
	mime?: string;
	fsize?: number;
}

@Injectable({
	providedIn: 'root'
})
export class FileUploadService {
	constructor(private http: HttpClientService) {}

	private get tokenEndpoint(): string {
		return `${environment.serverHost}/api/file-token`;
	}

	/**
	 * 上传文件（S3 预签名直传）
	 */
	async uploadFile(
		file: File,
		onProgress?: (percent: number) => void
	): Promise<FileUploadDebugResponse> {
		// Step 1：获取上传凭证
		// get() 会把 contentType 转成 query content_type
		const tokenResponse = await firstValueFrom(
			this.http.get(this.tokenEndpoint, {
				filename: file.name || 'file',
				contentType: this.resolveContentType(file),
			})
		) as FileTokenResponse;

		if (!tokenResponse?.url) {
			throw new Error('file token response is missing url');
		}

		const storageType = (tokenResponse.storageType || 's3').trim().toLowerCase();
		if (storageType !== 's3') {
			throw new Error(`unsupported storage_type: ${tokenResponse.storageType}`);
		}

		// Step 2：PUT 预签名 URL
		return this.uploadToS3(file, tokenResponse, onProgress);
	}

	/**
	 * s3：PUT 预签名 URL，不附加鉴权头。成功后文件地址用 download_url。
	 */
	private async uploadToS3(
		file: File,
		creds: FileTokenResponse,
		onProgress?: (percent: number) => void
	): Promise<FileUploadDebugResponse> {
		const downloadUrl = (creds.downloadUrl || '').trim();
		if (!downloadUrl) {
			throw new Error('s3 upload credential is missing download_url');
		}
		const method = (creds.method || 'PUT').trim().toUpperCase() || 'PUT';
		const contentType = (creds.contentType || '').trim() || file.type || 'application/octet-stream';
		const result = await this.putPresigned(file, creds.url, method, contentType, onProgress);
		const uploadBody: FileUploadBody = {
			url: downloadUrl,
			mime: contentType,
			fsize: file.size,
		};
		return {
			tokenResponse: creds,
			uploadUrl: creds.url,
			status: result.status,
			rawBody: result.body,
			parsedBody: this.tryParseJson(result.body),
			uploadBody,
		};
	}

	private putPresigned(
		file: File,
		url: string,
		method: string,
		contentType: string,
		onProgress?: (percent: number) => void
	): Promise<{ status: number; body: string | null }> {
		return new Promise((resolve, reject) => {
			const xhr = new XMLHttpRequest();
			xhr.open(method, url);
			xhr.setRequestHeader('Content-Type', contentType);
			xhr.upload.onprogress = (event) => {
				if (!event.lengthComputable || event.total <= 0) return;
				onProgress?.(Math.min(99, Math.round((event.loaded / event.total) * 100)));
			};
			xhr.onload = () => {
				const body = xhr.responseText || null;
				if (xhr.status >= 200 && xhr.status < 300) {
					resolve({ status: xhr.status, body });
					return;
				}
				reject(new Error(`S3 upload failed: HTTP ${xhr.status} ${body || ''}`));
			};
			xhr.onerror = () => reject(new Error('S3 upload failed: network error'));
			xhr.send(file);
		});
	}

	private tryParseJson(body: string | null): unknown | undefined {
		if (!body) return undefined;
		const trimmed = body.trim();
		if (!trimmed) return undefined;
		try {
			return JSON.parse(trimmed);
		} catch {
			return undefined;
		}
	}

	private resolveContentType(file: File): string {
		const name = (file.name || '').toLowerCase();
		if (name.endsWith('.pdf')) return 'application/pdf';
		//if (name.endsWith('.xlsx')) return 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';
		if (name.endsWith('.xlsx')) return 'application/octet-stream';
		if (name.endsWith('.xlsm')) return 'application/vnd.ms-excel.sheet.macroenabled.12';
		if (name.endsWith('.xls')) return 'application/vnd.ms-excel';
		if (name.endsWith('.pptx')) return 'application/vnd.openxmlformats-officedocument.presentationml.presentation';
		if (name.endsWith('.ppt')) return 'application/vnd.ms-powerpoint';
		if (name.endsWith('.docx')) return 'application/vnd.openxmlformats-officedocument.wordprocessingml.document';
		if (name.endsWith('.doc')) return 'application/msword';
		if (name.endsWith('.txt')) return 'text/plain';
		if (name.endsWith('.json')) return 'application/json';
		if (name.endsWith('.zip')) return 'application/zip';
		const type = (file.type || '').trim();
		return type || 'application/octet-stream';
	}

}
