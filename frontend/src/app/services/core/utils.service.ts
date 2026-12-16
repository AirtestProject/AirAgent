import { Injectable } from '@angular/core';
import * as _ from 'lodash';

@Injectable({
  providedIn: 'root'
})
export class UtilsService {

  constructor() { }

  checkType(obj: any): string {
    const objType = Object.prototype.toString.call(obj);
    return objType.match(/\[object (.*?)\]/)[1].toLowerCase();
  }

  transKeys(data, format) {
    if (this.checkType(data) === 'array') {
      data.forEach((d) => {
        this.transKeys(d, format);
      });
    } else if (this.checkType(data) === 'object') {
      Object.entries(data).forEach(([key, value]) => {
        this.transKeys(value, format);
        const newKey = this.transFormat(key, format); // 转换key的格式
        if (newKey !== key) {
          data[newKey] = value;
          Reflect.deleteProperty(data, key);
        }
      });
    }
    return data;
  }

  transFormat(value: string, format: string) {
    const emailPattern = /^[a-zA-Z0-9._-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,4}$/;
    const datePattern = /^\d{4}-\d{2}-\d{2}$/;
    const chinesePattern = /[\u4e00-\u9fa5]/;
    const pathLikePattern = /[/\\]|\.[a-z0-9]+$/i;
    if (emailPattern.test(value) || datePattern.test(value) || chinesePattern.test(value) || pathLikePattern.test(value)) {
      return value;
    }
    if (format === 'camelCase') {
      return _.camelCase(value);
    } else if (format === 'snakeCase') {
      return _.snakeCase(value);
    } else {
      return value;
    }
  }

  // 复制文本
  async copyText(text: string): Promise<boolean> {
    // 优先使用现代 Clipboard API
    if (navigator.clipboard && window.isSecureContext) {
      try {
        await navigator.clipboard.writeText(text);
        return true;
      } catch (err) {
        console.error('复制失败:', err);
        return false;
      }
    } else {
      // 降级方案：使用传统方法
      try {
        const textarea = document.createElement('textarea');
        textarea.value = text;
        
        // 设置样式使其不可见但仍可操作
        textarea.style.position = 'fixed';
        textarea.style.top = '0';
        textarea.style.left = '0';
        textarea.style.width = '2em';
        textarea.style.height = '2em';
        textarea.style.padding = '0';
        textarea.style.border = 'none';
        textarea.style.outline = 'none';
        textarea.style.boxShadow = 'none';
        textarea.style.background = 'transparent';
        textarea.style.opacity = '0';
        
        document.body.appendChild(textarea);
        
        // 聚焦并选中
        textarea.focus();
        textarea.select();
        
        // iOS 兼容
        textarea.setSelectionRange(0, textarea.value.length);
        
        // 执行复制
        const successful = document.execCommand('copy');
        document.body.removeChild(textarea);
        
        return successful;
      } catch (err) {
        console.error('复制失败:', err);
        return false;
      }
    }
  }

  // base64 转 Blob
  base64ToBlob(base64) {
    let arr = base64.split(','), mime = arr[0].match(/:(.*?);/)[1],
      bstr = atob(arr[1]), n = bstr.length, u8arr = new Uint8Array(n);
    while (n--) {
      u8arr[n] = bstr.charCodeAt(n);
    }
    return new Blob([u8arr], { type: mime });
  }
}
