from typing import Optional, Dict, Any, Union
from rest_framework.response import Response
from django.http import HttpResponse, StreamingHttpResponse, HttpRequest
import requests
from api.utils.common import get_auth_access_token
import logging
import json

logger = logging.getLogger(__name__)


def get_access_token_from_request(request) -> str:
    """
    从请求中获取 ACCESS_TOKEN
    
    Args:
        request: Django request 对象
        
    Returns:
        str: access_token
    """
    access_token = None
    try:
        # 获取原始 Django HttpRequest 对象（如果是 DRF request）
        django_request = request._request if hasattr(request, '_request') else request
        access_token = django_request.COOKIES.get('ACCESS_TOKEN')
        auth_user = django_request.user.username
    except (AttributeError, KeyError):
        pass
    
    # 如果 cookies 中没有，使用函数获取
    if not access_token:
        auth_user, access_token = get_auth_access_token()    
    return auth_user, access_token


def _to_latin1_header_value(value: str) -> str:
    """requests 用 latin-1 编码请求头，中文直接传会抛 UnicodeEncodeError。

    知识库侧按 UTF-8 解码头值（实测：非 UTF-8 字节会返回 500
    "'utf-8' codec can't decode byte ..."），所以这里把非 ASCII 值转成
    UTF-8 字节序列的 latin-1 视图，使实际发出的是 UTF-8 字节。
    """
    if not isinstance(value, str):
        return value
    try:
        value.encode('latin-1')
        return value
    except UnicodeEncodeError:
        return value.encode('utf-8').decode('latin-1')


def _build_headers(
    auth_user: str,
    access_token: str, 
    headers: Optional[Dict[str, str]] = None,
    request: Optional[HttpRequest] = None,
    project: Optional[str] = None
) -> Dict[str, str]:
    """
    构建请求头
    
    Args:
        access_token: 访问令牌
        headers: 额外的请求头
        request: Django request 对象，用于获取用户信息
        project: 项目名称，如果提供则添加 x-auth-project 头
        
    Returns:
        Dict[str, str]: 完整的请求头字典
    """
    default_headers = {
        "Content-Type": "application/json",
        "X-Access-Token": access_token
    }
    
    # 自动添加 x-auth-user（如果提供了 request 对象）
    # if request and hasattr(request, 'user') and request.user.is_authenticated:
    default_headers['x-auth-user'] = auth_user
    
    # 自动添加 x-auth-project（如果提供了 project 参数）
    if project:
        default_headers['x-auth-project'] = project
    
    # 合并额外的请求头（优先级最高，可以覆盖自动添加的头）
    if headers:
        default_headers.update(headers)
    
    return {k: _to_latin1_header_value(v) for k, v in default_headers.items()}


def _build_request_kwargs(
    method: str,
    url: str,
    headers: Dict[str, str],
    timeout: int,
    params: Optional[Dict[str, Any]] = None,
    json_data: Optional[Dict[str, Any]] = None,
    stream: bool = False
) -> Dict[str, Any]:
    """
    构建请求参数字典
    
    Args:
        method: HTTP方法
        url: 目标URL
        headers: 请求头
        timeout: 超时时间
        params: URL查询参数
        json_data: JSON请求体
        stream: 是否启用流式传输
        
    Returns:
        Dict[str, Any]: 请求参数字典
    """
    request_kwargs = {
        'method': method.upper(),
        'url': url,
        'headers': headers,
        'timeout': timeout,
    }
 
    request_kwargs['stream'] = stream
    if params:
        request_kwargs['params'] = params
    if json_data:
        request_kwargs['json'] = json_data
    return request_kwargs


def _create_error_response(error_message: str, status_code: int, details: Optional[str] = None) -> Response:
    """
    创建错误响应
    
    Args:
        error_message: 错误消息
        status_code: HTTP状态码
        details: 错误详情
        
    Returns:
        Response: DRF响应对象
    """
    error_data = {
        'status': 'error',
        'error': error_message
    }
    if details:
        error_data['details'] = details
    return Response(error_data, status=status_code)


def _create_error_sse_data(error_message: str, details: Optional[str] = None) -> str:
    """
    创建SSE格式的错误数据
    
    Args:
        error_message: 错误消息
        details: 错误详情
        
    Returns:
        str: SSE格式的错误数据
    """
    error_data = {
        'status': 'error',
        'error': error_message
    }
    if details:
        error_data['details'] = details
    return f"data: {json.dumps(error_data)}\n\n"

def proxy_api_request(
    request: HttpRequest,
    url: str,
    method: str = 'GET',
    params: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    json_data: Optional[Dict[str, Any]] = None,
    timeout: int = 30,
    error_message: str = "API请求失败",
    is_file_download: bool = False,
    project: Optional[str] = None,
    force_config_token: bool = False
) -> Union[Response, HttpResponse]:
    """
    统一的API代理请求函数
    
    Args:
        request: Django request 对象，用于读取 cookies
        url: 目标API地址
        method: HTTP方法，默认GET
        params: URL查询参数
        headers: 请求头
        json_data: JSON请求体数据（用于POST/PUT等请求）
        timeout: 超时时间（秒），默认30
        error_message: 错误消息前缀
        is_file_download: 是否为文件下载，默认False
        project: 项目名称，如果提供则自动添加 x-auth-project 头
        force_config_token: 是否强制使用配置的 access_token 而非 request cookies 中的，默认False
        
    Returns:
        Response: Django REST Framework响应对象或HttpResponse（文件下载时）
    """
    if force_config_token:
        auth_user, access_token = get_auth_access_token()
    else:
        auth_user, access_token = get_access_token_from_request(request)
    default_headers = _build_headers(auth_user, access_token, headers, request, project)
    
    try:
        request_kwargs = _build_request_kwargs(method, url, default_headers, timeout, params, json_data)
        response = requests.request(**request_kwargs)
        
        # 成功响应
        if response.status_code == 200:
            # 文件下载模式
            if is_file_download:
                http_response = HttpResponse(
                    response.content,
                    content_type=response.headers.get('Content-Type', 'application/octet-stream'),
                    status=200
                )
                if 'Content-Disposition' in response.headers:
                    http_response['Content-Disposition'] = response.headers['Content-Disposition']
                if 'Content-Length' in response.headers:
                    http_response['Content-Length'] = response.headers['Content-Length']
                return http_response
            
            # JSON API模式
            try:
                return Response(response.json(), status=200)
            except ValueError:
                logger.error(f"{error_message}: 响应不是JSON格式 - {response.text}")
                return Response(response.text, status=200)
        else:
            # HTTP错误
            error_text = response.text[:500] if response.text else ''
            logger.error(f"{error_message}: HTTP {response.status_code}, {error_text}")
            return _create_error_response(
                f'{error_message}: HTTP {response.status_code}',
                response.status_code,
                error_text if error_text else None
            )
            
    except requests.exceptions.Timeout:
        logger.error(f"{error_message}: 请求超时")
        return _create_error_response(f'{error_message}: 请求超时', 504)
        
    except requests.exceptions.ConnectionError:
        logger.exception(f"{error_message}: 连接失败")
        return _create_error_response(f'{error_message}: 连接失败', 503)
        
    except requests.exceptions.RequestException as e:
        logger.error(f"{error_message}: 请求异常 - {str(e)}")
        return _create_error_response(f'{error_message}: {str(e)}', 500)
        
    except Exception as e:
        logger.error(f"{error_message}: 未知错误 - {str(e)}")
        return _create_error_response(f'{error_message}: {str(e)}', 500)


def proxy_api_stream_request(
    request: HttpRequest,
    url: str,
    method: str = 'POST',
    params: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    json_data: Optional[Dict[str, Any]] = None,
    timeout: int = 300,
    error_message: str = "API流式请求失败",
    project: Optional[str] = None
) -> StreamingHttpResponse:
    """
    统一的API流式代理请求函数（支持SSE）
    
    Args:
        request: Django request 对象，用于读取 cookies
        url: 目标API地址
        method: HTTP方法，默认POST
        params: URL查询参数
        headers: 请求头
        json_data: JSON请求体数据（用于POST/PUT等请求）
        timeout: 超时时间（秒），默认300（流式请求需要更长时间）
        error_message: 错误消息前缀
        project: 项目名称，如果提供则自动添加 x-auth-project 头
        
    Returns:
        StreamingHttpResponse: Django流式响应对象
    """
    auth_user, access_token = get_access_token_from_request(request)
    default_headers = _build_headers(auth_user, access_token, headers, request, project)
    
    def generate():
        """生成器函数，用于流式传输响应"""
        try:
            request_kwargs = _build_request_kwargs(
                method, url, default_headers, timeout, params, json_data, stream=True
            )
            response = requests.request(**request_kwargs)
            
            # 检查响应状态
            if response.status_code != 200:
                error_text = response.text[:500] if response.text else ''
                logger.error(f"{error_message}: HTTP {response.status_code}, {error_text}")
                yield _create_error_sse_data(
                    f'{error_message}: HTTP {response.status_code}',
                    error_text if error_text else None
                )
                return
            
            # 流式传输响应数据
            for line in response.iter_lines(decode_unicode=True):
                if line:
                    # SSE 格式要求每行以 "data: " 开头
                    if line.startswith('data: '):
                        yield f"{line}\n\n"
                    else:
                        # 如果不是 SSE 格式，添加 "data: " 前缀
                        yield f"data: {line}\n\n"
                        
        except requests.exceptions.Timeout:
            logger.error(f"{error_message}: 请求超时")
            yield _create_error_sse_data(f'{error_message}: 请求超时')
            
        except requests.exceptions.ConnectionError:
            logger.error(f"{error_message}: 连接失败")
            yield _create_error_sse_data(f'{error_message}: 连接失败')
            
        except requests.exceptions.RequestException as e:
            logger.error(f"{error_message}: 请求异常 - {str(e)}")
            yield _create_error_sse_data(f'{error_message}: {str(e)}')
            
        except Exception as e:
            logger.error(f"{error_message}: 未知错误 - {str(e)}")
            yield _create_error_sse_data(f'{error_message}: {str(e)}')
    
    # 创建流式响应
    stream_response = StreamingHttpResponse(generate(), content_type='text/event-stream')
    stream_response['Cache-Control'] = 'no-cache'
    stream_response['X-Accel-Buffering'] = 'no'
    return stream_response



def proxy_api_stream_as_json_request(
    request: HttpRequest,
    url: str,
    method: str = 'POST',
    params: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    json_data: Optional[Dict[str, Any]] = None,
    timeout: int = 300,
    error_message: str = "API流式请求失败",
    project: Optional[str] = None
) -> Response:
    """
    统一的API流式代理请求函数，将流式响应组装成JSON返回
    
    Args:
        request: Django request 对象，用于读取 cookies
        url: 目标API地址
        method: HTTP方法，默认POST
        params: URL查询参数
        headers: 请求头
        json_data: JSON请求体数据（用于POST/PUT等请求）
        timeout: 超时时间（秒），默认300（流式请求需要更长时间）
        error_message: 错误消息前缀
        project: 项目名称，如果提供则自动添加 x-auth-project 头
        
    Returns:
        Response: Django REST Framework响应对象，包含组装后的JSON数据
    """
    auth_user, access_token = get_access_token_from_request(request)
    default_headers = _build_headers(auth_user, access_token, headers, request, project)
    
    try:
        request_kwargs = _build_request_kwargs(
            method, url, default_headers, timeout, params, json_data, stream=True
        )
        response = requests.request(**request_kwargs)
        
        # 检查响应状态
        if response.status_code != 200:
            error_text = response.text[:500] if response.text else ''
            logger.error(f"{error_message}: HTTP {response.status_code}, {error_text}")
            return _create_error_response(
                f'{error_message}: HTTP {response.status_code}',
                response.status_code,
                error_text if error_text else None
            )
        
        # 解析所有 SSE 数据行并提取 content 组装
        aggregated_data = []
        full_content = ""
        corner_mark = None
        
        for line in response.iter_lines(decode_unicode=True):
            if not line:
                continue
            # SSE 格式：每行以 "data: " 开头
            if line.startswith('data: '):
                data_str = line[6:].strip()  # 移除 "data: " 前缀
                if data_str and data_str != '[DONE]':
                    try:
                        data_json = json.loads(data_str)
                        aggregated_data.append(data_json)
                        
                        # 提取 content 字段
                        if isinstance(data_json, dict):
                            choices = data_json.get('choices', [])
                            if choices and len(choices) > 0:
                                delta = choices[0].get('delta', {})
                                content = delta.get('content', '')
                                if content:
                                    full_content += content
                            
                            # 提取 _bm_corner_mark（保留第一个）
                            if '_bm_corner_mark' in data_json and corner_mark is None:
                                corner_mark = data_json.get('_bm_corner_mark')
                    except json.JSONDecodeError:
                        continue
        
        # 组装最终响应
        if aggregated_data:
            result = {
                'content': full_content,
                # 'choices': [{
                #     'index': 0,
                #     'message': {
                #         'content': full_content
                #     }
                # }]
            }
            
            # # 如果有 corner_mark，添加到结果中
            # if corner_mark:
            #     result['_bm_corner_mark'] = corner_mark
            
            return Response(result, status=200)
        else:
            return _create_error_response(f'{error_message}: 未收到有效数据', 500)
            
    except requests.exceptions.Timeout:
        logger.error(f"{error_message}: 请求超时")
        return _create_error_response(f'{error_message}: 请求超时', 504)
        
    except requests.exceptions.ConnectionError:
        logger.error(f"{error_message}: 连接失败")
        return _create_error_response(f'{error_message}: 连接失败', 503)
        
    except requests.exceptions.RequestException as e:
        logger.error(f"{error_message}: 请求异常 - {str(e)}")
        return _create_error_response(f'{error_message}: {str(e)}', 500)
        
    except Exception as e:
        logger.error(f"{error_message}: 未知错误 - {str(e)}")
        return _create_error_response(f'{error_message}: {str(e)}', 500)
    
    
    
def http_raw_api_request(
    method: str,
    url: str,
    params: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    json_data: Optional[Dict[str, Any]] = None,
    timeout: int = 30,
) -> tuple:
    """
    通用 HTTP 代理请求，不依赖 Django request 对象。
    Returns:
        (data, error): 成功返回 (响应JSON, None)，失败返回 (None, 错误信息)
    """
    if not url or '://' not in url:
        # 目标服务未配置：直接跳过，不发起请求、不报错
        return None, '未配置（已跳过）'
    try:
        response = requests.request(
            method, url, params=params, json=json_data, 
            headers=headers or {}, timeout=timeout)
        if response.status_code == 200:
            return response.json(), None
        error_text = response.text[:500] if response.text else ''
        error_msg = f'HTTP {response.status_code}'
        logger.error(f"raw_api_request {url}: {error_msg}, {error_text}")
        return None, error_msg
    except requests.exceptions.Timeout:
        logger.error(f"raw_api_request {url}: 请求超时")
        return None, '请求超时'
    except requests.exceptions.ConnectionError:
        logger.error(f"raw_api_request {url}: 连接失败")
        return None, '连接失败'
    except Exception as e:
        logger.error(f"raw_api_request {url}: {e}")
        return None, str(e)