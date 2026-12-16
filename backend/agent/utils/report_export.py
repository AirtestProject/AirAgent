"""SessionReportResult 导出为 Excel 的辅助函数。"""
import io
import json
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import quote

import openpyxl
from openpyxl.drawing.image import Image as XlImage
from openpyxl.utils import get_column_letter
from django.http import HttpResponse

import requests as http_requests

from agent.models import ChatSession
from agent.utils.test_agent_s3 import resign_detail_images

logger = logging.getLogger(__name__)

# 单次导出上限
EXPORT_MAX_ROWS = 500

# 导出 Excel 中图片链接的签名有效期（秒），静态文件签名会固化，需保证长期可点
EXPORT_SIGN_EXPIRY = 60 * 60 * 24 * 7  # 7 天，最多只能7天

# 图片下载超时
IMAGE_DOWNLOAD_TIMEOUT = 10
# 并发下载线程数
IMAGE_DOWNLOAD_WORKERS = 16
# 嵌入 Excel 的图片尺寸（像素）
IMAGE_WIDTH_PX = 200
IMAGE_HEIGHT_PX = 150

# 导出列：(值字段, 表头)
RESULT_EXPORT_COLUMNS = (
    ('session_id', '会话ID'),
    ('bug', 'Bug描述'),
    ('reason', '失败原因'),
    ('operation_step', '操作步骤'),
    ('type', '类型'),
    ('level', '等级'),
    ('source', '来源'),
    ('is_bug', '是否Bug'),
    ('confidence', '置信度'),
    ('ticket_urls', '工单链接'),
    ('detail_case', '关联用例'),
    ('image_urls', '截图链接'),
    ('images', '截图'),
    ('created_at', '创建时间'),
)


def collect_result_rows(result_qs):
    """从 SessionReportResult queryset 提取导出行，并回填 session_title。"""
    fields = (
        'id', 'session_id', 'report_id', 'report__title', 'bug', 'reason', 'operation_step',
        'type', 'level', 'source', 'is_bug', 'confidence',
        'tickets', 'detail', 'created_at',
    )
    rows = list(result_qs.values(*fields)[:EXPORT_MAX_ROWS])
    session_ids = {r['session_id'] for r in rows if r['session_id']}
    title_map = dict(
        ChatSession.objects.filter(session_id__in=session_ids)
        .values_list('session_id', 'title')
    ) if session_ids else {}
    for r in rows:
        resign_detail_images(r.get('detail'), expires_in=EXPORT_SIGN_EXPIRY)
        r['session_title'] = r.pop('report__title') or title_map.get(r['session_id'], '')
    return rows


def _download_image(url):
    """下载图片，返回 BytesIO 或 None。"""
    try:
        resp = http_requests.get(url, timeout=IMAGE_DOWNLOAD_TIMEOUT)
        if resp.status_code == 200 and resp.content:
            return io.BytesIO(resp.content)
    except Exception:
        logger.warning('下载图片失败: %s', url, exc_info=True)
    return None


def _get_cell_value(row, key):
    """根据字段名提取单元格值。"""
    if key == 'ticket_urls':
        tickets = row.get('tickets') or []
        return '\n\n'.join(
            t.get('url', '') for t in tickets if isinstance(t, dict) and t.get('url'))
    if key == 'image_urls':
        detail = row.get('detail') or {}
        return '\n\n'.join(detail.get('images') or [])
    if key == 'detail_case':
        detail = row.get('detail') or {}
        case = detail.get('case', '')
        if isinstance(case, (dict, list)):
            return json.dumps(case, ensure_ascii=False)
        return str(case) if case else ''
    if key == 'created_at':
        created_at = row.get('created_at')
        return created_at.strftime('%Y-%m-%d %H:%M:%S') if created_at else ''
    if key == 'is_bug':
        is_bug = row.get('is_bug')
        return '未标注' if is_bug is None else ('是' if is_bug else '否')
    return row.get(key, '')


def build_results_xlsx(rows, filename, columns=None):
    """把导出行写入 xlsx 并返回带下载头的 HttpResponse。

    columns: 可选，前端指定要导出的字段名列表。
             None 或空列表时导出全部列（不含 'images'）。
             包含 'images' 时嵌入截图图片。
    """
    if columns:
        export_cols = [(k, h) for k, h in RESULT_EXPORT_COLUMNS
                       if k in columns and k != 'images']
        embed_images = 'images' in columns
    else:
        export_cols = [(k, h) for k, h in RESULT_EXPORT_COLUMNS if k != 'images']
        embed_images = False

    # 统计嵌入图片最大数量
    max_images = 0
    if embed_images:
        for r in rows:
            detail = r.get('detail') or {}
            images = detail.get('images') or []
            if len(images) > max_images:
                max_images = len(images)

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = 'results'

    headers = [h for _, h in export_cols]
    for i in range(max_images):
        headers.append(f'截图_{i + 1}')
    ws.append(headers)

    base_col_count = len(export_cols)

    # 并发批量下载嵌入图片
    image_cache = {}
    if embed_images and max_images > 0:
        download_tasks = []
        for row_idx, r in enumerate(rows):
            detail = r.get('detail') or {}
            images = detail.get('images') or []
            for img_idx, img_url in enumerate(images):
                download_tasks.append((row_idx, img_idx, img_url))

        with ThreadPoolExecutor(max_workers=IMAGE_DOWNLOAD_WORKERS) as pool:
            future_map = {
                pool.submit(_download_image, url): (ri, ii, url)
                for ri, ii, url in download_tasks
            }
            for future in as_completed(future_map):
                ri, ii, url = future_map[future]
                image_cache[(ri, ii)] = (future.result(), url)

    for row_idx_0, r in enumerate(rows):
        excel_row = row_idx_0 + 2
        cell_values = [_get_cell_value(r, key) for key, _ in export_cols]
        cell_values.extend([''] * max_images)
        ws.append(cell_values)

        # 嵌入图片
        if embed_images and max_images > 0:
            detail = r.get('detail') or {}
            images = detail.get('images') or []
            for img_idx in range(len(images)):
                img_data, img_url = image_cache.get(
                    (row_idx_0, img_idx), (None, images[img_idx]))
                col = base_col_count + img_idx + 1
                if img_data is None:
                    ws.cell(row=excel_row, column=col, value=img_url)
                    continue
                try:
                    img = XlImage(img_data)
                    img.width = IMAGE_WIDTH_PX
                    img.height = IMAGE_HEIGHT_PX
                    col_letter = get_column_letter(col)
                    ws.add_image(img, f'{col_letter}{excel_row}')
                    ws.row_dimensions[excel_row].height = IMAGE_HEIGHT_PX * 0.75
                except Exception:
                    logger.warning('嵌入图片失败: %s', img_url, exc_info=True)
                    ws.cell(row=excel_row, column=col, value=img_url)

    for i in range(max_images):
        col_letter = get_column_letter(base_col_count + i + 1)
        ws.column_dimensions[col_letter].width = IMAGE_WIDTH_PX / 7

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    resp = HttpResponse(
        buf.getvalue(),
        content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    )
    ascii_name = filename.encode('ascii', 'replace').decode('ascii')
    resp['Content-Disposition'] = (
        f'attachment; filename="{ascii_name}"; '
        f"filename*=UTF-8''{quote(filename)}"
    )
    return resp
