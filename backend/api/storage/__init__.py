"""
api/storage — Unified file storage backends.

  api/storage/common.py     — 统一调度层（View 层唯一入口），按 STORAGE_TYPE 分发
  api/storage/s3.py         — S3-compatible presigned URL generation

扩展新后端：
  1. 新建 api/storage/<backend>.py 实现 upload_credentials / resolve_url
  2. 在 common.py 的 _BACKENDS 中注册
  3. 在 settings 中配置 STORAGE_TYPE='<backend>'

Views remain in api/views.py (FileTokenViewSet / FileUrlViewSet).
"""
