# ======================== S3 File Browser ========================

import io
import zipfile
from django.apps import apps
from django.http import StreamingHttpResponse
from rest_framework.views import APIView
from rest_framework.permissions import IsAuthenticated
from aiplatform import settings
from api.models import Group
from django.db.models import Q
from api.permissions import GROUP_COMMON_PERMISSIONS_WITH_ROBOT, GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT, DepartmentAdminPermission, InGroupPermission, SystemAdminPermission, BugAgentSessionPermission
from rest_framework import status
from agent.models import ChatSession
from rest_framework.response import Response
import logging

from agent.utils.s3_client import (
    validate_subpath, build_prefix, build_group_prefix, list_objects,
    get_file_content, generate_presigned_url, generate_presigned_download_url,
    get_object_metadata, ensure_directory_exists, get_file_type,
    put_object, object_exists, delete_object, delete_objects_by_prefix,
    list_all_keys, list_all_objects_meta, copy_object,
    MAX_TEXT_PREVIEW_BYTES, DOWNLOAD_PRESIGNED_URL_EXPIRY,
)
from botocore.exceptions import ClientError


logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# S3 Browser helpers
# ---------------------------------------------------------------------------

def _validate_path(path: str) -> bool:
    """Validate a sub-path: reject traversal, absolute paths, null bytes."""
    return validate_subpath(path)


def _build_s3_prefix(group_name: str, username: str, path: str, root: str) -> str:
    """Build S3 prefix for personal or group root."""
    if root == 'group':
        return build_group_prefix(group_name, path)
    return build_prefix(group_name, username, path)


def _is_system_admin(request) -> bool:
    """Return True if the request user has system admin permission."""
    from api.permissions import SystemAdminPermission
    return SystemAdminPermission().has_permission(request, None)


def _is_readonly_path(group_name: str, root: str, path: str) -> bool:
    """Return True if the target path is a protected read-only directory.

    Personal space: the `settings.PERSONAL_KB_DIR` directory and its subpaths.
    Group space: the `{group_name}组qa知识库` directory and its subpaths.
    """
    clean = (path or '').strip('/')
    if root == 'group':
        protected = f"{group_name}组qa知识库"
        if settings.DEBUG:
            protected = getattr(settings, 'S3_PROTECTED_ALIAS', {}).get(group_name, protected)
    else:
        # protected = settings.PERSONAL_KB_DIR
        return False
    return clean == protected or clean.startswith(protected + '/')


READONLY_FORBIDDEN = {'error': 'Forbidden: this directory is read-only'}

# S3 pre-signed URL hard upper bound: 7 days
MAX_PRESIGNED_EXPIRY = 7 * 24 * 3600


def _parse_expires_in(raw) -> int:
    """Parse and clamp the `expires_in` query param (seconds, 60 ~ 7 days)."""
    if raw in (None, ''):
        return DOWNLOAD_PRESIGNED_URL_EXPIRY
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return DOWNLOAD_PRESIGNED_URL_EXPIRY
    return max(60, min(value, MAX_PRESIGNED_EXPIRY))


class S3BrowserTreeView(APIView):
    """List directories and files under a user's or group's S3 path."""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def get(self, request):
        group_name = request.query_params.get('group_name')
        if not group_name:
            return Response(
                {'error': 'group_name is required'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        sub_path = request.query_params.get('path', '')
        if not validate_subpath(sub_path):
            return Response(
                {'error': 'Invalid path'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        root = request.query_params.get('root', 'personal')
        # Optional type filter: 'dir' returns only directories, 'file' returns only files.
        type_filter = request.query_params.get('type')
        review = request.query_params.get('review', False)
        knowledge_enabled = apps.is_installed('knowledge')

        username = request.user.email.split('@')[0]
        prefix = _build_s3_prefix(group_name, username, sub_path, root)

        try:
            # Auto-create personal directory on first access (root level only)
            if not sub_path:
                ensure_directory_exists(prefix)

            items = list_objects(prefix)

            # # For group root listing, filter out username-based subdirectories
            # # to prevent leaking other users' personal directory names
            # if root == 'group' and not sub_path and not _is_system_admin(request):
            #     items = [item for item in items
            #              if not (item['type'] == 'dir' and item['name'] == username)]

            # Apply type filter (e.g. type=dir to only return directories)
            if type_filter:
                items = [item for item in items if item['type'] == type_filter]

            # Attach admins from KnowledgeDirectory to each directory item.
            # KnowledgeDirectory.s3_path stores the full S3 prefix (with trailing '/').
            if knowledge_enabled and review:
                from knowledge.models import KnowledgeDirectory

                dir_full_paths = [
                    f"{sub_path}/{item['name']}/" if sub_path else f"{item['name']}/"
                    for item in items if item['type'] == 'dir'
                ]
                admins_map = {}
                if dir_full_paths:
                    admins_map = dict(
                        KnowledgeDirectory.objects
                        .filter(group__name=group_name, s3_path__in=dir_full_paths)
                        .values_list('s3_path', 'admins')
                    )
                for item in items:
                    if item['type'] == 'dir':
                        full_path = f"{sub_path}/{item['name']}/" if sub_path else f"{item['name']}/"
                        item['admins'] = admins_map.get(full_path, [])

            # Attach is_collected for personal_kb directory files
            sub_path_clean = sub_path.strip('/')
            if knowledge_enabled and root == 'personal':
                person_kb_dir_settings = getattr(settings, 'PERSONAL_KB_DIR', 'personal_kb')
                if (
                    sub_path_clean.startswith(person_kb_dir_settings)
                    or sub_path_clean == person_kb_dir_settings
                ):
                    from knowledge.models import PersonalKBEntry

                    file_items = [item for item in items if item['type'] == 'file']
                    if file_items:
                        rel_paths = []
                        # DB s3_path includes group_name/ prefix (e.g. "top/test/file.log")
                        kb_prefix_to_strip = f"{person_kb_dir_settings}/"
                        for item in file_items:
                            full_rel = f"{sub_path_clean}/{item['name']}"
                            if full_rel.startswith(kb_prefix_to_strip):
                                kb_rel = full_rel[len(kb_prefix_to_strip):]
                            else:
                                kb_rel = full_rel
                            rel_paths.append(kb_rel)
                        entries = {
                            e.s3_path: e for e in PersonalKBEntry.objects.filter(
                                user=request.user, s3_path__in=rel_paths
                            )
                        }
                        for item in file_items:
                            full_rel = f"{sub_path_clean}/{item['name']}"
                            if full_rel.startswith(kb_prefix_to_strip):
                                kb_rel = full_rel[len(kb_prefix_to_strip):]
                            else:
                                kb_rel = full_rel
                            entry = entries.get(kb_rel)
                            if entry:
                                if entry.review_status:
                                    item['collect_status'] = entry.review_status
                                if entry.review_status == 'approved' or entry.review_status == '':
                                    item['collect_status'] = 'collected'
                                if entry.review_status == 'rejected':
                                    item['collect_status'] = 'not_collected'
                                current_etag = item.get('etag', '')
                                if current_etag and entry.etag != current_etag:
                                    item['modified'] = True
                                else:
                                    item['modified'] = False
                            else:
                                item['collect_status'] = 'not_collected'

            return Response(items)
        except RuntimeError as exc:
            return Response(
                {'error': str(exc)},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        except Exception as exc:
            logger.error(f"[S3Browser] tree error: {exc}", exc_info=True)
            return Response(
                {'error': f'Failed to list directory: {exc}'},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )


class S3BrowserFileView(APIView):
    """Read / preview a file from the user's S3 path."""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def get(self, request):
        group_name = request.query_params.get('group_name')
        if not group_name:
            return Response(
                {'error': 'group_name is required'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        file_path = request.query_params.get('path', '')
        root = request.query_params.get('root', 'personal')
        if not file_path:
            return Response(
                {'error': 'path is required'},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if not validate_subpath(file_path):
            return Response(
                {'error': 'Invalid path'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        username = request.user.email.split('@')[0]
        base = _build_s3_prefix(group_name, username, '', root).rstrip('/')
        key = f"{base}/{file_path.strip('/')}"
        filename = file_path.strip('/').rsplit('/', 1)[-1]

        try:
            # Get file metadata first
            meta = get_object_metadata(key)
            size = meta['size']
            file_type = get_file_type(filename)

            # Text files: inline preview (with size limit)
            if file_type == 'text' and size <= MAX_TEXT_PREVIEW_BYTES:
                url = generate_presigned_url(key)
                content_bytes = get_file_content(key)
                try:
                    content = content_bytes.decode('utf-8')
                except UnicodeDecodeError:
                    content = content_bytes.decode('latin-1')
                return Response({
                    'url': url,
                    'content': content,
                    'type': 'text',
                    'size': size,
                    'filename': filename,
                })

            # Text file too large → fallback to download link
            if file_type == 'text' and size > MAX_TEXT_PREVIEW_BYTES:
                url = generate_presigned_url(key)
                return Response({
                    'url': url,
                    'type': 'binary',
                    'size': size,
                    'filename': filename,
                    'message': 'File too large for preview, use download link',
                })

            # Image files: presigned URL for inline display
            if file_type == 'image':
                url = generate_presigned_url(key)
                return Response({
                    'url': url,
                    'type': 'image',
                    'size': size,
                    'filename': filename,
                })

            # Binary / other files: presigned download URL
            url = generate_presigned_url(key)
            return Response({
                'url': url,
                'type': 'binary',
                'size': size,
                'filename': filename,
            })

        except ClientError as exc:
            error_code = exc.response.get('Error', {}).get('Code', '')
            if error_code in ('404', 'NoSuchKey'):
                return Response(
                    {'error': 'File not found'},
                    status=status.HTTP_404_NOT_FOUND,
                )
            logger.error(f"[S3Browser] file error: {exc}", exc_info=True)
            return Response(
                {'error': f'S3 error: {exc}'},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        except RuntimeError as exc:
            return Response(
                {'error': str(exc)},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        except Exception as exc:
            logger.error(f"[S3Browser] file error: {exc}", exc_info=True)
            return Response(
                {'error': f'Failed to read file: {exc}'},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

    def put(self, request):
        """Overwrite a text file's content at the given S3 path."""
        group_name = request.data.get('group_name') or request.query_params.get('group_name')
        file_path = request.data.get('path', '') or request.query_params.get('path', '')
        content = request.data.get('content')
        root = request.data.get('root', '') or request.query_params.get('root', 'personal')

        if not group_name:
            return Response({'error': 'group_name is required'}, status=status.HTTP_400_BAD_REQUEST)
        if not file_path:
            return Response({'error': 'path is required'}, status=status.HTTP_400_BAD_REQUEST)
        if content is None:
            return Response({'error': 'content is required'}, status=status.HTTP_400_BAD_REQUEST)
        if file_path.endswith('/'):
            return Response(
                {'error': 'path must point to a file, not a directory'},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if not _validate_path(file_path):
            return Response({'error': 'Invalid path'}, status=status.HTTP_400_BAD_REQUEST)
        if _is_readonly_path(group_name, root, file_path):
            return Response(READONLY_FORBIDDEN, status=status.HTTP_403_FORBIDDEN)
        # if root == 'group' and not _is_system_admin(request):
        #     return Response({'error': 'Forbidden: only system admins can edit files in the group directory'}, status=status.HTTP_403_FORBIDDEN)

        username = request.user.email.split('@')[0]
        base = _build_s3_prefix(group_name, username, '', root).rstrip('/')
        key = f"{base}/{file_path.strip('/')}"

        try:
            if not object_exists(key):
                return Response({'error': 'File not found'}, status=status.HTTP_404_NOT_FOUND)

            body = content.encode('utf-8')
            result = put_object(key, body, content_type='text/plain; charset=utf-8')
            return Response(result, status=status.HTTP_200_OK)
        except RuntimeError as exc:
            return Response({'error': str(exc)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        except Exception as exc:
            logger.error(f"[S3Browser] file put error: {exc}", exc_info=True)
            return Response({'error': f'Failed to update file: {exc}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class S3BrowserUploadView(APIView):
    """Upload a file (or a whole directory) into a user's (or group's) S3 directory."""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT

    MAX_UPLOAD_BYTES = 200 * 1024 * 1024  # 200 MB per file
    MAX_DIR_TOTAL_BYTES = 1024 * 1024 * 1024  # 1 GB total for directory upload

    def post(self, request):
        group_name = request.data.get('group_name')
        dest_path = request.data.get('path', '')
        root = request.data.get('root', 'personal')
        session_id = request.data.get('session_id', '')

        if not group_name and not session_id:
            return Response({'error': 'group_name or session_id are required'}, status=status.HTTP_400_BAD_REQUEST)
        if not _validate_path(dest_path):
            return Response({'error': 'Invalid path'}, status=status.HTTP_400_BAD_REQUEST)
        
        username = request.user.email.split('@')[0]
        if not group_name and session_id:
            session = ChatSession.objects.filter(session_id=session_id).first()
            if not session:
                return Response({'error': 'Invalid session_id'}, status=status.HTTP_400_BAD_REQUEST)
            group_name = session.group.name
            username = session.user.email.split('@')[0]

        if _is_readonly_path(group_name, root, dest_path):
            return Response(READONLY_FORBIDDEN, status=status.HTTP_403_FORBIDDEN)

        # ── Directory upload: files[] + relative_paths[] ──────────────────
        uploaded_files = request.FILES.getlist('files')
        if uploaded_files:
            return self._upload_directory(request, group_name, username, dest_path, root, uploaded_files)

        # ── Single file upload: file ───────────────────────────────────────
        uploaded_file = request.FILES.get('file')
        if not uploaded_file:
            return Response({'error': 'file is required'}, status=status.HTTP_400_BAD_REQUEST)

        # # Group-root write requires admin
        # if root == 'group' and not _is_system_admin(request):
        #     return Response({'error': 'Forbidden: only system admins can upload to the group directory'}, status=status.HTTP_403_FORBIDDEN)

        if uploaded_file.size > self.MAX_UPLOAD_BYTES:
            return Response({'error': 'File size exceeds 100MB limit'}, status=status.HTTP_400_BAD_REQUEST)

        prefix = _build_s3_prefix(group_name, username, dest_path, root).rstrip('/')
        filename = uploaded_file.name
        key = f"{prefix}/{filename}"

        try:
            body = uploaded_file.read()
            content_type = uploaded_file.content_type or 'application/octet-stream'
            put_object(key, body, content_type=content_type)
            return Response({'key': key, 'size': len(body), 'filename': filename}, status=status.HTTP_201_CREATED)
        except RuntimeError as exc:
            return Response({'error': str(exc)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        except Exception as exc:
            logger.error(f"[S3Browser] upload error: {exc}", exc_info=True)
            return Response({'error': f'Upload failed: {exc}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    def _upload_directory(self, request, group_name, username, dest_path, root, uploaded_files):
        """Batch-upload a directory tree. Each file in `files[]` has a matching
        relative path in `relative_paths[]` (e.g. 'mydir/sub/file.txt')."""
        relative_paths = request.data.getlist('relative_paths')

        # Validate counts match
        if len(relative_paths) != len(uploaded_files):
            return Response(
                {'error': 'files and relative_paths must have the same length'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        # Validate total size
        total_size = sum(f.size for f in uploaded_files)
        if total_size > self.MAX_DIR_TOTAL_BYTES:
            return Response(
                {'error': f'Total upload size exceeds {self.MAX_DIR_TOTAL_BYTES // 1024 // 1024} MB limit'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        # username = request.user.username
        base_prefix = _build_s3_prefix(group_name, username, dest_path, root).rstrip('/')

        uploaded_keys = []
        errors = []

        for uf, rel_path in zip(uploaded_files, relative_paths):
            # Sanitise the relative path
            rel_clean = rel_path.replace('\\', '/').lstrip('/')
            if not rel_clean or not _validate_path(rel_clean):
                errors.append({'path': rel_path, 'error': 'Invalid relative path'})
                continue
            full_rel = f"{dest_path.strip('/')}/{rel_clean}" if dest_path.strip('/') else rel_clean
            if _is_readonly_path(group_name, root, full_rel):
                errors.append({'path': rel_clean, 'error': 'this directory is read-only'})
                continue
            if uf.size > self.MAX_UPLOAD_BYTES:
                errors.append({'path': rel_clean, 'error': 'File exceeds 100MB limit'})
                continue
            key = f"{base_prefix}/{rel_clean}"
            try:
                body = uf.read()
                content_type = uf.content_type or 'application/octet-stream'
                put_object(key, body, content_type=content_type)
                uploaded_keys.append(key)
            except Exception as exc:
                logger.error(f"[S3Browser] dir-upload error for {key}: {exc}", exc_info=True)
                errors.append({'path': rel_clean, 'error': str(exc)})

        if errors and not uploaded_keys:
            return Response({'error': 'All files failed to upload', 'details': errors},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)

        return Response(
            {
                'uploaded_count': len(uploaded_keys),
                'error_count': len(errors),
                'errors': errors,
            },
            status=status.HTTP_201_CREATED,
        )


class S3BrowserMkdirView(APIView):
    """Create a directory (placeholder) in the user's S3 path."""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def post(self, request):
        group_name = request.data.get('group_name')
        dir_path = request.data.get('path', '')
        root = request.data.get('root', 'personal')

        if not group_name:
            return Response({'error': 'group_name is required'}, status=status.HTTP_400_BAD_REQUEST)
        if not dir_path:
            return Response({'error': 'path is required'}, status=status.HTTP_400_BAD_REQUEST)
        if not _validate_path(dir_path):
            return Response({'error': 'Invalid path'}, status=status.HTTP_400_BAD_REQUEST)
        if _is_readonly_path(group_name, root, dir_path):
            return Response(READONLY_FORBIDDEN, status=status.HTTP_403_FORBIDDEN)
        # if root == 'group' and not _is_system_admin(request):
        #     return Response({'error': 'Forbidden: only system admins can create directories in the group directory'}, status=status.HTTP_403_FORBIDDEN)

        username = request.user.email.split('@')[0]
        prefix = _build_s3_prefix(group_name, username, dir_path, root)
        keep_key = prefix.rstrip('/') + '/.keep'

        try:
            if object_exists(keep_key):
                return Response(
                    {'prefix': dir_path.strip('/') + '/', 'message': 'Directory already exists'},
                    status=status.HTTP_200_OK,
                )
            put_object(keep_key, b'', content_type='application/octet-stream')
            return Response({'prefix': dir_path.strip('/') + '/'}, status=status.HTTP_201_CREATED)
        except RuntimeError as exc:
            return Response({'error': str(exc)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        except Exception as exc:
            logger.error(f"[S3Browser] mkdir error: {exc}", exc_info=True)
            return Response({'error': f'Failed to create directory: {exc}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class S3BrowserDeleteView(APIView):
    """Delete a file or directory (recursive) from the user's S3 path."""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def delete(self, request):
        group_name = request.data.get('group_name') or request.query_params.get('group_name')
        file_path = request.data.get('path', '') or request.query_params.get('path', '')
        item_type = request.data.get('type') or request.query_params.get('type')
        root = request.data.get('root', '') or request.query_params.get('root', 'personal')

        if not group_name:
            return Response({'error': 'group_name is required'}, status=status.HTTP_400_BAD_REQUEST)
        if not file_path:
            return Response({'error': 'path is required'}, status=status.HTTP_400_BAD_REQUEST)
        if item_type not in ('file', 'dir'):
            return Response({'error': "type must be 'file' or 'dir'"}, status=status.HTTP_400_BAD_REQUEST)
        if not _validate_path(file_path):
            return Response({'error': 'Invalid path'}, status=status.HTTP_400_BAD_REQUEST)
        if _is_readonly_path(group_name, root, file_path):
            return Response(READONLY_FORBIDDEN, status=status.HTTP_403_FORBIDDEN)
        # if root == 'group' and not _is_system_admin(request):
        #     return Response({'error': 'Forbidden: only system admins can delete from the group directory'}, status=status.HTTP_403_FORBIDDEN)

        username = request.user.email.split('@')[0]

        try:
            if item_type == 'file':
                base = _build_s3_prefix(group_name, username, '', root).rstrip('/')
                key = f"{base}/{file_path.strip('/')}"
                if not object_exists(key):
                    return Response({'error': 'File not found'}, status=status.HTTP_404_NOT_FOUND)
                delete_object(key)
                return Response({'deleted_count': 1}, status=status.HTTP_200_OK)
            else:
                # Directory: recursive delete
                prefix = _build_s3_prefix(group_name, username, file_path, root)
                deleted_count = delete_objects_by_prefix(prefix)
                return Response({'deleted_count': deleted_count}, status=status.HTTP_200_OK)
        except RuntimeError as exc:
            return Response({'error': str(exc)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        except Exception as exc:
            logger.error(f"[S3Browser] delete error: {exc}", exc_info=True)
            return Response({'error': f'Delete failed: {exc}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class S3BrowserMoveToGroupView(APIView):
    """Copy a file or directory from personal space to the group shared directory."""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def post(self, request):
        group_name = request.data.get('group_name')
        src_path = request.data.get('path', '')
        item_type = request.data.get('type')
        force = request.data.get('force', False)

        if not group_name:
            return Response({'error': 'group_name is required'}, status=status.HTTP_400_BAD_REQUEST)
        # src_path 为空表示整个个人根目录，此时强制当作 dir 处理
        if not src_path:
            item_type = 'dir'
        elif item_type not in ('file', 'dir'):
            return Response({'error': "type must be 'file' or 'dir'"}, status=status.HTTP_400_BAD_REQUEST)
        if src_path and not _validate_path(src_path):
            return Response({'error': 'Invalid path'}, status=status.HTTP_400_BAD_REQUEST)

        username = request.user.email.split('@')[0]
        personal_base = build_prefix(group_name, username).rstrip('/')
        group_base = build_group_prefix(group_name).rstrip('/')

        try:
            if item_type == 'file':
                src_key = f"{personal_base}/{src_path.strip('/')}"
                dst_key = f"{group_base}/{src_path.strip('/')}"

                if not object_exists(src_key):
                    return Response({'error': 'Source file not found'}, status=status.HTTP_404_NOT_FOUND)

                if not force and object_exists(dst_key):
                    rel = src_path.strip('/')
                    return Response({
                        'conflict': True,
                        'conflicting_keys': [rel],
                        'message': 'A file with this name already exists in the group directory. Send with force=true to overwrite.',
                    }, status=status.HTTP_409_CONFLICT)

                copy_object(src_key, dst_key)
                dest_prefix = src_path.strip('/').rsplit('/', 1)[0] + '/' if '/' in src_path.strip('/') else ''
                return Response({'copied_count': 1, 'destination_prefix': dest_prefix}, status=status.HTTP_200_OK)

            else:
                # Directory copy（src_path 为空 = 整个个人根目录）
                src_prefix = build_prefix(group_name, username, src_path)
                src_keys = list_all_keys(src_prefix)

                if not force:
                    conflicting = []
                    for src_key in src_keys:
                        rel = src_key[len(personal_base):].lstrip('/')
                        dst_key = f"{group_base}/{rel}"
                        if object_exists(dst_key):
                            conflicting.append(rel)
                    if conflicting:
                        return Response({
                            'conflict': True,
                            'conflicting_keys': conflicting,
                            'message': 'Some files already exist in the group directory. Send with force=true to overwrite.',
                        }, status=status.HTTP_409_CONFLICT)

                for src_key in src_keys:
                    rel = src_key[len(personal_base):].lstrip('/')
                    dst_key = f"{group_base}/{rel}"
                    copy_object(src_key, dst_key)

                dest_prefix = src_path.strip('/') + '/' if src_path else ''
                return Response({'copied_count': len(src_keys), 'destination_prefix': dest_prefix}, status=status.HTTP_200_OK)

        except RuntimeError as exc:
            return Response({'error': str(exc)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        except Exception as exc:
            logger.error(f"[S3Browser] move-to-group error: {exc}", exc_info=True)
            return Response({'error': f'Move failed: {exc}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class S3BrowserDownloadView(APIView):
    """Download a single file (presigned URL) or a directory as a ZIP stream / URL list.

    Query params:
        group_name / session_id – identify the storage scope
        path   – file or directory path (empty = root)
        root   – 'personal' (default) | 'group'
        mode   – 'zip' (default) | 'url'
                 * zip  – stream a ZIP archive through the server (directories)
                 * url  – return presigned download URLs for every file
        expires_in – presigned URL TTL in seconds (default 604800 = 7 days, max 604800)
    """
    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT

    def get(self, request):
        group_name = request.query_params.get('group_name')
        file_path = request.query_params.get('path', '')
        root = request.query_params.get('root', 'personal')
        session_id = request.query_params.get('session_id', '')
        mode = request.query_params.get('mode', 'zip')  # 'zip' | 'url'
        expires_in = _parse_expires_in(request.query_params.get('expires_in'))

        if not group_name and not session_id:
            return Response({'error': 'group_name or session_id are required'}, status=status.HTTP_400_BAD_REQUEST)
        if not _validate_path(file_path):
            return Response({'error': 'Invalid path'}, status=status.HTTP_400_BAD_REQUEST)

        username = request.user.email.split('@')[0]
        if not group_name and session_id:
            session = ChatSession.objects.filter(session_id=session_id).first()
            if not session:
                return Response({'error': 'Invalid session_id'}, status=status.HTTP_400_BAD_REQUEST)
            group_name = session.group.name
            username = session.user.email.split('@')[0]

        try:
            # ── Directory download (path is empty or ends with '/') ───────
            if not file_path or file_path.endswith('/'):
                prefix = _build_s3_prefix(group_name, username, file_path, root)

                # mode=url → return presigned URL list, no server-side bandwidth
                if mode == 'url':
                    return self._dir_download_urls(prefix, file_path, expires_in)

                # mode=zip (default) → streaming ZIP
                if not file_path:
                    dirname = username if root != 'group' else group_name
                else:
                    dirname = file_path.strip('/').rsplit('/', 1)[-1] or group_name

                response = StreamingHttpResponse(
                    self._streaming_zip(prefix),
                    content_type='application/zip',
                )
                zip_name = f'{dirname}.zip'
                # RFC 5987: ASCII fallback + UTF-8 encoded filename for non-ASCII
                from urllib.parse import quote
                ascii_name = zip_name.encode('ascii', 'replace').decode('ascii')
                response['Content-Disposition'] = (
                    f'attachment; filename="{ascii_name}"; '
                    f"filename*=UTF-8''{quote(zip_name)}"
                )
                return response

            # ── Single file download ──────────────────────────────────────
            base = _build_s3_prefix(group_name, username, '', root).rstrip('/')
            key = f"{base}/{file_path.strip('/')}"
            filename = file_path.strip('/').rsplit('/', 1)[-1]

            if not object_exists(key):
                return Response({'error': 'File not found'}, status=status.HTTP_404_NOT_FOUND)

            meta = get_object_metadata(key)
            url = generate_presigned_download_url(key, filename, expires_in=expires_in)
            return Response({'url': url, 'filename': filename, 'size': meta['size']}, status=status.HTTP_200_OK)

        except RuntimeError as exc:
            return Response({'error': str(exc)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        except Exception as exc:
            logger.error(f"[S3Browser] download error: {exc}", exc_info=True)
            return Response({'error': f'Download failed: {exc}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    # ── helpers ────────────────────────────────────────────────────────────

    @staticmethod
    def _streaming_zip(prefix: str):
        """Yield ZIP chunks in a true-streaming fashion.

        Uses a write-only buffer that tracks the cumulative position
        (so ``zipfile.ZipFile`` records correct offsets in the central
        directory) while allowing consumed data to be freed.  Memory
        usage stays proportional to the single largest file rather
        than the entire directory.
        """

        class _ZipStreamBuf:
            """Minimal file-like object for streaming ZIP generation."""

            def __init__(self):
                self._chunks: list[bytes] = []
                self._pos = 0

            def write(self, data: bytes) -> int:
                if data:
                    self._chunks.append(data)
                    self._pos += len(data)
                return len(data)

            def tell(self) -> int:
                return self._pos

            def flush(self) -> None:
                pass

            def consume(self) -> bytes:
                """Return all buffered data and free it."""
                data = b''.join(self._chunks)
                self._chunks = []
                return data

        buf = _ZipStreamBuf()
        keys = list_all_keys(prefix)
        with zipfile.ZipFile(buf, mode='w', compression=zipfile.ZIP_DEFLATED, allowZip64=True) as zf:
            for key in keys:
                rel = key[len(prefix):]
                if not rel:
                    continue
                file_bytes = get_file_content(key)
                zf.writestr(rel, file_bytes)
                # Yield data written for this entry; frees memory
                data = buf.consume()
                if data:
                    yield data
        # ZipFile.close() writes the central directory – flush it
        data = buf.consume()
        if data:
            yield data

    @staticmethod
    def _dir_download_urls(prefix: str, file_path: str, expires_in: int = DOWNLOAD_PRESIGNED_URL_EXPIRY):
        """Return a JSON list of presigned URLs for every file under *prefix*."""
        objects = list_all_objects_meta(prefix)
        files = []
        total_size = 0
        for obj in objects:
            rel = obj['key'][len(prefix):]
            if not rel or rel == '.keep':
                continue
            filename = rel.rsplit('/', 1)[-1]
            url = generate_presigned_download_url(obj['key'], filename, expires_in=expires_in)
            files.append({
                'path': rel,
                'url': url,
                'size': obj['size'],
                'filename': filename,
            })
            total_size += obj['size']

        return Response({
            'files': files,
            'total_count': len(files),
            'total_size': total_size,
        }, status=status.HTTP_200_OK)


def s3_file_browser_page(request):
    """Render the S3 file browser Django template page."""
    from django.shortcuts import render as django_render

    group_name = request.GET.get('group_name', '')
    return django_render(request, "s3_file_browser.html", {
        "group_name": group_name,
    })


class S3PersonalKBCollectView(APIView):
    """收录 personal_kb 下文件/文件夹到目标目录，或取消收录。"""
    permission_classes = [IsAuthenticated, ]

    @staticmethod
    def _strip_kb_prefix(path: str) -> str:
        """兼容用户传入 personal_kb/ 前缀，统一去掉。"""
        p = path.strip('/')
        kb_dir = getattr(settings, 'PERSONAL_KB_DIR', 'personal_kb')
        if p.startswith(kb_dir + '/'):
            p = p[len(kb_dir) + 1:]
        return p

    def post(self, request):
        """收录文件或文件夹，支持批量混合类型。

        参数:
            items: list of {path: "{group_name}/relative_path", type: "file"|"dir"}
        兼容单条: path (str) + type (str)
        """
        from knowledge.utils.kb_collect import collect_personal_kb

        items = request.data.get('items', [])
        if not items:
            single_path = request.data.get('path', '')
            item_type = request.data.get('type', 'file')
            if single_path:
                items = [{'path': single_path, 'type': item_type}]

        if not items:
            return Response({'error': 'items or path is required'}, status=status.HTTP_400_BAD_REQUEST)

        result = collect_personal_kb(request.user, items)
        resp_status = status.HTTP_201_CREATED if result['collected_count'] > 0 else status.HTTP_400_BAD_REQUEST
        return Response(result, status=resp_status)

    def delete(self, request):
        """取消收录，支持批量。paths: list 或 path: str"""
        from knowledge.utils.kb_collect import uncollect_personal_kb

        paths = request.data.get('paths', [])
        single_path = request.data.get('path', '') or request.query_params.get('path', '')
        if not paths and single_path:
            paths = [single_path]

        if not paths:
            return Response({'error': 'paths or path is required'}, status=status.HTTP_400_BAD_REQUEST)

        result = uncollect_personal_kb(request.user, paths)
        return Response(result, status=status.HTTP_200_OK)