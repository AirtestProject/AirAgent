import logging

from rest_framework import serializers
from urllib.parse import urlparse, unquote

from django.conf import settings

logger = logging.getLogger(__name__)

from evaluate.models import (
    EvalTemplate, DigitalWorkerEvalConfig,
    EvalConfigChangeLog, EvalOptimizationReport,
    L3InvocationRecord, L3JudgmentResult, L3GroupPipeline, L3CertifiedPipeline,
)
from evaluate.utils.crypto import encrypt_secret, decrypt_secret, mask_secret
from agent.utils.s3_client import generate_presigned_url


def _s3_key_from_report_html(url):
    """report_html 存的是整段 URL，抽出相对 bucket 的 S3 key 再签名。"""
    if not url:
        return ''
    if not url.startswith('http'):
        return url  # 已是 key
    path = urlparse(url).path.lstrip('/')
    bucket = getattr(settings, 'S3_BUCKET_NAME', '')
    if bucket and path.startswith(bucket + '/'):
        path = path[len(bucket) + 1:]
    return unquote(path)


def _normalize_weights(items):
    """返回 items 副本，每项附加 normalized_weight（占比百分比）。"""
    total = sum(float(it.get('weight', 0)) for it in items if it.get('weight', 0) > 0)
    out = []
    for it in items:
        w = float(it.get('weight', 0))
        pct = round(w / total * 100, 1) if total > 0 and w > 0 else 0
        out.append({**it, 'normalized_weight': pct})
    return out


def _validate_items(items):
    """校验标准项数组：1-10 项、name 不重复、weight > 0。返回 (items, error_str)。"""
    # if not isinstance(items, list) or len(items) == 0:
    #     return items, '至少需要保留 1 个评测标准项'
    # if len(items) > 10:
    #     return items, '标准项数量不可超过 10 项'
    names = set()
    for it in items:
        name = (it.get('name') or '').strip()
        if not name:
            return items, '标准项名称不可为空'
        if name in names:
            return items, f'标准项名称重复：{name}'
        names.add(name)
        try:
            w = float(it.get('weight', 0))
        except (TypeError, ValueError):
            return items, f'标准项 {name} 的权重须为数值'
        if w <= 0:
            return items, f'标准项 {name} 的权重须大于 0'
        it['name'] = name
        it['weight'] = w
    return items, None


class EvalTemplateSerializer(serializers.ModelSerializer):
    # items_with_normalized = serializers.SerializerMethodField()

    class Meta:
        model = EvalTemplate
        fields = ['id', 'type', 'name', 'items', 'digital_worker_name',
                  'created_by', 'session_id', 'created_at', 'updated_at']
        read_only_fields = ['id', 'created_by', 'created_at', 'updated_at']

    # def get_items_with_normalized(self, obj):
    #     return _normalize_weights(obj.items or [])

    def validate(self, attrs):
        items = attrs.get('items')
        if items is not None:
            items, err = _validate_items(items)
            attrs['items'] = items
            if err:
                raise serializers.ValidationError({'items': err})
        t = attrs.get('type') or (self.instance.type if self.instance else None)
        if t == 'agent':
            sid = attrs.get('session_id') or (self.instance.session_id if self.instance else '')
            if not sid:
                raise serializers.ValidationError({'session_id': 'type=agent 时 session_id 必填'})
        return attrs


class DigitalWorkerEvalConfigSerializer(serializers.ModelSerializer):
    # 写入明文 secret，落库前加密；读取时脱敏
    langfuse_secret_key = serializers.CharField(
        write_only=True, required=False, allow_blank=True)
    langfuse_secret_key_masked = serializers.SerializerMethodField()

    class Meta:
        model = DigitalWorkerEvalConfig
        fields = ['worker', 'config_snapshot', 'langfuse_public_key',
                  'langfuse_secret_key', 'langfuse_secret_key_masked',
                  'updated_at', 'updated_by', 'template']
        read_only_fields = ['worker', 'updated_at', 'updated_by']

    def get_langfuse_secret_key_masked(self, obj):
           return decrypt_secret(obj.langfuse_secret_key_encrypted)
        # return mask_secret(obj.langfuse_secret_key_encrypted)

    def validate_config_snapshot(self, value):
        _, err = _validate_items(value)
        if err:
            raise serializers.ValidationError(err)
        return value

    def validate(self, attrs):
        secret = attrs.pop('langfuse_secret_key', None)
        if secret is not None:
            attrs['langfuse_secret_key_encrypted'] = encrypt_secret(secret)
        return attrs
    
    def to_representation(self, instance):
        data = super().to_representation(instance)
        data['digital_worker'] = {
            'id': instance.worker.id,
            'name': instance.worker.name,
            'display_name': instance.worker.display_name,
            'group_name': instance.worker.group.name,
            'group_id': instance.worker.group.id,
        } if instance.worker else {}
        langfuse_secret_key = data.pop('langfuse_secret_key_masked', '')
        langfuse_public_key = data.pop('langfuse_public_key')
        data['langfuse'] = {
            'public_key': langfuse_public_key,
            'secret_key': langfuse_secret_key
        }
        return data


class EvalReportSerializer(serializers.ModelSerializer):
    class Meta:
        model = EvalOptimizationReport
        fields = '__all__'
        read_only_fields = ['id', 'worker', 'period_type', 'period_key',
                            'status', 'created_at']
        
    def to_representation(self, instance):
        data = super().to_representation(instance)
        # url 签名
        data['report_url'] = generate_presigned_url(
            _s3_key_from_report_html(instance.report_html)) if instance.report_html else ''
        return data


class L3InvocationRecordSerializer(serializers.ModelSerializer):
    class Meta:
        model = L3InvocationRecord
        fields = '__all__'
        read_only_fields = ['id', 'reported_by', 'created_at']
        extra_kwargs = {
            'agent_name': {'required': True},
        }

    def get_validators(self):
        # 跳过 DRF 自动生成的 UniqueTogetherValidator，由 view 层 update_or_create 处理
        return []

    def validate_agent_name(self, value):
        # 兼容外部上报方传字符串（如 'CaseWriter'），统一归一化为列表
        if isinstance(value, str):
            value = [value] if value else []
        if not value:
            logger.warning('[L3] agent_name 为空, data=%s', self.initial_data)
            raise serializers.ValidationError('agent_name 必填，为非空列表')
        return value

    @staticmethod
    def _as_str_list(value, field_name):
        # 兼容上报方把列表字段写成字符串（如 'oss://x'），统一归一化为列表
        if isinstance(value, str):
            return [value] if value else []
        if not isinstance(value, list):
            raise serializers.ValidationError(f'{field_name} 必须是字符串列表')
        return value

    def validate_artifact_ref(self, value):
        return self._as_str_list(value, 'artifact_ref')

    def validate_consumed_artifact_ref(self, value):
        return self._as_str_list(value, 'consumed_artifact_ref')

    def validate_related_user(self, value):
        # 格式 [{email, name}]
        if not isinstance(value, list):
            raise serializers.ValidationError('related_user 必须是列表')
        for i, item in enumerate(value):
            if not isinstance(item, dict):
                raise serializers.ValidationError(f'第 {i} 项必须是对象 {{email, name}}')
            missing = [k for k in ('email', 'name') if k not in item]
            if missing:
                raise serializers.ValidationError(
                    f'第 {i} 项缺少字段: {", ".join(missing)}')
        return value

    def validate(self, attrs):
        if attrs.get('trigger_type') == 'auto':
            if not attrs.get('trigger_event'):
                raise serializers.ValidationError(
                    {'trigger_event': 'trigger_type=auto 时 trigger_event 必填'})
            if not attrs.get('trigger_source_ref'):
                raise serializers.ValidationError(
                    {'trigger_source_ref': 'trigger_type=auto 时 trigger_source_ref 必填'})
        return attrs


class L3JudgmentResultSerializer(serializers.ModelSerializer):
    class Meta:
        model = L3JudgmentResult
        fields = '__all__'
        
    def to_representation(self, instance):
        data = super().to_representation(instance)
        if not instance.pipeline_name:
            data['pipeline_name'] = '未指定管线'
        # 兼容旧数据，没有 last_updated_at 的记录，取 last_invocation_at
        if not instance.last_updated_at:
            data['last_updated_at'] = instance.last_invocation_at
        return data


class L3GroupPipelineSerializer(serializers.ModelSerializer):
    """L3 管线批量上报：用户上报 group_name/pipeline_name/period/issue_ids。
    pipeline_key/issue_count/source 由 view 层回填。
    """
    period = serializers.CharField(required=True, allow_blank=False)

    def validate_period(self, value):
        """period 只接受 YYYYMM 单月或 YYYYMM-YYYYMM 范围，月份 01-12。"""
        def _invalid():
            return serializers.ValidationError('period 格式应为 YYYYMM')

        parts = value.split('-')
        if len(parts) > 2:
            raise _invalid()
        keys = []
        for part in parts:
            if len(part) != 6 or not part.isdigit():
                raise _invalid()
            year, month = int(part[:4]), int(part[4:])
            if not 1 <= month <= 12:
                raise _invalid()
            keys.append(year * 100 + month)
        if len(keys) == 2 and keys[0] > keys[1]:
            raise serializers.ValidationError('period 范围起始月不能晚于结束月')
        return value

    class Meta:
        model = L3GroupPipeline
        fields = ['id', 'group_name', 'pipeline_name', 'pipeline_key',
                  'period', 'issue_count', 'issue_ids', 'reported_issue_ids', 'source',
                  'synced_at', 'created_at']
        read_only_fields = ['id', 'pipeline_key', 'issue_count', 'source', 'synced_at', 'created_at']

    def get_validators(self):
        # 跳过自动生成的 UniqueTogetherValidator，由 view 层 upsert 处理
        return []


class L3CertifiedPipelineSerializer(serializers.ModelSerializer):
    class Meta:
        model = L3CertifiedPipeline
        fields = ['id', 'department', 'project_name', 'group_name', 'pipeline_name',
                  'pipeline_definition', 'owner', 'core_stages', 'cert_no',
                  'created_at', 'updated_at']
        read_only_fields = ['id', 'created_at', 'updated_at']

    def validate_group_name(self, value):
        """项目代号统一小写，与既有 group_name 取值一致。"""
        return value.strip().lower()