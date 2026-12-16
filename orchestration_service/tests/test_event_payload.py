"""验证标量快路径与原事件转换的输出及回退规则。"""

import dataclasses
import json
from enum import IntEnum

import pytest
from agno.run.agent import IntermediateRunContentEvent, RunContentEvent
from agno.run.team import RunContentEvent as TeamRunContentEvent
from agno.run.workflow import (
    WorkflowAgentCompletedEvent,
    WorkflowAgentStartedEvent,
    WorkflowStartedEvent,
)
from agno.utils.serialize import json_serializer
from pydantic import BaseModel

from redis_event_buffer import _deserialize_event
from schema.task_events import PlanStepData, PlanUpdatedEvent
from utils.event_payload import event_to_dict


@pytest.mark.parametrize("event_type", [
    RunContentEvent, TeamRunContentEvent, IntermediateRunContentEvent,
    WorkflowStartedEvent, WorkflowAgentStartedEvent, WorkflowAgentCompletedEvent,
])
def test_scalar_payload_matches_legacy(event_type):
    """白名单类型保留字段顺序、空字符串、零和布尔值。"""
    event = event_type(run_id="", created_at=0)
    expected = event.to_dict()
    actual = event_to_dict(event)
    assert list(actual.items()) == list(expected.items())
    assert actual["run_id"] == ""
    assert actual["created_at"] == 0
    assert actual["nested_depth"] == 0
    assert "session_id" not in actual
    actual["run_id"] = "changed"
    assert event.run_id == ""


def test_scalar_payload_skips_recursive_asdict(monkeypatch):
    """标量事件不调用递归转换。"""
    import agno.run.base as base

    def fail(*args, **kwargs):
        raise AssertionError("unexpected asdict")

    monkeypatch.setattr(base, "asdict", fail)
    payload = event_to_dict(RunContentEvent(content="中文🙂", created_at=1))
    assert payload["content"] == "中文🙂"
    assert payload["workflow_agent"] is False


class _Model(BaseModel):
    text: str = "text"
    missing: str | None = None


@dataclasses.dataclass
class _Nested:
    value: int = 1
    missing: str | None = None


@pytest.mark.parametrize("content", [
    [{"name": "nested", "missing": None}], _Model(), _Nested(), (1, 2),
])
def test_complex_payload_preserves_legacy_copy_and_shape(content):
    """复杂内容仍保留原转换的形状、嵌套 None 和容器复制。"""
    event = RunContentEvent(content=content, created_at=1)
    expected = event.to_dict()
    actual = event_to_dict(event)
    assert actual == expected
    assert json.dumps(actual, default=json_serializer) == json.dumps(
        expected, default=json_serializer
    )
    if isinstance(content, list):
        assert actual["content"] is not content
        assert actual["content"][0] is not content[0]


def test_instance_override_is_preserved():
    """实例级转换不得被标量快路径绕过。"""
    event = RunContentEvent(content="original")
    event.to_dict = lambda: {"event": "RunContent", "custom": True}
    assert event_to_dict(event) == {"event": "RunContent", "custom": True}


def test_class_override_is_preserved(monkeypatch):
    """运行期替换的类转换方法仍然生效。"""
    monkeypatch.setattr(
        RunContentEvent, "to_dict", lambda self: {"custom": "class"}
    )
    assert event_to_dict(RunContentEvent()) == {"custom": "class"}


def test_subclass_override_is_preserved():
    """未知子类不套用父类规则。"""
    class CustomContent(RunContentEvent):
        def to_dict(self):
            return {"custom": "subclass"}

    assert event_to_dict(CustomContent()) == {"custom": "subclass"}


def test_dynamic_special_attribute_is_preserved():
    """未声明但由原方法处理的特殊属性不能丢失。"""
    event = RunContentEvent(content="text")
    event.metadata = {"source": "dynamic"}
    payload = event_to_dict(event)
    assert payload == event.to_dict()
    assert payload["metadata"] is event.metadata


def test_special_scalar_field_uses_legacy_rules():
    """特殊字段即便是标量，也不能按普通字段透传。"""
    event = RunContentEvent(content="text", tools="")
    assert event_to_dict(event)["tools"] == []


def test_scalar_subclass_uses_legacy_copy():
    """内置标量子类不直接透传。"""
    class Scalar(int):
        def __deepcopy__(self, memo):
            return 99

    event = RunContentEvent(content=Scalar(1))
    assert event_to_dict(event)["content"] == 99


def test_enum_is_not_changed():
    """枚举保留原来的对象和编码规则。"""
    class Value(IntEnum):
        item = 1

    event = RunContentEvent(content=Value.item)
    assert event_to_dict(event)["content"] is Value.item


def test_declared_custom_fields_are_preserved():
    """项目自定义事件继续使用其声明字段。"""
    event = PlanUpdatedEvent(
        plan_id="p", steps=[PlanStepData(step_id="s")], created_at=1
    )
    assert event_to_dict(event) == event.to_dict()
    assert event_to_dict(event)["steps"][0]["step_id"] == "s"


def test_redis_raw_custom_snapshot_is_preserved():
    """Redis 自定义事件的原始字典快照不受影响。"""
    payload = {
        "event": "CustomEvent", "created_at": 1,
        "custom_event": "Unknown", "payload": {"keep": True},
    }
    event = _deserialize_event("agent", dict(payload))
    assert event_to_dict(event) == payload
