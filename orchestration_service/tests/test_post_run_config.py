# coding=utf-8
"""会话 post-run 配置的数据形状与归一测试。

覆盖：
- `SesssionExtraDataResponse.post_hook` 的声明结构（``PostHook``）：缺省 ``None``、
  字段默认值、经 ``model_dump()`` 后仍能被配置解析器读到；
- ``parse_post_run_config`` 的归一与降级：员工标识缺失 → ``None``（无 post-run）；
- ``prompt`` 缺省 / ``null`` / 空串一律取空字符串，且 MUST NOT 视为残缺；
- ``when`` 缺省 / 空数组 / 成员非法一律回落 ``{always}``，成员间为"或"关系。
"""

import pytest

from webapi.models import PostHook, SesssionExtraDataResponse

from post_run.config import (
    PostRunConfig,
    PostRunTrigger,
    parse_post_run_config,
)

# ── 会话数据模型里的 post_hook 结构 ──


def _extra_data_response(**extra) -> SesssionExtraDataResponse:
    """构造最小可用的会话数据响应（三个列表字段为必填）。"""
    payload = {
        "session_id": "s-1",
        "skills": [],
        "bm_docsets": [],
        "attachments": [],
        **extra,
    }
    return SesssionExtraDataResponse.model_validate(payload)


def test_post_hook_defaults_to_none():
    """未下发 / 显式 ``null`` → ``None``（缺省即"无 post-run 配置"）。"""
    assert _extra_data_response().post_hook is None
    assert _extra_data_response(post_hook=None).post_hook is None
    assert _extra_data_response().model_dump()["post_hook"] is None


def test_post_hook_fields_have_defaults():
    """只下发员工标识时，其余字段取契约默认值（提示词空串、when=always）。"""
    response = _extra_data_response(post_hook={"digital_worker": "grp-worker"})
    assert response.post_hook == PostHook(
        digital_worker="grp-worker", prompt="", when=["always"]
    )


def test_post_hook_tolerates_null_fields():
    """字段显式传 ``null`` 不构成校验失败（否则整份会话数据都会校验不过）。"""
    response = _extra_data_response(
        post_hook={"digital_worker": "grp-worker", "prompt": None, "when": None}
    )
    assert response.post_hook is not None
    assert response.post_hook.prompt is None and response.post_hook.when is None


def test_post_hook_structure_survives_model_dump():
    """声明字段必须出现在 model_dump() 结果中，否则永远到不了编排侧。"""
    response = _extra_data_response(
        post_hook={
            "digital_worker": "grp-worker",
            "prompt": "归档",
            "when": ["on_success"],
        }
    )
    assert response.model_dump()["post_hook"] == {
        "digital_worker": "grp-worker",
        "prompt": "归档",
        "when": ["on_success"],
    }
    # 已声明字段的既有行为不变
    assert response.model_dump()["session_id"] == "s-1"
    assert response.model_dump()["digital_workers"] == []


def test_post_hook_reaches_config_parser():
    """端到端：接口响应经 model_dump() 后仍能被配置解析器读到。"""
    response = _extra_data_response(
        post_hook={"digital_worker": "grp-worker", "when": ["on_failed"]}
    )
    config = parse_post_run_config(response.model_dump())
    assert config == PostRunConfig(
        digital_worker="grp-worker", when=frozenset({PostRunTrigger.ON_FAILED})
    )


def test_dirty_post_hook_degrades_to_none():
    """``post_hook`` 形状脏时只降级它自己，不牵连其它字段的会话数据。"""
    response = _extra_data_response(post_hook="grp-worker", model="m-1")
    assert response.post_hook is None
    assert response.model == "m-1"

    response = _extra_data_response(post_hook=["grp-worker"])
    assert response.post_hook is None


# ── 契约形状归一 ──


def test_parse_full_shape():
    config = parse_post_run_config(
        {
            "post_hook": {
                "digital_worker": "grp-worker",
                "prompt": "归档本轮结论",
                "when": ["on_success", "on_failed"],
            }
        }
    )
    assert config == PostRunConfig(
        digital_worker="grp-worker",
        prompt="归档本轮结论",
        when=frozenset({PostRunTrigger.ON_SUCCESS, PostRunTrigger.ON_FAILED}),
    )


def test_worker_id_is_stripped():
    config = parse_post_run_config({"post_hook": {"digital_worker": "  grp-worker  "}})
    assert config is not None
    assert config.digital_worker == "grp-worker"


def test_single_string_when_is_tolerated():
    """``when`` 契约是数组，单个字符串（标量写法）按"仅一个条件"接受。"""
    config = parse_post_run_config(
        {"post_hook": {"digital_worker": "w", "when": "on_failed"}}
    )
    assert config is not None
    assert config.when == frozenset({PostRunTrigger.ON_FAILED})


def test_when_legacy_aliases_are_not_accepted():
    """字段名定稿前的历史取值（success / failed）不再被接受，回落 always。"""
    config = parse_post_run_config(
        {"post_hook": {"digital_worker": "w", "when": ["success"]}}
    )
    assert config is not None
    assert config.when == frozenset({PostRunTrigger.ALWAYS})


# ── 提示词缺省 / null / 空串：非残缺，一律空字符串 ──


def test_prompt_defaults_to_empty_string():
    config = parse_post_run_config({"post_hook": {"digital_worker": "w"}})
    assert config is not None
    assert config.prompt == ""


@pytest.mark.parametrize(
    "prompt",
    [None, "", "   ", 123],
)
def test_prompt_null_or_empty_is_accepted_as_empty_string(prompt):
    """``prompt`` 为 null / 空串 / 纯空白 / 非字符串 → 空字符串（不降级为 None）。"""
    config = parse_post_run_config({"post_hook": {"digital_worker": "w", "prompt": prompt}})
    assert config is not None
    assert config.digital_worker == "w"
    assert config.prompt == ""


def test_prompt_text_is_stripped():
    config = parse_post_run_config({"post_hook": {"digital_worker": "w", "prompt": " 归档 "}})
    assert config is not None
    assert config.prompt == "归档"


# ── 残缺 / 脏值降级为 None（无 post-run 配置） ──


@pytest.mark.parametrize(
    "extra_data",
    [
        {},
        None,
        "",
        [("post_hook", {"digital_worker": "w"})],
        {"skills": []},
        {"post_hook": None},
        {"post_hook": "grp-worker"},
        {"digital_worker": "w"},
        {"prompt": "i"},
        {"when": ["always"]},
    ],
)
def test_no_config_returns_none(extra_data):
    """没有可用的 ``post_hook`` / extra_data 不是映射 → None（零行为变化）。"""
    assert parse_post_run_config(extra_data) is None


@pytest.mark.parametrize(
    "post_hook",
    [
        {},
        {"digital_worker": ""},
        {"digital_worker": "   "},
        {"digital_worker": None},
        {"digital_worker": 123},
        {"digital_worker": ["w"]},
        # 只给可选字段不构成配置
        {"prompt": "i"},
        {"when": ["always"]},
    ],
)
def test_worker_id_missing_or_dirty_returns_none(post_hook):
    """员工标识缺失 / 空白 / 非字符串 → None。"""
    assert parse_post_run_config({"post_hook": post_hook}) is None


def test_legacy_shapes_are_not_a_config():
    """字段名定稿前的 ``post_run`` 对象与扁平写法不再被识别（解析器已收敛）。"""
    assert parse_post_run_config({"post_run": {"digital_worker_id": "w"}}) is None
    assert parse_post_run_config({"post_run_digital_worker_id": "w"}) is None


# ── when 归一 ──


def test_when_defaults_to_always_when_missing():
    """未下发 ``when`` → always（模型缺省 ``["always"]``，解析器同样兜底）。"""
    config = parse_post_run_config({"post_hook": {"digital_worker": "w"}})
    assert config is not None
    assert config.when == frozenset({PostRunTrigger.ALWAYS})

    # 经会话数据模型的缺省值（when 缺省 → ["always"]）同样归一为 always
    response = _extra_data_response(post_hook={"digital_worker": "w"})
    config = parse_post_run_config(response.model_dump())
    assert config is not None
    assert config.when == frozenset({PostRunTrigger.ALWAYS})


@pytest.mark.parametrize(
    "when",
    [
        [],
        ["sometimes"],
        [123],
        [True],
        [""],
        "",
        123,
        {"a": 1},
    ],
)
def test_when_without_usable_member_falls_back_to_always(when):
    """空数组 / 成员全非法 / 类型非法 → always（成员级告警由 log_warning 输出）。"""
    config = parse_post_run_config({"post_hook": {"digital_worker": "w", "when": when}})
    assert config is not None
    assert config.when == frozenset({PostRunTrigger.ALWAYS})


@pytest.mark.parametrize(
    "raw,expected",
    [
        (["on_success"], PostRunTrigger.ON_SUCCESS),
        (["on_failed"], PostRunTrigger.ON_FAILED),
        (["always"], PostRunTrigger.ALWAYS),
        # 大小写与首尾空白容忍（站点侧下发常见形态）
        ([" ON_SUCCESS "], PostRunTrigger.ON_SUCCESS),
        (["On_Failed"], PostRunTrigger.ON_FAILED),
    ],
)
def test_when_valid_values_and_tolerance(raw, expected):
    config = parse_post_run_config({"post_hook": {"digital_worker": "w", "when": raw}})
    assert config is not None
    assert config.when == frozenset({expected})


def test_when_members_are_or_combined_and_dirty_members_dropped():
    """成员间"或"关系；非法成员被丢弃，合法成员照常生效。"""
    config = parse_post_run_config(
        {
            "post_hook": {
                "digital_worker": "w",
                "when": ["on_success", "on_failed", "bogus"],
            }
        }
    )
    assert config is not None
    assert config.when == frozenset(
        {PostRunTrigger.ON_SUCCESS, PostRunTrigger.ON_FAILED}
    )


def test_config_default_when_is_always():
    """未显式给出 ``when`` 时，领域模型缺省即 ``{always}``。"""
    assert PostRunConfig(digital_worker="w").when == frozenset({PostRunTrigger.ALWAYS})
