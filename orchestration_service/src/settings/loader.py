"""读取 YAML 并按字段覆盖环境变量，错误信息不包含配置原文。"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import yaml
from pydantic import BaseModel, ValidationError

from .schema import AppSettings, SandboxProfile

logger = logging.getLogger(__name__)
# 未设置 APP_CONFIG_FILE 时的默认应用配置。按代码位置解析（src/config/app.yaml），
# 与启动 CWD 无关：项目工作目录是 src/，按 CWD 解析会因启动位置不同而找不到文件。
DEFAULT_CONFIG_FILE = Path(__file__).resolve().parents[1] / "config" / "app.yaml"


@dataclass(frozen=True)
class EnvOverride:
    """字段对应的环境变量、解析函数及非法值策略。"""

    name: str
    parse: Callable[[str], Any] = str
    policy: str = "raise"
    skip_empty: bool = False


def env_bool(raw: str) -> bool:
    """保持现有布尔开关语义，非真值均视为假。"""
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _non_negative_int(raw: str) -> int:
    """沙箱的超时秒数不接受负值；非法值沿用该字段的 fallback 策略。"""
    value = int(raw)
    if value < 0:
        raise ValueError("必须为非负整数")
    return value


ENV_OVERRIDES: dict[tuple[str, ...], EnvOverride] = {
    ("models", "roles", "main", "upstream_id"): EnvOverride("LLM_MODEL_NAME"),
    ("models", "roles", "fallback", "upstream_id"): EnvOverride("FALLBACK_LLM_MODEL_NAME"),
    ("models", "roles", "title", "upstream_id"): EnvOverride(
        "TITLE_LLM_MODEL_NAME", parse=str.strip, skip_empty=True,
    ),
}

SANDBOX_ENV = {
    "namespace": "SANDBOX_NAMESPACE", "image": "SANDBOX_DEFAULT_IMAGE",
    "csi_secret": "S3_CSI_SECRET", "k8s_host": "K8S_HOST",
    "k8s_verify_ssl": "K8S_VERIFY_SSL", "s3_bucket": "S3_BUCKET",
    "s3_prefix": "S3_PREFIX", "s3_endpoint": "S3_ENDPOINT",
    "s3_region": "S3_REGION", "pvc_size": "PVC_SIZE",
    "pvc_bind_timeout_s": "PVC_BIND_TIMEOUT_S", "server": "SANDBOX_SERVER",
}
SANDBOX_SECRETS = {
    "k8s_token": "K8S_TOKEN", "s3_access_key": "S3_ACCESS_KEY",
    "s3_secret_key": "S3_SECRET_KEY", "api_key": "SANDBOX_SERVER_API_KEY",
}
# csi_secret 是 K8s Secret 的名称（不是凭据值），允许在 YAML 中声明。
NON_SECRET_FIELDS = frozenset({"csi_secret"})
# 兜底识别未逐项枚举的凭据字段；宁可多拒绝，也不能让密钥静默进入 YAML。
# 配置模型里只有 sandbox profile 声明了凭据字段（值仍由环境变量注入），
# 其他敏感变量不属于 YAML schema，无需维护“字段名 -> 环境变量”映射。
_SECRET_SUFFIXES = (
    "_secret", "_token", "_password", "_passwd", "_passphrase", "_passcode",
    "_credential", "_credentials", "_key", "_key_id", "_dsn",
)
_SECRET_NAMES = frozenset({
    "secret", "token", "password", "passwd", "passphrase", "passcode",
    "credential", "credentials", "key", "apikey", "secretkey", "dsn",
})
# 只匹配带 user:password@ 的连接地址，避免误伤普通 URL。
_CREDENTIAL_URL = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*://[^/\s@]*:[^/\s@]+@")


def _looks_like_secret_key(key: str) -> bool:
    """按键名判断是否疑似凭据，覆盖 sandbox 凭据与常见后缀。"""
    normalized = str(key).strip().lower()
    if normalized in NON_SECRET_FIELDS:
        return False
    if normalized in SANDBOX_SECRETS or normalized in _SECRET_NAMES:
        return True
    return normalized.endswith(_SECRET_SUFFIXES)


def _secret_env_variable(key: str, path: tuple[str, ...]) -> str:
    """返回 sandbox 凭据对应的环境变量名；其他字段返回空字符串。

    只有 sandbox profile 声明了凭据字段（凭据值仍由环境变量注入），所以只有
    这里能给出确定的环境变量名，包括按 profile 改写的变体；其余疑似凭据字段只给
    通用提示，不再逐项映射。
    """
    variable = SANDBOX_SECRETS.get(str(key).strip().lower())
    if variable is None:
        return ""
    if len(path) == 3 and path[:2] == ("sandbox", "profiles"):
        try:
            return profile_varname(variable, path[2])
        except ValueError:
            # profile 名本身非法时交给后续 schema 校验，这里只保留凭据定位。
            return variable
    if path[:1] == ("sandbox",):
        return profile_varname(variable, "default")
    return ""


class UniqueKeyLoader(yaml.SafeLoader):
    """对重复键报错的安全 YAML 加载器。"""

    def construct_mapping(self, node, deep=False):
        """构造映射，重复键不允许静默覆盖。"""
        self.flatten_mapping(node)
        mapping = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if key in mapping:
                raise ValueError("YAML 存在重复键")
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


def config_location() -> str:
    """返回配置文件位置，用于不含配置值的错误定位。"""
    return (os.environ.get("APP_CONFIG_FILE") or "").strip() or str(DEFAULT_CONFIG_FILE)


def _config_filename() -> tuple[Path, bool]:
    """返回应用配置文件路径，以及它是否来自默认位置。

    默认位置允许文件缺失（未显式要求配置），显式路径缺失仍按错误处理。
    """
    explicit = (os.environ.get("APP_CONFIG_FILE") or "").strip()
    if explicit:
        return Path(explicit), False
    return DEFAULT_CONFIG_FILE, True


def config_directory() -> Path:
    """返回应用配置文件所在目录，作为 YAML 内相对路径的解析基准。"""
    filename, _ = _config_filename()
    return Path(filename).resolve().parent


def resolve_config_path(value: str) -> str:
    """把 YAML 内的相对路径按配置文件所在目录解析；空值和绝对路径原样返回。"""
    if not value.strip() or Path(value).is_absolute():
        return value
    return str((config_directory() / value).resolve())


def validate_settings(
    model: type[BaseModel], data: Any, prefix: str = "",
    *, ignore_missing: bool = False, location: str | None = None, **kwargs,
):
    """统一校验模型，列出全部失败路径并隐去输入值。"""
    try:
        return model.model_validate(data, **kwargs)
    except ValidationError as exc:
        errors = exc.errors(include_input=False, include_context=False)
        reasons = [
            f"{prefix}{'.'.join(map(str, error['loc'])) or '<root>'}: {error['msg']}"
            for error in errors if not (ignore_missing and error["type"] == "missing")
        ]
        if not reasons:
            return None
        raise ValueError(f"{location or config_location()}: {'; '.join(reasons)}") from None


def _reject_secrets(
    data: Any, path: tuple[str, ...] = (), *, location: str | None = None,
) -> None:
    """拒绝 YAML 内的凭据字段与含口令连接地址，提示改用环境变量。"""
    if isinstance(data, dict):
        for key, value in data.items():
            current = (*path, str(key))
            if _looks_like_secret_key(key):
                variable = _secret_env_variable(key, path)
                detail = (
                    f"只能通过环境变量 {variable} 提供"
                    if variable else "疑似凭据字段，只能通过环境变量提供"
                )
                raise ValueError(
                    f"{location or config_location()}: {'.'.join(current)} {detail}"
                )
            _reject_secrets(value, current, location=location)
    elif isinstance(data, list):
        for index, value in enumerate(data):
            _reject_secrets(value, (*path, str(index)), location=location)
    elif isinstance(data, str) and path and _CREDENTIAL_URL.search(data):
        raise ValueError(
            f"{location or config_location()}: {'.'.join(path)} "
            "疑似包含凭据的连接地址，只能通过环境变量提供"
        )


def read_yaml(filename: str | Path | None = None) -> dict[str, Any]:
    """读取 UTF-8 配置；未传路径时读 APP_CONFIG_FILE，缺省读默认文件。

    Args:
        filename: 显式文件路径；None 时按 ``APP_CONFIG_FILE``、默认文件依次选择。

    Returns:
        配置字典；文件为空返回空字典；默认文件不存在时也返回空字典。

    Raises:
        ValueError: 配置不存在（显式路径）、不可读或不是合法 YAML。
    """
    optional = False
    if filename is None:
        filename, optional = _config_filename()
    try:
        text = Path(filename).read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        if optional:
            logger.warning(
                "默认配置文件 %s 不存在，按代码默认值和环境变量启动", filename,
            )
            return {}
        raise ValueError(f"{filename}: {exc}") from None
    except (OSError, UnicodeError) as exc:
        raise ValueError(f"{filename}: {exc}") from None
    try:
        data = yaml.load(text, Loader=UniqueKeyLoader)
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        reason = f"非法 YAML（行 {mark.line + 1}）" if mark else "非法 YAML"
        raise ValueError(f"{filename}: {reason}") from None
    except (OSError, UnicodeError, ValueError, TypeError) as exc:
        raise ValueError(f"{filename}: {exc}") from None
    if data is None:
        data = {}
    _reject_secrets(data, location=str(filename))
    return data


def load_extra_configs(files: dict[str, str | None]) -> dict[str, dict[str, Any]]:
    """按模块名加载配置文件所在目录内的独立 YAML；空路径或空文件按空配置处理。"""
    base = config_directory()
    configs = {}
    for name, filename in files.items():
        if filename is None or not filename.strip():
            continue
        relative = Path(filename)
        path = (base / relative).resolve()
        if relative.is_absolute() or not path.is_relative_to(base):
            raise ValueError(
                f"{config_location()}: extra_config.{name} "
                "必须是应用配置文件所在目录内的相对路径"
            )
        data = read_yaml(path)
        if not isinstance(data, dict) or any(not isinstance(key, str) for key in data):
            raise ValueError(f"{path}: extra_config.{name} 必须是字符串键的映射")
        configs[name] = data
    return configs


def merge_env(data: dict, overrides: dict[tuple[str, ...], EnvOverride]) -> None:
    """逐字段合并环境变量，fallback 失败时保留 YAML 或默认值。"""
    errors = []
    for path, override in overrides.items():
        raw = os.environ.get(override.name)
        if raw is None or (override.skip_empty and not raw.strip()):
            continue
        try:
            value = override.parse(raw)
        except (ValueError, TypeError, OverflowError):
            if override.policy == "fallback":
                logger.warning("环境变量 %s=%r 非法，回退 YAML 或默认值", override.name, raw)
                continue
            errors.append(f"{'.'.join(path)}: 环境变量 {override.name} 取值非法")
            continue
        target = data
        for part in path[:-1]:
            target = target.setdefault(part, {})
        target[path[-1]] = value
    if errors:
        raise ValueError(f"{config_location()}: {'; '.join(errors)}")


def profile_varname(variable: str, profile: str) -> str:
    """沿用 default 原名与 SANDBOX_<PROFILE> 改写规则。"""
    if not re.fullmatch(r"[A-Za-z0-9_-]+", profile):
        raise ValueError(f"invalid sandbox profile name: {profile!r}")
    if profile == "default":
        return variable
    prefix = f"SANDBOX_{profile.upper()}_"
    return prefix + variable.removeprefix("SANDBOX_")


def sandbox_profile_data(profile: str, configured: SandboxProfile) -> dict:
    """合并指定 profile 的非敏感字段，不读取凭据。"""
    data = configured.model_dump()
    overrides = {}
    for field, variable in SANDBOX_ENV.items():
        parser = str.strip
        policy = "raise"
        if field == "k8s_verify_ssl":
            parser = env_bool
        elif field == "pvc_bind_timeout_s":
            parser, policy = _non_negative_int, "fallback"
        overrides[(field,)] = EnvOverride(
            profile_varname(variable, profile), parser, policy,
            field not in {"image", "s3_bucket", "s3_endpoint", "k8s_verify_ssl"},
        )
    merge_env(data, overrides)
    return data


def load_settings() -> AppSettings:
    """加载一次配置，先严格检查 YAML，再覆盖环境变量并整体校验。"""
    raw = read_yaml()
    if not isinstance(raw, dict):
        return validate_settings(AppSettings, raw, strict=True)
    raw = _with_defaults(AppSettings, raw)
    raw = validate_settings(
        AppSettings, raw, strict=True, context={"yaml_types_only": True},
    ).model_dump()
    # YAML 内日历文件路径按配置文件所在目录解析；环境变量值仍按进程工作目录解析。
    raw["holiday_calendar_file"] = resolve_config_path(raw["holiday_calendar_file"])
    from .env import overrides

    merge_env(raw, {**ENV_OVERRIDES, **overrides()})
    sandbox = raw.get("sandbox", {})
    profiles = sandbox.get("profiles", {})
    for name in profiles:
        profiles[name] = sandbox_profile_data(name, SandboxProfile.model_validate(profiles[name]))
    return validate_settings(AppSettings, raw, strict=True)


def _with_defaults(
    model: type[BaseModel], configured: dict, defaults: dict | None = None,
) -> dict:
    """仅合并强类型配置段，目录和其他容器保持整体替换。"""
    data = model().model_dump() if defaults is None else dict(defaults)
    for name, value in configured.items():
        field = model.model_fields.get(name)
        annotation = field.annotation if field else None
        if (
            isinstance(value, dict) and isinstance(annotation, type)
            and issubclass(annotation, BaseModel)
        ):
            data[name] = _with_defaults(annotation, value, data[name])
        else:
            data[name] = value
    return data
