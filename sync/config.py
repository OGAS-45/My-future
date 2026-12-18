"""Configuration loading for the local Feishu sync service.

The config lives outside git, under the user's Application Support directory.
The file must be chmod 0600.  Secret values are never included in repr/errors.
"""

from __future__ import annotations

import os
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_CONFIG_RELATIVE = "Library/Application Support/MyFuture/feishu.yaml"


class ConfigError(Exception):
    """A configuration problem that is safe to show to the user."""


@dataclass
class Config:
    app_id: str
    app_secret: str = field(repr=False)
    app_token: str | None = None
    wiki_token: str | None = None
    table_id_items: str | None = None
    table_id_blocks: str | None = None
    api_base: str = "https://open.feishu.cn"

    def table_ids(self) -> dict[str, str]:
        from .schema import TODO_BLOCK_TABLE, TODO_ITEM_TABLE

        result: dict[str, str] = {}
        if self.table_id_items:
            result[TODO_ITEM_TABLE] = self.table_id_items
        if self.table_id_blocks:
            result[TODO_BLOCK_TABLE] = self.table_id_blocks
        return result


def default_config_path() -> Path:
    override = os.environ.get("MYFUTURE_FEISHU_CONFIG")
    if override:
        return Path(override).expanduser()
    return Path.home() / DEFAULT_CONFIG_RELATIVE


def _fallback_yaml(text: str) -> dict[str, Any]:
    """Parse the small top-level scalar YAML subset used by feishu.yaml."""
    data: dict[str, Any] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if ":" not in line:
            raise ConfigError("配置文件格式无法识别（需要 key: value）；未显示原文以保护凭据")
        key, value = line.split(":", 1)
        key = key.strip()
        value = value.strip()
        if "#" in value and not (value.startswith('"') or value.startswith("'")):
            value = value.split("#", 1)[0].strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        elif value.lower() in ("null", "~"):
            value = ""
        data[key] = value
    return data


def _parse_yaml(text: str) -> dict[str, Any]:
    try:
        import yaml  # type: ignore

        loaded = yaml.safe_load(text)
        if loaded is None:
            return {}
        if not isinstance(loaded, dict):
            raise ConfigError("配置文件顶层必须是一个映射")
        return loaded
    except ImportError:
        return _fallback_yaml(text)
    except ConfigError:
        raise
    except Exception as exc:  # yaml errors: don't leak file contents
        raise ConfigError(f"配置文件不是合法 YAML: {type(exc).__name__}") from None


def _get_str(data: dict[str, Any], *keys: str) -> str | None:
    for key in keys:
        value = data.get(key)
        if value is None:
            continue
        value = str(value).strip()
        if value:
            return value
    return None


def load_config(path: str | Path | None = None) -> Config:
    cfg_path = Path(path).expanduser() if path is not None else default_config_path()
    try:
        st = cfg_path.stat()
    except FileNotFoundError:
        raise ConfigError(f"配置文件不存在: {cfg_path}") from None
    except OSError as exc:
        raise ConfigError(f"无法读取配置文件 {cfg_path}: {exc.strerror or type(exc).__name__}") from None

    mode = stat.S_IMODE(st.st_mode)
    if mode != 0o600:
        raise ConfigError(f"配置文件权限必须是 0600，当前是 {oct(mode)}: {cfg_path}")

    try:
        text = cfg_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"无法读取配置文件 {cfg_path}: {type(exc).__name__}") from None

    try:
        data = _parse_yaml(text)
    except ConfigError:
        raise

    app_id = _get_str(data, "app_id")
    app_secret = _get_str(data, "app_secret")
    app_token = _get_str(data, "app_token")
    wiki_token = _get_str(data, "wiki_token", "wiki_entry_token")
    table_id_items = _get_str(
        data,
        "table_id_items",
        "todo_items_table_id",
        "table_items_id",
        "事项_table_id",
    )
    table_id_blocks = _get_str(
        data,
        "table_id_blocks",
        "todo_blocks_table_id",
        "table_blocks_id",
        "小块_table_id",
    )
    api_base = _get_str(data, "api_base", "base_url") or os.environ.get(
        "MYFUTURE_FEISHU_BASE", "https://open.feishu.cn"
    )

    missing: list[str] = []
    if not app_id:
        missing.append("app_id")
    if not app_secret:
        missing.append("app_secret")
    if not app_token and not wiki_token:
        missing.append("app_token 或 wiki_token")
    if missing:
        raise ConfigError("配置文件缺少必填项: " + ", ".join(missing))

    return Config(
        app_id=app_id,
        app_secret=app_secret,
        app_token=app_token,
        wiki_token=wiki_token,
        table_id_items=table_id_items,
        table_id_blocks=table_id_blocks,
        api_base=api_base.rstrip("/"),
    )
