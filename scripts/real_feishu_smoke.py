#!/usr/bin/env python3
"""Check the real MyFuture tables; write tests only with --write.

Required environment variables:
    MYFUTURE_FEISHU_APP_ID
    MYFUTURE_FEISHU_APP_SECRET
    MYFUTURE_FEISHU_APP_TOKEN

The write mode creates one clearly labelled item and block, updates both,
archives the item, and verifies recovery by 本地ID. Test rows are retained so
the user can review or clear them deliberately.
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

# Allow `python3 scripts/real_feishu_smoke.py` from the project root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sync.engine import SyncEngine
from sync.feishu import FeishuClient
from sync.schema import TODO_BLOCK_TABLE, TODO_ITEM_TABLE, STATUS_OPTIONS
from sync.store import Store

def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(f"缺少环境变量: {name}")
    return value


def text_value(value: Any) -> str:
    if isinstance(value, list):
        return "".join(
            str(item.get("text", "")) if isinstance(item, dict) else str(item)
            for item in value
        )
    return "" if value is None else str(value)


def resolve_tables(client: FeishuClient, app_token: str) -> dict[str, str]:
    tables = client.list_tables(app_token)
    by_name = {str(table.get("name")): str(table.get("table_id")) for table in tables}
    missing = [name for name in (TODO_ITEM_TABLE, TODO_BLOCK_TABLE) if not by_name.get(name)]
    if missing:
        raise SystemExit("缺少目标表: " + ", ".join(missing))
    return {name: by_name[name] for name in (TODO_ITEM_TABLE, TODO_BLOCK_TABLE)}


def check_schema(client: FeishuClient, app_token: str, table_ids: dict[str, str]) -> None:
    expected = {
        TODO_ITEM_TABLE: {
            "标题": 1,
            "袋子": 3,
            "子类型": 3,
            "状态": 3,
            "重要性": 3,
            "下一步": 1,
            "主旨·为什么": 1,
            "具体画面·备注": 1,
            "主题": 4,
            "截止日期": 5,
            "期限类型": 3,
            "所属项目·计划": 18,
            "本地ID": 1,
        },
        TODO_BLOCK_TABLE: {
            "内容": 1,
            "所属事项": 21,
            "顺序类型": 3,
            "排序": 2,
            "完成": 7,
            "本地ID": 1,
        },
    }
    expected_options = {
        (TODO_ITEM_TABLE, "袋子"): {"下一步", "项目·计划", "愿望", "Maybe"},
        (TODO_ITEM_TABLE, "子类型"): {"项目", "计划"},
        (TODO_ITEM_TABLE, "状态"): STATUS_OPTIONS,
        (TODO_ITEM_TABLE, "重要性"): {"高", "中", "低"},
        (TODO_ITEM_TABLE, "期限类型"): {"硬", "软", "无"},
        (TODO_BLOCK_TABLE, "顺序类型"): {"有序", "无序"},
    }
    for table_name, fields in expected.items():
        actual = {field.get("field_name"): field for field in client.list_fields(app_token, table_ids[table_name])}
        missing = sorted(set(fields) - set(actual))
        if missing:
            raise SystemExit(f"{table_name} 缺少字段: {', '.join(missing)}")
        wrong_types = [
            f"{name}={actual[name].get('type')}（期望 {kind}）"
            for name, kind in fields.items()
            if actual[name].get("type") != kind
        ]
        if wrong_types:
            raise SystemExit(f"{table_name} 字段类型错误: " + ", ".join(wrong_types))
        for (option_table, option_name), expected_values in expected_options.items():
            if option_table != table_name:
                continue
            options = (actual[option_name].get("property") or {}).get("options") or []
            actual_values = {str(option.get("name")) for option in options}
            if actual_values != expected_values:
                raise SystemExit(
                    f"{table_name}.{option_name} 选项不匹配：实际 {sorted(actual_values)}，期望 {sorted(expected_values)}"
                )
    print("remote_schema_contract: ok")


def find_by_local_id(records: list[dict[str, Any]], local_id: str) -> dict[str, Any] | None:
    for record in records:
        if text_value((record.get("fields") or {}).get("本地ID")) == local_id:
            return record
    return None


def run_write_smoke(client: FeishuClient, app_token: str, table_ids: dict[str, str]) -> None:
    suffix = time.strftime("%Y%m%d-%H%M%S")
    item_local_id = f"myfuture-smoke-item-{suffix}"
    block_local_id = f"myfuture-smoke-block-{suffix}"

    with tempfile.TemporaryDirectory(prefix="myfuture-real-smoke-") as tmp:
        store = Store(Path(tmp) / "sync.sqlite3")
        engine = SyncEngine(
            store=store,
            client=client,
            app_token=app_token,
            config_table_ids=table_ids,
            secrets=[os.environ["MYFUTURE_FEISHU_APP_SECRET"]],
        )
        engine.verify_tables()

        store.ingest_outbox(
            [
                {
                    "operation_id": f"{item_local_id}-create",
                    "operation_type": "upsert",
                    "local_id": item_local_id,
                    "table": TODO_ITEM_TABLE,
                    "payload": {
                        "title": "【MyFuture真实连接测试】项目",
                        "bag": "project",
                        "kind": "项目",
                        "status": "推进中",
                        "nextAction": "检查真实同步",
                        "note": "测试记录，之后可清理。",
                    },
                    "created_at": "2026-12-18T00:00:00Z",
                },
                {
                    "operation_id": f"{block_local_id}-create",
                    "operation_type": "upsert_block",
                    "local_id": block_local_id,
                    "table": TODO_BLOCK_TABLE,
                    "payload": {
                        "parent_local_id": item_local_id,
                        "content": "验证真实小块关联",
                        "ordered": True,
                        "sort": 1,
                        "done": False,
                    },
                    "created_at": "2026-12-18T00:00:01Z",
                },
            ]
        )
        result = engine.process_all()
        if result != {"processed": 2, "succeeded": 2, "failed": 0}:
            raise SystemExit(f"真实新增失败: {result}")
        print("real_create_item_and_block: ok")

        store.ingest_outbox(
            [
                {
                    "operation_id": f"{item_local_id}-update",
                    "operation_type": "upsert",
                    "local_id": item_local_id,
                    "table": TODO_ITEM_TABLE,
                    "payload": {
                        "title": "【MyFuture真实连接测试】已修改",
                        "bag": "project",
                        "kind": "项目",
                        "status": "推进中",
                        "note": "真实修改链路已通过。",
                    },
                    "created_at": "2026-12-18T00:00:02Z",
                },
                {
                    "operation_id": f"{block_local_id}-update",
                    "operation_type": "upsert_block",
                    "local_id": block_local_id,
                    "table": TODO_BLOCK_TABLE,
                    "payload": {
                        "parent_local_id": item_local_id,
                        "content": "验证真实小块修改",
                        "ordered": True,
                        "sort": 2,
                        "done": True,
                    },
                    "created_at": "2026-12-18T00:00:03Z",
                },
            ]
        )
        result = engine.process_all()
        if result != {"processed": 2, "succeeded": 2, "failed": 0}:
            raise SystemExit(f"真实修改失败: {result}")
        print("real_update_item_and_block: ok")

        store.ingest_outbox(
            [
                {
                    "operation_id": f"{item_local_id}-archive",
                    "operation_type": "archive",
                    "local_id": item_local_id,
                    "table": TODO_ITEM_TABLE,
                    "payload": {"status": "已归档"},
                    "created_at": "2026-12-18T00:00:04Z",
                }
            ]
        )
        result = engine.process_all()
        if result != {"processed": 1, "succeeded": 1, "failed": 0}:
            raise SystemExit(f"真实归档失败: {result}")
        print("real_archive_item: ok")

        with tempfile.TemporaryDirectory(prefix="myfuture-real-recovery-") as recovery_tmp:
            recovery_store = Store(Path(recovery_tmp) / "sync.sqlite3")
            recovery_engine = SyncEngine(
                store=recovery_store,
                client=client,
                app_token=app_token,
                config_table_ids=table_ids,
                secrets=[os.environ["MYFUTURE_FEISHU_APP_SECRET"]],
            )
            recovery_store.ingest_outbox(
                [
                    {
                        "operation_id": f"{item_local_id}-recovery",
                        "operation_type": "upsert",
                        "local_id": item_local_id,
                        "table": TODO_ITEM_TABLE,
                        "payload": {
                            "title": "【MyFuture真实连接测试】回查成功",
                            "bag": "project",
                            "kind": "项目",
                            "status": "已归档",
                            "note": "通过本地ID找回远程记录。",
                        },
                        "created_at": "2026-12-18T00:00:05Z",
                    }
                ]
            )
            result = recovery_engine.process_all()
            if result != {"processed": 1, "succeeded": 1, "failed": 0}:
                raise SystemExit(f"本地ID回查失败: {result}")
        print("real_recover_by_local_id: ok")

    item = find_by_local_id(client.list_records(app_token, table_ids[TODO_ITEM_TABLE]), item_local_id)
    block = find_by_local_id(client.list_records(app_token, table_ids[TODO_BLOCK_TABLE]), block_local_id)
    if not item or not block:
        raise SystemExit("真实写入后无法回读测试记录")
    item_fields = item.get("fields") or {}
    block_fields = block.get("fields") or {}
    if item_fields.get("状态") != "已归档" or block_fields.get("完成") is not True:
        raise SystemExit("真实回读值不符合预期")
    if str(block_fields.get("排序")) != "2":
        raise SystemExit(f"飞书返回的排序值异常: {block_fields.get('排序')!r}")
    print("real_readback: ok")
    print("test_local_ids:", item_local_id, block_local_id)


def main() -> int:
    parser = argparse.ArgumentParser(description="检查 MyFuture 真实飞书表；默认只读")
    parser.add_argument("--write", action="store_true", help="创建、修改、归档测试记录")
    args = parser.parse_args()

    client = FeishuClient(
        require_env("MYFUTURE_FEISHU_APP_ID"),
        require_env("MYFUTURE_FEISHU_APP_SECRET"),
        timeout=20,
    )
    app_token = require_env("MYFUTURE_FEISHU_APP_TOKEN")
    table_ids = resolve_tables(client, app_token)
    print("target_tables:", table_ids)
    check_schema(client, app_token, table_ids)
    if args.write:
        run_write_smoke(client, app_token, table_ids)
    else:
        print("read_only: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
