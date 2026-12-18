from __future__ import annotations

import json
import os
import stat
import tempfile
import unittest
import urllib.request
from pathlib import Path

from sync.bridge import BridgeServer
from sync.config import ConfigError, load_config
from sync.engine import SafetyError, SyncEngine, SyncError, TableResolver
from sync.feishu import MockFeishuClient, NetworkError
from sync.schema import TODO_BLOCK_TABLE, TODO_ITEM_TABLE
from sync.store import Store


def make_op(operation_type, local_id, table, payload, operation_id=None):
    return {
        "operation_id": operation_id or f"op-{local_id}-{operation_type}",
        "operation_type": operation_type,
        "local_id": local_id,
        "table": table,
        "payload": payload,
        "created_at": "2026-01-01T00:00:00Z",
        "retry_count": 0,
        "status": "pending",
        "last_error": "",
    }


class FlakyClient(MockFeishuClient):
    def __init__(self, fail_create_times=1):
        super().__init__()
        self.fail_create_times = fail_create_times

    def create_record(self, app_token, table_id, fields):
        if self.fail_create_times > 0:
            self.fail_create_times -= 1
            raise NetworkError("模拟网络失败")
        return super().create_record(app_token, table_id, fields)


class TimeoutAfterCreateClient(MockFeishuClient):
    def __init__(self):
        super().__init__()
        self.timed_out = False

    def create_record(self, app_token, table_id, fields):
        record_id = super().create_record(app_token, table_id, fields)
        if not self.timed_out:
            self.timed_out = True
            raise NetworkError("模拟创建响应超时")
        return record_id


class SyncEngineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.tmp.name) / "sync.sqlite3", retry_base_seconds=0)
        self.client = MockFeishuClient()
        self.engine = SyncEngine(
            store=self.store,
            client=self.client,
            app_token="sim_app",
            secrets=["super-secret"],
        )

    def tearDown(self):
        self.tmp.cleanup()

    def records(self, table_id):
        return self.client.tables[table_id]["records"]

    def test_add_item(self):
        op = make_op(
            "upsert",
            "item-1",
            TODO_ITEM_TABLE,
            {
                "title": "回杭州",
                "bag": "project",
                "kind": "计划",
                "status": "等日期",
                "nextAction": "查租车",
                "note": "家里的监控要装卡",
            },
        )
        self.assertEqual(self.store.ingest_outbox([op]), 1)
        result = self.engine.process_all()
        self.assertEqual(result, {"processed": 1, "succeeded": 1, "failed": 0})
        self.assertEqual(self.store.get_operation(op["operation_id"])["status"], "done")
        recs = list(self.records("tbl_todo_items").values())
        self.assertEqual(len(recs), 1)
        fields = recs[0]
        self.assertEqual(fields["标题"], "回杭州")
        self.assertEqual(fields["袋子"], "项目·计划")
        self.assertEqual(fields["子类型"], "计划")
        self.assertEqual(fields["状态"], "等日期")
        self.assertEqual(fields["下一步"], "查租车")
        self.assertEqual(fields["本地ID"], "item-1")

    def test_modify_item(self):
        first = make_op(
            "upsert",
            "item-1",
            TODO_ITEM_TABLE,
            {"title": "旧标题", "bag": "next", "importance": "中"},
            "op-1",
        )
        self.store.ingest_outbox([first])
        self.engine.process_all()
        remote_id = self.store.get_mapping(TODO_ITEM_TABLE, "item-1")
        second = make_op(
            "upsert",
            "item-1",
            TODO_ITEM_TABLE,
            {"title": "新标题", "bag": "next", "importance": "高"},
            "op-2",
        )
        self.store.ingest_outbox([second])
        result = self.engine.process_all()
        self.assertEqual(result["succeeded"], 1)
        recs = self.records("tbl_todo_items")
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[remote_id]["标题"], "新标题")
        self.assertEqual(recs[remote_id]["重要性"], "高")

    def test_add_block_linked_to_item(self):
        item_op = make_op(
            "upsert",
            "item-1",
            TODO_ITEM_TABLE,
            {"title": "回杭州", "bag": "project", "kind": "计划", "status": "等日期"},
        )
        block_op = make_op(
            "upsert_block",
            "block-1",
            TODO_BLOCK_TABLE,
            {
                "parent_local_id": "item-1",
                "content": "装监控卡",
                "ordered": True,
                "sort": 1,
                "done": False,
            },
        )
        self.store.ingest_outbox([item_op, block_op])
        result = self.engine.process_all()
        self.assertEqual(result["succeeded"], 2)
        item_remote = self.store.get_mapping(TODO_ITEM_TABLE, "item-1")
        block_recs = list(self.records("tbl_todo_blocks").values())
        self.assertEqual(len(block_recs), 1)
        fields = block_recs[0]
        self.assertEqual(fields["内容"], "装监控卡")
        self.assertEqual(fields["所属事项"], [item_remote])
        self.assertEqual(fields["顺序类型"], "有序")
        self.assertEqual(fields["排序"], 1)
        self.assertEqual(fields["完成"], False)
        self.assertEqual(fields["本地ID"], "block-1")

    def test_network_failure_retries_and_keeps_queue(self):
        client = FlakyClient()
        engine = SyncEngine(store=self.store, client=client, app_token="sim_app")
        op = make_op(
            "upsert",
            "item-1",
            TODO_ITEM_TABLE,
            {"title": "会失败一次", "bag": "next"},
        )
        self.store.ingest_outbox([op])
        first = engine.process_all()
        self.assertEqual(first["failed"], 1)
        stored = self.store.get_operation(op["operation_id"])
        self.assertEqual(stored["status"], "failed")
        self.assertEqual(stored["retry_count"], 1)
        self.assertEqual(self.store.pending_count(), 1)
        second = engine.process_all()
        self.assertEqual(second["succeeded"], 1)
        self.assertEqual(self.store.pending_count(), 0)
        self.assertEqual(len(client.tables["tbl_todo_items"]["records"]), 1)

    def test_duplicate_operation_id_is_idempotent(self):
        op = make_op(
            "upsert",
            "item-1",
            TODO_ITEM_TABLE,
            {"title": "只写一次", "bag": "maybe"},
        )
        self.store.ingest_outbox([op, op])
        self.engine.process_all()
        self.engine.process_all()
        self.assertEqual(len(self.records("tbl_todo_items")), 1)
        self.assertEqual(self.store.pending_count(), 0)

    def test_timeout_after_create_does_not_duplicate(self):
        client = TimeoutAfterCreateClient()
        engine = SyncEngine(store=self.store, client=client, app_token="sim_app")
        op = make_op(
            "upsert",
            "item-1",
            TODO_ITEM_TABLE,
            {"title": "超时但已写入", "bag": "wish", "why": "测试"},
        )
        self.store.ingest_outbox([op])
        engine.process_all()
        self.assertTrue(client.timed_out)
        self.assertEqual(self.store.pending_count(), 1)
        self.assertEqual(len(client.tables["tbl_todo_items"]["records"]), 1)
        engine.process_all()
        self.assertEqual(self.store.pending_count(), 0)
        self.assertEqual(len(client.tables["tbl_todo_items"]["records"]), 1)
        self.assertEqual(self.store.get_mapping(TODO_ITEM_TABLE, "item-1") is not None, True)

    def test_archive_updates_status(self):
        upsert = make_op(
            "upsert",
            "item-1",
            TODO_ITEM_TABLE,
            {"title": "要归档", "bag": "next"},
            "op-1",
        )
        self.store.ingest_outbox([upsert])
        self.engine.process_all()
        archive = make_op(
            "archive",
            "item-1",
            TODO_ITEM_TABLE,
            {"status": "已归档"},
            "op-2",
        )
        self.store.ingest_outbox([archive])
        result = self.engine.process_all()
        self.assertEqual(result["succeeded"], 1)
        remote_id = self.store.get_mapping(TODO_ITEM_TABLE, "item-1")
        self.assertEqual(self.records("tbl_todo_items")[remote_id]["状态"], "已归档")

    def test_reject_non_todo_target_table(self):
        op = make_op("upsert", "item-1", "legacy_table", {"title": "x", "bag": "next"})
        with self.assertRaises(SafetyError):
            self.engine.handle_operation(op)
        resolver = TableResolver(self.client, app_token="sim_app")
        with self.assertRaises(SafetyError):
            resolver.resolve("todo_evil")

    def test_configured_table_id_name_mismatch_rejected(self):
        client = MockFeishuClient(
            tables=[{"table_id": "tbl_wrong", "name": "todo_小块"}]
        )
        resolver = TableResolver(
            client,
            app_token="sim_app",
            config_table_ids={TODO_ITEM_TABLE: "tbl_wrong"},
        )
        with self.assertRaises(SafetyError):
            resolver.resolve(TODO_ITEM_TABLE)

    def test_missing_table_reports_which_table(self):
        client = MockFeishuClient(tables=[{"table_id": "tbl_items", "name": "todo_事项"}])
        resolver = TableResolver(client, app_token="sim_app")
        with self.assertRaises(SyncError) as ctx:
            resolver.resolve(TODO_BLOCK_TABLE)
        self.assertIn(TODO_BLOCK_TABLE, str(ctx.exception))


class ConfigAndBridgeTests(unittest.TestCase):
    def test_config_missing_and_permissions(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "missing.yaml"
            with self.assertRaises(ConfigError):
                load_config(missing)

            cfg_path = Path(tmp) / "feishu.yaml"
            cfg_path.write_text(
                "app_id: cli_test\napp_secret: top-secret\napp_token: app_test\n",
                encoding="utf-8",
            )
            os.chmod(cfg_path, 0o644)
            with self.assertRaises(ConfigError):
                load_config(cfg_path)

            os.chmod(cfg_path, 0o600)
            cfg = load_config(cfg_path)
            self.assertEqual(cfg.app_id, "cli_test")
            self.assertNotIn("top-secret", repr(cfg))

    def test_config_requires_app_token_or_wiki_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = Path(tmp) / "feishu.yaml"
            cfg_path.write_text("app_id: cli_test\napp_secret: top-secret\n", encoding="utf-8")
            os.chmod(cfg_path, 0o600)
            with self.assertRaises(ConfigError):
                load_config(cfg_path)

    def test_bridge_ingests_outbox(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "sync.sqlite3")
            bridge = BridgeServer(store, host="127.0.0.1", port=0)
            bridge.start()
            try:
                op = make_op(
                    "upsert",
                    "item-1",
                    TODO_ITEM_TABLE,
                    {"title": "从页面进来", "bag": "next"},
                )
                req = urllib.request.Request(
                    f"http://127.0.0.1:{bridge.port}/api/queue",
                    data=json.dumps({"outbox": [op]}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    data = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(data["ok"])
                self.assertEqual(store.pending_count(), 1)
                self.assertEqual(store.get_operation(op["operation_id"])["status"], "pending")
            finally:
                bridge.stop()


if __name__ == "__main__":
    unittest.main()
