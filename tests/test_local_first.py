from contextlib import closing
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from sync.engine import SyncEngine
from sync.feishu import FeishuError, MockFeishuClient, NetworkError
from sync.schema import TODO_ITEM_TABLE as ITEMS, TODO_BLOCK_TABLE as BLOCKS
from sync.store import Store


def op(key, kind='upsert', table=ITEMS, local='item', payload=None, created='2026-01-01'):
    return dict(operation_id=key, operation_type=kind, table=table, local_id=local,
                created_at=created, payload=payload if payload is not None else {'title': key, 'bag': 'next'})


class LocalFirstTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'sync.sqlite3'
        self.store = Store(self.path, retry_base_seconds=30)
        self.client = MockFeishuClient()
        self.engine = SyncEngine(store=self.store, client=self.client, app_token='mock')

    def tearDown(self):
        self.tmp.cleanup()

    def test_fifo_ignores_clock_and_preserves_create_update_archive(self):
        self.store.ingest_outbox([op('create', created='2099'), op('update', created='1999'), op('archive', 'archive')])
        self.assertEqual(self.store.claim_next_operation()['operation_id'], 'create')
        self.assertEqual(self.engine.process_all()['succeeded'], 3)
        records = self.client.tables['tbl_todo_items']['records']
        self.assertEqual(len(records), 1)
        self.assertEqual(next(iter(records.values()))['标题'], 'update')
        self.assertEqual(next(iter(records.values()))['状态'], '已归档')

    def test_backoff_blocks_later_operations_and_survives_restart(self):
        self.store.ingest_outbox([op('first'), op('second')])
        self.store.mark_failure('first', 'network')
        reopened = Store(self.path, retry_base_seconds=30)
        self.assertIsNone(reopened.claim_next_operation())
        self.assertEqual(reopened.pending_count(), 2)
        self.assertTrue(reopened.status()['next_attempt_at'])
        reopened.retry_failed()
        self.assertEqual(reopened.claim_next_operation()['operation_id'], 'first')

    def test_permanent_failure_waits_for_manual_retry(self):
        self.store.ingest_outbox([op('bad', payload={'bag': 'invalid'}), op('later')])
        self.assertEqual(self.engine.process_all()['failed'], 1)
        self.assertIsNone(self.store.claim_next_operation())
        self.assertIsNone(self.store.get_operation('bad')['next_attempt_at'])
        self.assertEqual(self.store.retry_failed(), 1)
        self.assertEqual(self.store.claim_next_operation()['operation_id'], 'bad')

    def test_temporary_http_failures_schedule_retry(self):
        self.store.ingest_outbox([op('first')])
        self.client.list_tables = lambda _: (_ for _ in ()).throw(FeishuError('rate limit', http_status=429))
        self.assertEqual(self.engine.process_all()['failed'], 1)
        self.assertIsNotNone(self.store.get_operation('first')['next_attempt_at'])

    def test_ingest_invalid_tail_rolls_back_whole_batch(self):
        with self.assertRaises(ValueError):
            self.store.ingest_outbox([op('first'), {'operation_type': 'upsert'}])
        self.assertEqual(self.store.pending_count(), 0)

    def test_mapping_and_completion_survive_reopen(self):
        self.store.ingest_outbox([op('first')])
        self.engine.process_all()
        reopened = Store(self.path)
        self.assertEqual(reopened.get_mapping(ITEMS, 'item'), self.store.get_mapping(ITEMS, 'item'))
        self.assertTrue(reopened.get_operation('first')['completed_at'])
        self.assertEqual(reopened.ingest_outbox([op('first')]), 0)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)

    def test_interleaved_tables_keep_dependencies(self):
        self.store.ingest_outbox([
            op('parent', payload={'title': 'project', 'bag': 'project'}),
            op('block', 'upsert_block', BLOCKS, 'block', {'parent_local_id': 'item', 'content': 'child'}),
            op('update'), op('archive', 'archive'),
        ])
        self.assertEqual(self.engine.process_all()['succeeded'], 4)
        block = next(iter(self.client.tables['tbl_todo_blocks']['records'].values()))
        self.assertEqual(block['所属事项'], [self.store.get_mapping(ITEMS, 'item')])

    def test_pull_add_update_delete_and_archive(self):
        remote = self.client.create_record('mock', 'tbl_todo_items', {'标题': 'remote', '袋子': '愿望', '本地ID': 'r'})
        first = self.engine.pull_remote()
        self.assertEqual(first['items']['wish'][0]['title'], 'remote')
        self.client.update_record('mock', 'tbl_todo_items', remote, {'标题': 'changed'})
        self.assertEqual(self.engine.pull_remote()['items']['wish'][0]['title'], 'changed')
        self.client.tables['tbl_todo_items']['records'].pop(remote)
        self.assertEqual(self.engine.pull_remote()['items']['wish'], [])

    def test_pull_unknown_local_id_maps_without_remote_write(self):
        record = self.client.create_record('mock', 'tbl_todo_items', {'标题': 'manual', '袋子': 'Maybe'})
        self.engine.pull_remote()
        self.assertEqual(self.store.get_mapping(ITEMS, 'remote-' + record), record)
        self.assertNotIn('本地ID', self.client.tables['tbl_todo_items']['records'][record])

    def test_partial_pull_does_not_publish_or_ack(self):
        self.store.ingest_outbox([op('first')]); self.engine.process_all()
        original = self.client.list_records
        def fail_second(app, table):
            if table == 'tbl_todo_blocks':
                raise NetworkError('offline')
            return original(app, table)
        self.client.list_records = fail_second
        with self.assertRaises(NetworkError): self.engine.pull_remote()
        self.assertEqual(self.store.sync_response()['synced_operation_ids'], [])
        self.assertIsNone(self.store.sync_response()['remote_snapshot'])

    def test_snapshot_ack_fence_cannot_cover_newer_write(self):
        self.store.ingest_outbox([op('first')]); self.engine.process_all()
        self.engine.pull_remote()
        self.store.ingest_outbox([op('second')]); self.engine.process_all()
        response = self.store.sync_response()
        self.assertEqual(response['synced_operation_ids'], ['first'])
        self.engine.pull_remote()
        self.assertEqual(len(self.store.sync_response()['synced_operation_ids']), 2)

    def test_duplicate_remote_local_id_stops_pull_and_create(self):
        for title in ('one', 'two'):
            self.client.create_record('mock', 'tbl_todo_items', {'标题': title, '袋子': '下一步', '本地ID': 'item'})
        with self.assertRaises(Exception): self.engine.pull_remote()
        self.store.ingest_outbox([op('third')])
        self.assertEqual(self.engine.process_all()['failed'], 1)
        self.assertEqual(len(self.client.tables['tbl_todo_items']['records']), 2)

    def test_explicit_blank_clears_remote_note(self):
        self.store.ingest_outbox([op('first', payload={'title': 'x', 'bag': 'next', 'note': 'old'})])
        self.engine.process_all()
        self.store.ingest_outbox([op('second', payload={'title': 'x', 'bag': 'next', 'note': ''})])
        self.engine.process_all()
        self.assertEqual(next(iter(self.client.tables['tbl_todo_items']['records'].values()))['具体画面·备注'], '')

    def test_related_items_resolve_parent_by_remote_local_id(self):
        parent = self.client.create_record('mock', 'tbl_todo_items', {'标题': 'p', '袋子': '项目·计划', '本地ID': 'parent'})
        fields = self.engine.build_item_fields('child', {'bag': 'next', 'parentLocalId': 'parent'})
        self.assertEqual(fields['所属项目·计划'], [parent])

    def test_legacy_database_migrates_fifo_without_losing_pending(self):
        path = Path(self.tmp.name) / 'old.sqlite3'
        with closing(sqlite3.connect(path)) as db:
            db.execute('''CREATE TABLE operations (operation_id TEXT PRIMARY KEY, operation_type TEXT,
                local_id TEXT, table_name TEXT, payload TEXT, created_at TEXT, retry_count INTEGER,
                status TEXT, last_error TEXT, remote_record_id TEXT, updated_at TEXT)''')
            for key, stamp in [('one', '2099'), ('two', '1999')]:
                db.execute("INSERT INTO operations VALUES (?, 'upsert', 'x', ?, '{}', ?, 0, 'pending', '', NULL, '')", (key, ITEMS, stamp))
            db.commit()
        migrated = Store(path)
        self.assertEqual(migrated.pending_count(), 2)
        self.assertEqual(migrated.claim_next_operation()['operation_id'], 'one')

    def test_reused_operation_id_cannot_overwrite_different_payload(self):
        self.store.ingest_outbox([op('one')])
        with self.assertRaises(ValueError):
            self.store.ingest_outbox([op('one', payload={'bag':'next','title':'different'})])
        self.assertEqual(self.store.get_operation('one')['payload']['title'], 'one')

    def test_remote_deleted_dirty_item_is_not_resurrected_and_attempt_is_retained(self):
        self.store.ingest_outbox([op('first')]); self.engine.process_all()
        original_update = self.client.update_record
        old_id = self.store.get_mapping(ITEMS, 'item')
        self.client.tables['tbl_todo_items']['records'].pop(old_id)
        def update(app, table, record, fields):
            if record == old_id: raise FeishuError('missing record', code=1254043)
            return original_update(app, table, record, fields)
        self.client.update_record = update
        self.store.ingest_outbox([op('second')])
        self.assertEqual(self.engine.process_all()['failed'], 1)
        self.assertEqual(len(self.client.tables['tbl_todo_items']['records']), 0)
        self.assertEqual(self.store.get_operation('second')['status'], 'conflict')
        self.assertEqual(self.store.get_operation('second')['payload']['title'], 'second')

    def test_archive_already_deleted_remote_is_success(self):
        self.store.ingest_outbox([op('create')]); self.engine.process_all()
        self.client.update_record = lambda *args: (_ for _ in ()).throw(FeishuError('missing', code=1254043))
        self.store.ingest_outbox([op('archive', 'archive')])
        self.assertEqual(self.engine.process_all()['succeeded'], 1)
        self.assertEqual(self.store.pending_count(), 0)

    def test_new_project_statuses_and_move_to_wish_clear_progress(self):
        for status in ('待启动', '暂停'):
            self.store.ingest_outbox([op(status, payload={'bag':'project','title':'p','status':status})])
            self.assertEqual(self.engine.process_all()['succeeded'],1)
            self.assertEqual(next(iter(self.client.tables['tbl_todo_items']['records'].values()))['状态'],status)
        self.store.ingest_outbox([op('move',payload={'bag':'wish','title':'p','status':''})])
        self.assertEqual(self.engine.process_all()['succeeded'],1)
        fields=next(iter(self.client.tables['tbl_todo_items']['records'].values()))
        self.assertEqual(fields['袋子'],'愿望'); self.assertIsNone(fields['状态'])
        self.assertEqual(len(self.client.tables['tbl_todo_items']['records']),1)

    def test_archive_snapshot_after_restart_can_restore_without_losing_blocks(self):
        self.store.ingest_outbox([
            op('parent',payload={'bag':'project','title':'p','status':'暂停'}),
            op('block','upsert_block',BLOCKS,'block',{'parent_local_id':'item','content':'child','done':True}),
            op('archive','archive')])
        self.assertEqual(self.engine.process_all()['succeeded'],3)
        reopened=Store(self.path)
        engine=SyncEngine(store=reopened,client=self.client,app_token='mock')
        snapshot=engine.pull_remote()
        self.assertEqual(snapshot['items']['project'],[])
        self.assertEqual(len(snapshot['archivedItems']),1)
        self.assertEqual(snapshot['archivedItems'][0]['blocks'][0]['done'],True)
        reopened.ingest_outbox([op('restore',payload={'bag':'project','title':'p','status':'暂停'})])
        self.assertEqual(engine.process_all()['succeeded'],1)
        restored=engine.pull_remote()
        self.assertEqual(restored['archivedItems'],[])
        self.assertEqual(restored['items']['project'][0]['blocks'][0]['id'],'block')
        self.assertEqual(len(self.client.tables['tbl_todo_items']['records']),1)
