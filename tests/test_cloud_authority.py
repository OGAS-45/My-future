import tempfile
import unittest
from pathlib import Path
from sync.engine import SyncEngine
from sync.feishu import MockFeishuClient
from sync.store import Store
from sync.schema import TODO_ITEM_TABLE as ITEMS

class CloudAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.store=Store(Path(self.tmp.name)/'sync.sqlite3')
        self.client=MockFeishuClient();self.engine=SyncEngine(store=self.store,client=self.client,app_token='mock')
    def tearDown(self): self.tmp.cleanup()
    def test_feishu_edit_after_snapshot_wins_and_local_attempt_is_retained(self):
        remote=self.client.create_record('mock','tbl_todo_items',{'标题':'original','袋子':'项目·计划','状态':'推进中','本地ID':'p'})
        item=self.engine.pull_remote()['items']['project'][0]
        self.client.update_record('mock','tbl_todo_items',remote,{'标题':'edited in Feishu'})
        self.store.ingest_outbox([dict(operation_id='stale',operation_type='upsert',table=ITEMS,local_id='p',payload={'title':'stale browser edit','bag':'project','remoteVersion':item['remoteVersion']})])
        self.engine.process_all()
        self.assertEqual(self.client.tables['tbl_todo_items']['records'][remote]['标题'],'edited in Feishu')
        self.assertEqual(self.store.get_operation('stale')['status'],'conflict')
        snapshot=self.engine.pull_remote()
        self.assertEqual(snapshot['items']['project'][0]['title'],'edited in Feishu')
        self.assertEqual(snapshot['conflicted_operations'][0]['payload']['title'],'stale browser edit')
    def test_multiple_local_edits_from_one_snapshot_keep_order(self):
        remote=self.client.create_record('mock','tbl_todo_items',{'标题':'original','袋子':'下一步','状态':'待做','本地ID':'p'})
        item=self.engine.pull_remote()['items']['next'][0]
        for number in (1,2):
            self.store.ingest_outbox([dict(operation_id=str(number),operation_type='upsert',table=ITEMS,local_id='p',payload={'title':f'local {number}','bag':'next','remoteVersion':item['remoteVersion']})])
        self.assertEqual(self.engine.process_all()['succeeded'],2)
        self.assertEqual(self.client.tables['tbl_todo_items']['records'][remote]['标题'],'local 2')

    def test_cloud_delete_is_not_resurrected_by_stale_browser(self):
        remote=self.client.create_record('mock','tbl_todo_items',{'标题':'original','袋子':'下一步','本地ID':'p'})
        item=self.engine.pull_remote()['items']['next'][0]
        self.client.tables['tbl_todo_items']['records'].pop(remote)
        self.store.ingest_outbox([dict(operation_id='deleted',operation_type='upsert',table=ITEMS,local_id='p',payload={'title':'stale','bag':'next','remoteVersion':item['remoteVersion']})])
        self.engine.process_all()
        self.assertEqual(self.client.tables['tbl_todo_items']['records'],{})
        self.assertEqual(self.store.pending_count(),0)
        self.assertEqual(self.store.get_operation('deleted')['status'],'conflict')

    def test_conflict_does_not_block_unrelated_new_input(self):
        remote=self.client.create_record('mock','tbl_todo_items',{'标题':'original','袋子':'下一步','本地ID':'p'})
        item=self.engine.pull_remote()['items']['next'][0]
        self.client.update_record('mock','tbl_todo_items',remote,{'标题':'cloud'})
        self.store.ingest_outbox([
            dict(operation_id='stale',operation_type='upsert',table=ITEMS,local_id='p',payload={'title':'local','bag':'next','remoteVersion':item['remoteVersion']}),
            dict(operation_id='new',operation_type='upsert',table=ITEMS,local_id='new',payload={'title':'new input','bag':'next'})])
        result=self.engine.process_all()
        self.assertEqual(result,{'processed':2,'succeeded':1,'failed':1})
        self.assertEqual(self.store.get_operation('new')['status'],'done')
        self.assertEqual(self.store.get_operation('stale')['status'],'conflict')
        self.assertEqual(self.store.retry_failed(),0)

    def test_refresh_generation_publishes_only_after_full_read(self):
        first=self.store.request_pull();second=self.store.request_pull()
        self.assertGreater(second,first)
        snapshot=self.engine.pull_remote()
        self.assertEqual(snapshot['pull_generation'],second)
        self.assertEqual(int(self.store.get_meta('pull_completed_generation')),second)

    def test_block_cloud_edit_wins_over_stale_toggle(self):
        parent=self.client.create_record('mock','tbl_todo_items',{'标题':'p','袋子':'项目·计划','本地ID':'p'})
        block=self.client.create_record('mock','tbl_todo_blocks',{'内容':'old','所属事项':[parent],'本地ID':'b','完成':False,'顺序类型':'有序','排序':1})
        item=self.engine.pull_remote()['items']['project'][0]
        self.client.update_record('mock','tbl_todo_blocks',block,{'内容':'edited in cloud'})
        self.store.ingest_outbox([dict(operation_id='toggle',operation_type='upsert_block',table='todo_小块',local_id='b',payload={'parent_local_id':'p','content':'old','ordered':True,'sort':1,'done':True,'remoteVersion':item['blocks'][0]['remoteVersion'],'parentRemoteVersion':item['remoteVersion']})])
        self.engine.process_all()
        self.assertEqual(self.store.get_operation('toggle')['status'],'conflict')
        self.assertEqual(self.client.tables['tbl_todo_blocks']['records'][block]['完成'],False)
        self.assertEqual(self.client.tables['tbl_todo_blocks']['records'][block]['内容'],'edited in cloud')
    def test_write_success_with_delayed_read_does_not_ack_or_resend(self):
        import copy
        self.store.ingest_outbox([dict(operation_id='create',operation_type='upsert',table=ITEMS,local_id='p',payload={'title':'new','bag':'next'})])
        self.assertEqual(self.engine.process_all()['succeeded'],1)
        list_records=self.client.list_records
        self.client.list_records=lambda app, table: []
        self.assertEqual(self.engine.pull_remote()['covered_operation_ids'],[])
        self.assertEqual(self.engine.process_all()['processed'],0)
        self.assertEqual(len(self.client.tables['tbl_todo_items']['records']),1)
        self.client.list_records=list_records
        self.assertEqual(self.engine.pull_remote()['covered_operation_ids'],['create'])
        remote=next(iter(self.client.tables['tbl_todo_items']['records']))
        self.client.update_record('mock','tbl_todo_items',remote,{'标题':'later Feishu edit'})
        snapshot=self.engine.pull_remote()
        self.assertEqual(snapshot['covered_operation_ids'],['create'])
        self.assertEqual(snapshot['items']['next'][0]['title'],'later Feishu edit')

    def test_delayed_read_after_update_keeps_previous_ack_only(self):
        import copy
        self.store.ingest_outbox([dict(operation_id='create',operation_type='upsert',table=ITEMS,local_id='p',payload={'title':'original','bag':'next'})])
        self.engine.process_all();item=self.engine.pull_remote()['items']['next'][0]
        old=copy.deepcopy(self.client.list_records('mock','tbl_todo_items'))
        self.store.ingest_outbox([dict(operation_id='edit',operation_type='upsert',table=ITEMS,local_id='p',payload={'title':'updated','bag':'next','remoteVersion':item['remoteVersion']})])
        self.engine.process_all()
        original=self.client.list_records
        self.client.list_records=lambda app, table: old if table=='tbl_todo_items' else original(app,table)
        self.assertEqual(self.engine.pull_remote()['covered_operation_ids'],['create'])
        self.client.list_records=original
        self.assertEqual(self.engine.pull_remote()['covered_operation_ids'],['create','edit'])

    def test_default_cloud_interval_is_thirty_seconds(self):
        from sync.main import build_parser
        args=build_parser().parse_args(['run'])
        self.assertEqual(args.sync_interval,30)
        self.assertEqual(args.interval,2)
