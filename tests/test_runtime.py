"""Real process/HTTP/disk tests against an isolated, local fake Feishu server."""
import contextlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from sync.feishu import MockFeishuClient


class RuntimeTests(unittest.TestCase):
    def test_response_loss_kill_restart_replay_pull_and_single_instance(self):
        remote = MockFeishuClient()
        lost = [False]
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_): pass
            def reply(self, body, status=200):
                raw = json.dumps(body).encode()
                self.send_response(status); self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw))); self.end_headers(); self.wfile.write(raw)
            def do_GET(self):
                bits = self.path.split('?')[0].split('/')
                if bits[-1] == 'tables':
                    items = remote.list_tables('mock')
                elif bits[-1] == 'records':
                    items = remote.list_records('mock', bits[-2])
                else:
                    return self.reply({'code': 404}, 404)
                self.reply({'code': 0, 'data': {'items': items, 'has_more': False}})
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                if self.path.endswith('/internal'):
                    return self.reply({'code': 0, 'tenant_access_token': 'local-test-token'})
                table = self.path.split('/')[-2]
                record = remote.create_record('mock', table, body['fields'])
                if not lost[0]:
                    lost[0] = True
                    return self.reply({'code': 500, 'msg': 'response lost after commit'}, 503)
                self.reply({'code': 0, 'data': {'record': {'record_id': record}}})
            def do_PUT(self):
                body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                bits = self.path.split('/')
                remote.update_record('mock', bits[-3], bits[-1], body['fields'])
                self.reply({'code': 0})

        httpd = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        worker = threading.Thread(target=httpd.serve_forever, daemon=True); worker.start()
        def request(url, body=None):
            req = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None,
                                         headers={'Content-Type': 'application/json'})
            with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=2) as res: return json.load(res)
        def until(fn, timeout=12):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                try:
                    value = fn()
                    if value: return value
                except (OSError, KeyError, urllib.error.URLError) as exc:
                    if hasattr(exc, 'close'): exc.close()
                time.sleep(.05)
            self.fail('isolated process did not reach expected state')
        root = Path(__file__).resolve().parents[1]
        proc = None
        try:
            with tempfile.TemporaryDirectory() as tmp:
                data_dir = Path(tmp) / 'data'; config = Path(tmp) / 'feishu.yaml'
                config.write_text(f'app_id: fake\napp_secret: fake-only\napp_token: mock\napi_base: http://127.0.0.1:{httpd.server_port}\n')
                config.chmod(0o600)
                with contextlib.closing(socket.socket()) as sock:
                    sock.bind(('127.0.0.1', 0)); port = sock.getsockname()[1]
                base = f'http://127.0.0.1:{port}'
                args = [sys.executable, '-m', 'sync.main', 'run', '--data-dir', str(data_dir), '--config', str(config), '--port', str(port), '--interval', '.2', '--sync-interval', '30']
                def launch():
                    return subprocess.Popen(args, cwd=root, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                proc = launch()
                until(lambda: request(base+'/api/status').get('remote_snapshot'))
                operations = [
                    dict(operation_id='create', operation_type='upsert', table='todo_事项', local_id='p', payload={'bag':'project','title':'created'}, created_at='2099'),
                    dict(operation_id='block', operation_type='upsert_block', table='todo_小块', local_id='b', payload={'parent_local_id':'p','content':'child','ordered':True,'sort':1}, created_at='1999'),
                    dict(operation_id='update', operation_type='upsert', table='todo_事项', local_id='p', payload={'bag':'project','title':'updated'}, created_at='1998'),
                    dict(operation_id='archive', operation_type='archive', table='todo_事项', local_id='p', payload={}, created_at='1997'),
                ]
                request(base+'/api/queue', {'outbox':operations})
                time.sleep(.25)
                self.assertEqual(len(remote.tables['tbl_todo_items']['records']),0, 'queue arrival must not bypass the automatic interval')
                request(base+'/api/sync', {})
                until(lambda: request(base+'/api/status')['status']['retrying_count'] == 1)
                self.assertEqual(len(remote.tables['tbl_todo_items']['records']), 1)
                # Force-kill after remote commit but before successful acknowledgement.
                proc.kill(); proc.communicate(timeout=5)
                proc = launch()
                until(lambda: request(base+'/api/status')['status']['pending_count'] == 4)
                # once must not become a second remote writer.
                result = subprocess.run([sys.executable,'-m','sync.main','once','--simulate','--data-dir',str(data_dir)], cwd=root, capture_output=True, timeout=5)
                self.assertEqual(result.returncode, 1)
                request(base+'/api/retry', {})
                until(lambda: len(request(base+'/api/status')['synced_operation_ids']) == 4)
                self.assertEqual(len(remote.tables['tbl_todo_items']['records']), 1)
                self.assertEqual(len(remote.tables['tbl_todo_blocks']['records']), 1)
                self.assertEqual(next(iter(remote.tables['tbl_todo_items']['records'].values()))['状态'], '已归档')
                # Re-post after receipt loss cannot create another queue entry.
                request(base+'/api/queue', {'outbox':operations})
                self.assertEqual(request(base+'/api/status')['status']['done_count'], 4)
                remote_id = remote.create_record('mock', 'tbl_todo_items', {'标题':'manual','袋子':'Maybe','本地ID':'manual'})
                request(base+'/api/sync', {})
                until(lambda: len(request(base+'/api/status')['remote_snapshot']['items']['maybe']) == 1)
                displayed = request(base+'/api/status')['remote_snapshot']['items']['maybe'][0]
                remote.update_record('mock','tbl_todo_items',remote_id,{'标题':'edited in Feishu'})
                request(base+'/api/queue', {'outbox':[dict(operation_id='stale-remote-edit',operation_type='upsert',table='todo_事项',local_id='manual',payload={'bag':'maybe','title':'stale browser','remoteVersion':displayed['remoteVersion']})]})
                request(base+'/api/sync', {})
                until(lambda: len(request(base+'/api/status')['remote_snapshot']['conflicted_operations']) == 1)
                self.assertEqual(remote.tables['tbl_todo_items']['records'][remote_id]['标题'],'edited in Feishu')
                self.assertEqual(request(base+'/api/status')['status']['pending_count'],0)
                remote.tables['tbl_todo_items']['records'].pop(remote_id)
                request(base+'/api/sync', {})
                until(lambda: len(request(base+'/api/status')['remote_snapshot']['items']['maybe']) == 0)
                # No focus, click or /api/sync request: the real 30-second timer
                # must pull an external edit by itself.
                remote.create_record('mock','tbl_todo_items',{'标题':'automatic refresh','袋子':'Maybe','本地ID':'automatic'})
                until(lambda: len(request(base+'/api/status')['remote_snapshot']['items']['maybe']) == 1, timeout=40)
                proc.terminate(); stderr = proc.communicate(timeout=5)[1]
                self.assertEqual(proc.returncode, 0, stderr)
                self.assertNotIn(b'fake-only', stderr)
        finally:
            if proc and proc.poll() is None: proc.kill(); proc.communicate(timeout=5)
            httpd.shutdown(); httpd.server_close(); worker.join()
