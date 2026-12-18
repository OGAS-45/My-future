import json
import unittest
import urllib.error
from unittest.mock import patch
from io import BytesIO
from sync.feishu import FeishuClient, FeishuError

class TransportTests(unittest.TestCase):
    def test_expired_token_in_http_error_refreshes_once(self):
        client = FeishuClient('fake', 'secret-test')
        responses = iter([FeishuError('expired', code=99991663, http_status=400), {'code':0,'data':{}}])
        refreshes = []
        def auth(_):
            value = next(responses)
            if isinstance(value, Exception): raise value
            return value
        client._auth_request = auth
        client.get_tenant_access_token = lambda force=False: refreshes.append(force)
        self.assertEqual(client._api('GET','/fake')['code'], 0)
        self.assertEqual(refreshes,[True])

    def test_field_and_record_pagination(self):
        client = FeishuClient('fake', 'secret-test')
        for method in (client.list_fields, client.list_records):
            calls=[]
            def api(_, __, params=None):
                calls.append(params)
                return {'data':{'items':[{'id':len(calls)}], 'has_more':len(calls)==1, 'page_token':'next'}}
            client._api=api
            self.assertEqual(len(method('mock','table')),2)
            self.assertEqual(calls[1]['page_token'],'next')

    def test_error_message_redacts_credentials(self):
        client = FeishuClient('fake','secret-test')
        client._tenant_token='token-test'
        self.assertNotIn('secret-test',client._safe_message('secret-test token-test'))
        self.assertNotIn('token-test',client._safe_message('secret-test token-test'))

    def test_incomplete_pagination_never_becomes_a_complete_snapshot(self):
        client = FeishuClient('fake', 'secret-test')
        client._api = lambda *args, **kwargs: {'data': {'items': [], 'has_more': True}}
        for method in (client.list_tables, client.list_fields, client.list_records):
            with self.assertRaises(FeishuError):
                method('mock', *([] if method == client.list_tables else ['table']))
