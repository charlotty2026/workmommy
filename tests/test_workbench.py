# -*- coding: utf-8 -*-
"""冒烟测试：起一个临时工作台实例，把 建单→认领→交活→验收 和 审批 走一遍。

    python tests/test_workbench.py

只用标准库；不碰仓库里的 demo 数据（复制一份到临时目录跑）。
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP = os.path.join(ROOT, 'workbench', 'app.py')
DATA = os.path.join(ROOT, 'workbench', 'data')


def free_port():
    s = socket.socket()
    s.bind(('127.0.0.1', 0))
    p = s.getsockname()[1]
    s.close()
    return p


class WorkbenchSmoke(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix='wmtest_')
        cls.data = os.path.join(cls.tmp, 'data')
        shutil.copytree(DATA, cls.data)
        cls.port = free_port()
        env = dict(os.environ, PORT=str(cls.port), WORKMOMMY_DATA=cls.data,
                   BUS_URL='http://127.0.0.1:1',  # 关掉总线，纯本地
                   HOST='127.0.0.1')
        cls.proc = subprocess.Popen([sys.executable, APP], env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        cls.base = 'http://127.0.0.1:%d' % cls.port
        for _ in range(50):
            try:
                urllib.request.urlopen(cls.base + '/api/health', timeout=1).read()
                break
            except Exception:
                time.sleep(0.2)
        else:
            raise RuntimeError('workbench did not start')

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        try:
            cls.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.proc.kill()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def get(self, path):
        return json.loads(urllib.request.urlopen(self.base + path, timeout=5).read().decode())

    def post(self, path, obj):
        req = urllib.request.Request(
            self.base + path, json.dumps(obj, ensure_ascii=False).encode('utf-8'),
            {'Content-Type': 'application/json'})
        return json.loads(urllib.request.urlopen(req, timeout=5).read().decode())

    def test_state(self):
        s = self.get('/api/state')
        self.assertTrue(s['ok'])
        self.assertEqual(len(s['org']), 3)
        self.assertIn('待办', s['stats'])

    def test_task_flow(self):
        r = self.post('/api/task', {'action': 'create', 'title': '写一条测试任务',
                                    'owner': 'writer', 'by': '老板'})
        self.assertTrue(r['ok'])
        tid = r['task']['id']
        self.assertEqual(r['task']['status'], '待办')
        self.assertEqual(self.post('/api/task', {'action': 'claim', 'id': tid, 'by': 'writer'})['task']['status'], '进行中')
        self.assertEqual(self.post('/api/task', {'action': 'done', 'id': tid, 'by': 'writer',
                                                 'result': '[DONE] 交活'})['task']['status'], '待验收')
        r = self.post('/api/task', {'action': 'accept', 'id': tid, 'by': '老板'})
        self.assertEqual(r['task']['status'], '已完成')
        self.assertEqual(r['task']['verified_by'], '老板')

    def test_approval(self):
        r = self.post('/api/approval', {'action': 'create', 'title': '发一份对外报价'})
        self.assertTrue(r['ok'])
        aid = r['approval']['id']
        r = self.post('/api/approval', {'action': 'decide', 'id': aid, 'decision': 'approve', 'by': '老板'})
        self.assertEqual(r['approval']['status'], '已批准')

    def test_dispatch(self):
        r = self.post('/api/dispatch', {'text': '写一篇稿子', 'by': '老板'})
        self.assertTrue(r['ok'])
        self.assertEqual(r['task']['owner'], 'writer')
        self.assertFalse(r['bus'].get('ok'))  # 总线没开


if __name__ == '__main__':
    unittest.main(verbosity=2)
