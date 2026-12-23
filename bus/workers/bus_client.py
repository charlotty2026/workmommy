# -*- coding: utf-8 -*-
"""最小 MCP 总线客户端（纯标准库）——给示例 worker 用。

总线是 MCP Streamable HTTP：先 initialize 拿 Mcp-Session-Id，再 tools/call。
"""
import json
import urllib.error
import urllib.request


class Bus:
    def __init__(self, url, token, client_name='worker'):
        self.url = url
        self.token = token
        self.client_name = client_name
        self.sid = None
        self._init()

    def _init(self):
        payload = {
            'jsonrpc': '2.0', 'id': 1, 'method': 'initialize',
            'params': {'protocolVersion': '2025-03-26', 'capabilities': {},
                       'clientInfo': {'name': self.client_name, 'version': '0.1'}},
        }
        req = urllib.request.Request(
            self.url, json.dumps(payload).encode(),
            {'Content-Type': 'application/json',
             'Authorization': 'Bearer ' + self.token})
        r = urllib.request.urlopen(req, timeout=10)
        self.sid = r.headers.get('Mcp-Session-Id')

    def call(self, name, args=None):
        for attempt in (1, 2):
            try:
                payload = {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call',
                           'params': {'name': name, 'arguments': args or {}}}
                req = urllib.request.Request(
                    self.url, json.dumps(payload).encode(),
                    {'Content-Type': 'application/json',
                     'Authorization': 'Bearer ' + self.token,
                     'Mcp-Session-Id': self.sid or ''})
                return json.loads(urllib.request.urlopen(req, timeout=15).read().decode())
            except urllib.error.HTTPError as e:
                if e.code == 404 and attempt == 1:
                    self._init()
                else:
                    raise
        return None

    @staticmethod
    def texts(resp):
        out = []
        for c in (resp or {}).get('result', {}).get('content', []):
            if c.get('type') == 'text':
                out.append(c.get('text', ''))
        return out

    def read(self):
        """返回未读消息 list"""
        msgs = []
        for t in self.texts(self.call('read_messages')):
            try:
                data = json.loads(t)
            except Exception:
                continue
            if isinstance(data, list):
                msgs.extend(data)
            elif isinstance(data, dict):
                msgs.extend(data.get('messages', []))
        return msgs

    def mark_read(self, ids):
        return self.call('mark_read', {'ids': ids})

    def send(self, to, content):
        return self.call('send_message', {'to': to, 'content': content})

    def heartbeat(self):
        return self.call('heartbeat', {})
