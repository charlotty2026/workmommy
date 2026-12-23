# -*- coding: utf-8 -*-
"""Work妈咪 v0.1 —— 一人公司的数字部门（本地工作台）

纯 Python 标准库，零依赖。默认 http://127.0.0.1:3900

    python workbench/app.py

环境变量：
    PORT             默认 3900
    HOST             默认 127.0.0.1（本地版，别绑 0.0.0.0 暴露到公网）
    WORKMOMMY_DATA   数据目录，默认 ./data
    BUS_URL          总线地址，默认 http://127.0.0.1:3721
    BUS_TOKEN        总指挥在总线的 token（不给就读 ../bus/data/agents.json 的 director）

数据全是文件：
    org.json / tasks.json / conversation.json / approvals.json / board.json
"""
import json
import os
import re
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get('WORKMOMMY_DATA') or os.path.join(BASE, 'data')
PORT = int(os.environ.get('PORT', '3900'))
HOST = os.environ.get('HOST', '127.0.0.1')
BUS_URL = os.environ.get('BUS_URL', 'http://127.0.0.1:3721').rstrip('/')
INDEX_FILE = os.path.join(BASE, 'index.html')

ORG_FILE = os.path.join(DATA_DIR, 'org.json')
TASKS_FILE = os.path.join(DATA_DIR, 'tasks.json')
CONV_FILE = os.path.join(DATA_DIR, 'conversation.json')
APPROVALS_FILE = os.path.join(DATA_DIR, 'approvals.json')
BOARD_FILE = os.path.join(DATA_DIR, 'board.json')

STATUS_TODO, STATUS_DOING, STATUS_REVIEW, STATUS_DONE = '待办', '进行中', '待验收', '已完成'
PRIORITIES = ('高', '中', '低')

_lock = threading.RLock()

# 说人话 → 谁的规则路由（v0.1 内置三条规则；接上总指挥 Agent 后可换）
ROUTE_RULES = (
    (('审', '校对', '检查', '复核'), 'reviewer'),
    (('写', '稿', '文案', '文章', '初稿', '内容'), 'writer'),
)


# ─────────────────────────── 小工具 ───────────────────────────

def _fmt(ts):
    return datetime.fromtimestamp(ts).strftime('%m-%d %H:%M')


def _read_json(name, default):
    try:
        with open(os.path.join(DATA_DIR, name), encoding='utf-8-sig') as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def _write_json(name, obj):
    with _lock:
        os.makedirs(DATA_DIR, exist_ok=True)
        path = os.path.join(DATA_DIR, name)
        tmp = path + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(obj, f, ensure_ascii=False, indent=1)
            f.write('\n')
        os.replace(tmp, path)


def load_org():
    org = _read_json('org.json', [])
    return org if isinstance(org, list) else []


def load_tasks():
    return _read_json('tasks.json', [])


def load_conv():
    return _read_json('conversation.json', [])


def load_approvals():
    return _read_json('approvals.json', [])


def load_board():
    return _read_json('board.json', [])


def member_name(org, ident):
    for m in org:
        if m.get('id') == ident:
            return m.get('name') or ident
    return ident


def next_task_id(tasks):
    prefix = 'WM-' + datetime.now().strftime('%m%d') + '-'
    nums = []
    for t in tasks:
        tid = str(t.get('id', ''))
        if tid.startswith(prefix) and tid[len(prefix):].isdigit():
            nums.append(int(tid[len(prefix):]))
    return '%s%02d' % (prefix, (max(nums) if nums else 0) + 1)


def next_approval_id(approvals):
    prefix = 'AP-' + datetime.now().strftime('%m%d') + '-'
    nums = [int(a['id'][len(prefix):]) for a in approvals
            if str(a.get('id', '')).startswith(prefix) and str(a['id'])[len(prefix):].isdigit()]
    return '%s%02d' % (prefix, (max(nums) if nums else 0) + 1)


def append_conv(role, content, who=''):
    conv = load_conv()
    now = time.time()
    conv.append({'ts': now, 'time': _fmt(now), 'role': role, 'who': who, 'content': content})
    if len(conv) > 3000:
        conv = conv[-3000:]
    _write_json('conversation.json', conv)
    return conv[-1]


def _prog(task, who, kind, text):
    now = time.time()
    task.setdefault('progress', []).append(
        {'ts': now, 'time': _fmt(now), 'who': who, 'kind': kind, 'text': text})
    task['updated_ts'] = now


# ─────────────────────────── 总线（可选） ───────────────────────────

def _bus_token():
    if os.environ.get('BUS_TOKEN'):
        return os.environ['BUS_TOKEN']
    cand = os.path.join(BASE, '..', 'bus', 'data', 'agents.json')
    try:
        with open(cand, encoding='utf-8-sig') as f:
            return json.load(f).get('director', '')
    except (OSError, ValueError):
        return ''


def _bus_online():
    try:
        host = urllib.parse.urlsplit(BUS_URL).hostname or '127.0.0.1'
        port = urllib.parse.urlsplit(BUS_URL).port or 80
        s = socket.socket()
        s.settimeout(0.4)
        ok = s.connect_ex((host, port)) == 0
        s.close()
        return ok
    except OSError:
        return False


def _bus_send(to, content):
    """通过总线给某个员工发私信（POST /messages）。离线或没 token 就跳过。"""
    token = _bus_token()
    if not token or not _bus_online():
        return {'ok': False, 'error': 'bus offline or no token'}
    try:
        req = urllib.request.Request(
            BUS_URL + '/messages',
            json.dumps({'to': to, 'content': content}).encode(),
            {'Content-Type': 'application/json', 'Authorization': 'Bearer ' + token})
        with urllib.request.urlopen(req, timeout=5) as r:
            return json.loads(r.read().decode() or '{}')
    except (OSError, urllib.error.HTTPError, ValueError) as e:
        return {'ok': False, 'error': str(e)}


# ─────────────────────────── 业务 ───────────────────────────

def create_task(title, owner, priority='中', reporter='老板', note=''):
    org = load_org()
    if not any(m.get('id') == owner for m in org):
        raise ValueError('没有这个员工：%s' % owner)
    if priority not in PRIORITIES:
        priority = '中'
    tasks = load_tasks()
    now = time.time()
    task = {
        'id': next_task_id(tasks), 'title': (title or '').strip()[:120] or '（无标题）',
        'owner': owner, 'status': STATUS_TODO, 'priority': priority, 'reporter': reporter,
        'created': _fmt(now), 'created_ts': now, 'updated_ts': now, 'note': note, 'progress': [],
    }
    _prog(task, reporter, '建单', '建单，派给 %s' % member_name(org, owner))
    tasks.append(task)
    _write_json('tasks.json', tasks)
    return task


def _task_action(body):
    action = body.get('action')
    tasks = load_tasks()
    by = body.get('by') or '老板'
    if action == 'create':
        return {'ok': True, 'task': create_task(
            body.get('title', ''), body.get('owner', 'director'),
            body.get('priority', '中'), body.get('reporter') or by, body.get('note', ''))}
    task = next((t for t in tasks if t.get('id') == body.get('id')), None)
    if not task:
        return {'ok': False, 'error': 'task not found'}
    if action == 'claim':
        if task['status'] != STATUS_TODO:
            return {'ok': False, 'error': '只有待办能认领（现在是%s）' % task['status']}
        task['status'] = STATUS_DOING
        _prog(task, by, '认领', body.get('note') or '开始做')
    elif action == 'done':
        if task['status'] not in (STATUS_TODO, STATUS_DOING):
            return {'ok': False, 'error': '只有待办/进行中能交活（现在是%s）' % task['status']}
        task['status'] = STATUS_REVIEW
        _prog(task, by, '交活', body.get('result') or '交活')
    elif action == 'accept':
        if task['status'] != STATUS_REVIEW:
            return {'ok': False, 'error': '只有待验收能验收（现在是%s）' % task['status']}
        task['status'] = STATUS_DONE
        task['verified_by'] = by
        _prog(task, by, '验收', body.get('note') or '验收通过')
    elif action == 'reject':
        if task['status'] != STATUS_REVIEW:
            return {'ok': False, 'error': '只有待验收能驳回（现在是%s）' % task['status']}
        task['status'] = STATUS_DOING
        _prog(task, by, '驳回', body.get('note') or '驳回，返工')
    else:
        return {'ok': False, 'error': 'unknown action: %s' % action}
    _write_json('tasks.json', tasks)
    return {'ok': True, 'task': task}


def dispatch(text, by='老板'):
    """说人话派活：老板说一句 → 选人 → 建任务卡 → 总线私信 → 对话流留痕。"""
    text = (text or '').strip()
    if not text:
        raise ValueError('说点什么再派活')
    org = load_org()
    ids = [m.get('id') for m in org]
    owner = next((oid for kws, oid in ROUTE_RULES if any(k in text for k in kws)), None)
    if owner not in ids:
        owner = 'director' if 'director' in ids else (ids[0] if ids else '')
    task = create_task(text[:80], owner, reporter=by)
    append_conv('human', text, by)
    append_conv('assistant',
                '【派活】%s → %s：%s（完成后回复 [DONE] 开头的一行总结）'
                % (task['id'], member_name(org, owner), task['title']), '总指挥')
    sent = _bus_send(owner, '任务卡 %s：%s（完成后回复以 [DONE] 开头的一行总结）' % (task['id'], task['title']))
    return task, sent


def proactive(tasks, approvals):
    """待你处理：等验收 / 莫名没动静 / 等拍板。"""
    out = []
    now = time.time()
    for t in tasks:
        st = t.get('status')
        if st == STATUS_REVIEW:
            out.append({'kind': '验收', 'task': t['id'],
                        'text': '%s「%s」等验收' % (t['id'], str(t.get('title', ''))[:40])})
        elif st == STATUS_DOING and now - t.get('updated_ts', now) > 7200:
            out.append({'kind': '催促', 'task': t['id'],
                        'text': '%s「%s」超 2 小时没动静' % (t['id'], str(t.get('title', ''))[:40])})
        elif st == STATUS_TODO and now - t.get('created_ts', now) > 86400:
            out.append({'kind': '接手', 'task': t['id'],
                        'text': '%s「%s」超 24 小时没人接' % (t['id'], str(t.get('title', ''))[:40])})
    for a in approvals:
        if a.get('status') == '待拍板':
            out.append({'kind': '审批', 'id': a['id'], 'text': '待拍板：%s' % a.get('title', '')})
    return out


def stats(tasks, approvals):
    s = {STATUS_TODO: 0, STATUS_DOING: 0, STATUS_REVIEW: 0, STATUS_DONE: 0}
    for t in tasks:
        st = t.get('status')
        if st in s:
            s[st] += 1
    s['待拍板'] = sum(1 for a in approvals if a.get('status') == '待拍板')
    return s


def build_state():
    org = load_org()
    tasks = load_tasks()
    approvals = load_approvals()
    return {
        'ok': True, 'org': org, 'tasks': tasks, 'conv': load_conv()[-200:],
        'approvals': approvals, 'board': load_board()[-100:],
        'proactive': proactive(tasks, approvals), 'stats': stats(tasks, approvals),
        'now': _fmt(time.time()),
        'bus': {'url': BUS_URL, 'online': _bus_online()},
    }


def approval_action(body):
    action = body.get('action')
    approvals = load_approvals()
    by = body.get('by') or '老板'
    if action == 'create':
        title = (body.get('title') or '').strip()[:120]
        if not title:
            return {'ok': False, 'error': 'title required'}
        now = time.time()
        a = {'id': next_approval_id(approvals), 'title': title, 'detail': body.get('detail', ''),
             'status': '待拍板', 'created': _fmt(now), 'created_ts': now,
             'decided_by': '', 'decided_at': ''}
        approvals.append(a)
        _write_json('approvals.json', approvals)
        return {'ok': True, 'approval': a}
    if action == 'decide':
        a = next((x for x in approvals if x.get('id') == body.get('id')), None)
        if not a:
            return {'ok': False, 'error': 'approval not found'}
        if a.get('status') != '待拍板':
            return {'ok': False, 'error': '已拍过板了'}
        decision = body.get('decision')
        if decision not in ('approve', 'reject'):
            return {'ok': False, 'error': 'decision must be approve|reject'}
        a['status'] = '已批准' if decision == 'approve' else '已驳回'
        a['decided_by'] = by
        a['decided_at'] = _fmt(time.time())
        _write_json('approvals.json', approvals)
        return {'ok': True, 'approval': a}
    return {'ok': False, 'error': 'unknown action: %s' % action}


def org_action(body):
    action = body.get('action')
    org = load_org()
    if action == 'add':
        m = body.get('member') or {}
        mid = (m.get('id') or '').strip()
        if not mid or any(x.get('id') == mid for x in org):
            return {'ok': False, 'error': 'id 缺失或已存在'}
        org.append({'id': mid, 'name': m.get('name') or mid, 'dept': m.get('dept', ''),
                    'role': m.get('role', ''), 'duties': m.get('duties', ''),
                    'status': m.get('status', '在职'), 'report_to': m.get('report_to', '')})
    elif action == 'update':
        m = body.get('member') or {}
        cur = next((x for x in org if x.get('id') == m.get('id')), None)
        if not cur:
            return {'ok': False, 'error': 'member not found'}
        for k in ('name', 'dept', 'role', 'duties', 'status', 'report_to'):
            if k in m:
                cur[k] = m[k]
    else:
        return {'ok': False, 'error': 'unknown action: %s' % action}
    _write_json('org.json', org)
    return {'ok': True, 'org': org}


# ─────────────────────────── HTTP ───────────────────────────

class Handler(BaseHTTPRequestHandler):
    def _json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        try:
            n = int(self.headers.get('Content-Length') or 0)
        except ValueError:
            n = 0
        if n <= 0 or n > 1024 * 1024:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode('utf-8') or '{}') or {}
        except ValueError:
            return {}

    def do_GET(self):
        try:
            path = urllib.parse.urlsplit(self.path).path
            if path in ('/', '/index.html'):
                with open(INDEX_FILE, 'rb') as f:
                    body = f.read()
                self.send_response(200)
                self.send_header('Content-Type', 'text/html; charset=utf-8')
                self.send_header('Cache-Control', 'no-store')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif path == '/api/state':
                self._json(build_state())
            elif path == '/api/health':
                self._json({'ok': True})
            else:
                self._json({'ok': False, 'error': 'not found'}, 404)
        except Exception as e:  # noqa: BLE001
            self._json({'ok': False, 'error': '%s: %s' % (type(e).__name__, e)}, 500)

    def do_POST(self):
        try:
            path = urllib.parse.urlsplit(self.path).path
            body = self._body()
            if path == '/api/task':
                self._json(_task_action(body))
            elif path == '/api/dispatch':
                task, sent = dispatch(body.get('text', ''), body.get('by') or '老板')
                self._json({'ok': True, 'task': task, 'bus': sent})
            elif path == '/api/conv':
                text = str(body.get('content', '')).strip()
                if not text:
                    self._json({'ok': False, 'error': 'content required'})
                    return
                entry = append_conv(body.get('role') or 'human', text, body.get('who') or '老板')
                self._json({'ok': True, 'entry': entry})
            elif path == '/api/board':
                title = str(body.get('title', '')).strip()
                if not title:
                    self._json({'ok': False, 'error': 'title required'})
                    return
                board = load_board()
                now = time.time()
                item = {'ts': now, 'time': _fmt(now), 'title': title[:120],
                        'content': str(body.get('content', ''))[:2000], 'by': body.get('by') or '老板'}
                board.append(item)
                _write_json('board.json', board)
                self._json({'ok': True, 'item': item})
            elif path == '/api/approval':
                self._json(approval_action(body))
            elif path == '/api/org':
                self._json(org_action(body))
            else:
                self._json({'ok': False, 'error': 'not found'}, 404)
        except ValueError as e:
            self._json({'ok': False, 'error': str(e)}, 400)
        except Exception as e:  # noqa: BLE001
            self._json({'ok': False, 'error': '%s: %s' % (type(e).__name__, e)}, 500)

    def log_message(self, format, *args):  # noqa: A002
        pass


def main():
    for name, default in (('org.json', []), ('tasks.json', []), ('conversation.json', []),
                          ('approvals.json', []), ('board.json', [])):
        p = os.path.join(DATA_DIR, name)
        if not os.path.exists(p):
            _write_json(name, default)
    print('Work妈咪 v0.1 -> http://%s:%d  (data: %s)' % (HOST, PORT, DATA_DIR), flush=True)
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()


if __name__ == '__main__':
    main()
