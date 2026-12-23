# -*- coding: utf-8 -*-
"""示例员工 worker（默认扮演「写手」）。

轮询总线收信 → 收到任务卡就去工作台认领+交活 → 回总线 [DONE]。

用法:
    python bus/workers/demo_worker.py              # 默认 worker id=writer
    python bus/workers/demo_worker.py --id reviewer
环境变量:
    BUS_URL        默认 http://127.0.0.1:3721/mcp
    BUS_TOKEN      不给就从 ../data/agents.json 里按 --id 取
    WORKBENCH_URL  默认 http://127.0.0.1:3900
"""
import argparse
import json
import os
import re
import time
import urllib.request

from bus_client import Bus

HERE = os.path.dirname(os.path.abspath(__file__))
BUS_DATA = os.path.join(HERE, '..', 'data')
BUS_URL = os.environ.get('BUS_URL', 'http://127.0.0.1:3721/mcp')
WORKBENCH = os.environ.get('WORKBENCH_URL', 'http://127.0.0.1:3900').rstrip('/')
TASK_ID = re.compile(r'WM-\d{4}-\d{2}')


def log(msg):
    print('[worker %s] %s' % (time.strftime('%H:%M:%S'), msg), flush=True)


def load_token(agent_id):
    if os.environ.get('BUS_TOKEN'):
        return os.environ['BUS_TOKEN']
    with open(os.path.join(BUS_DATA, 'agents.json'), encoding='utf-8') as f:
        return json.load(f)[agent_id]


def wb_post(path, payload):
    req = urllib.request.Request(
        WORKBENCH + path, json.dumps(payload).encode(),
        {'Content-Type': 'application/json'})
    try:
        return json.loads(urllib.request.urlopen(req, timeout=10).read().decode())
    except Exception as e:
        return {'ok': False, 'error': str(e)}


def handle(bus, me, msg):
    """一条消息的处理：有任务号就认领+交活，否则只回一句话。"""
    content = str(msg.get('content', ''))
    frm = msg.get('from', 'director')
    m = TASK_ID.search(content)
    if not m:
        bus.send(frm, '[收到] %s' % content[:60])
        return
    tid = m.group(0)
    wb_post('/api/task', {'action': 'claim', 'id': tid, 'by': me})
    # 这里换成你的真活：写稿 / 审稿 / 调模型 / 跑脚本
    result = '[DONE] %s 已交付（示例产物：一句话结果）' % tid
    wb_post('/api/task', {'action': 'done', 'id': tid, 'by': me, 'result': result})
    bus.send(frm, result)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--id', default='writer')
    ap.add_argument('--interval', type=float, default=3.0)
    a = ap.parse_args()

    bus = Bus(BUS_URL, load_token(a.id), client_name='demo-' + a.id)
    log('started id=%s bus=%s' % (a.id, BUS_URL))
    while True:
        try:
            bus.heartbeat()
            msgs = bus.read()
            if msgs:
                bus.mark_read([x.get('id') for x in msgs])
                for msg in msgs:
                    log('← %s: %s' % (msg.get('from'), str(msg.get('content'))[:80]))
                    handle(bus, a.id, msg)
        except Exception as e:
            log('loop error: %s %s' % (type(e).__name__, e))
        time.sleep(a.interval)


if __name__ == '__main__':
    main()
