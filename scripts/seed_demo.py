# -*- coding: utf-8 -*-
"""生成一份 demo 数据（3 个示例员工 + 4 张任务卡 + 1 条待拍板）。

    python scripts/seed_demo.py            # 写入 workbench/data/
    python scripts/seed_demo.py --force    # 覆盖已有 data 文件

数据文件：workbench/data/{org,tasks,conversation,approvals,board}.json
"""
import argparse
import json
import os
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(HERE, '..', 'workbench', 'data')


def fmt(ts):
    return datetime.fromtimestamp(ts).strftime('%m-%d %H:%M')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--force', action='store_true')
    a = ap.parse_args()
    os.makedirs(DATA_DIR, exist_ok=True)
    targets = ['org.json', 'tasks.json', 'conversation.json', 'approvals.json', 'board.json']
    if not a.force and any(os.path.exists(os.path.join(DATA_DIR, n)) for n in targets):
        print('data 文件已存在；要覆盖请加 --force')
        return

    now = time.time()
    day = datetime.now().strftime('%m%d')
    tid = lambda n: 'WM-%s-%02d' % (day, n)

    org = [
        {'id': 'director', 'name': '总指挥', 'dept': '管理层', 'role': '总指挥',
         'duties': '拆任务、派活、汇总进度', 'status': '在职', 'report_to': ''},
        {'id': 'writer', 'name': '写手', 'dept': '内容部', 'role': '主笔',
         'duties': '按任务卡交付初稿，回 [DONE]', 'status': '在职', 'report_to': 'director'},
        {'id': 'reviewer', 'name': '审核', 'dept': '内容部', 'role': '审稿',
         'duties': '审稿，出修改意见', 'status': '在职', 'report_to': 'director'},
    ]

    t1 = now - 5400
    t2 = now - 3600
    t3 = now - 1800
    t4 = now - 86400 - 3600
    tasks = [
        {'id': tid(1), 'title': '写一篇《一个人怎么管 5 个 AI 员工》初稿', 'owner': 'writer',
         'status': '进行中', 'priority': '高', 'reporter': '老板', 'created': fmt(t1),
         'created_ts': t1, 'updated_ts': t2, 'note': '',
         'progress': [
             {'ts': t1, 'time': fmt(t1), 'who': '老板', 'kind': '建单', 'text': '建单，派给 写手'},
             {'ts': t2, 'time': fmt(t2), 'who': 'writer', 'kind': '认领', 'text': '开始写，先列大纲'}]},
        {'id': tid(2), 'title': '审一下上周的公众号初稿', 'owner': 'reviewer',
         'status': '待验收', 'priority': '中', 'reporter': '老板', 'created': fmt(t2),
         'created_ts': t2, 'updated_ts': t3, 'note': '',
         'progress': [
             {'ts': t2, 'time': fmt(t2), 'who': '老板', 'kind': '建单', 'text': '建单，派给 审核'},
             {'ts': t3, 'time': fmt(t3), 'who': 'reviewer', 'kind': '交活',
              'text': '[DONE] 审完了：3 处建议，第 2 段开头太绕'}]},
        {'id': tid(3), 'title': '整理本周客户跟进清单', 'owner': 'director',
         'status': '待办', 'priority': '低', 'reporter': '老板', 'created': fmt(t3),
         'created_ts': t3, 'updated_ts': t3, 'note': '',
         'progress': [
             {'ts': t3, 'time': fmt(t3), 'who': '老板', 'kind': '建单', 'text': '建单，派给 总指挥'}]},
        {'id': tid(4), 'title': '给新客户发一份报价单（对外发送）', 'owner': 'director',
         'status': '已完成', 'priority': '中', 'reporter': '老板', 'created': fmt(t4),
         'created_ts': t4, 'updated_ts': t4 + 1800, 'note': '', 'verified_by': '老板',
         'progress': [
             {'ts': t4, 'time': fmt(t4), 'who': '老板', 'kind': '建单', 'text': '建单，派给 总指挥'},
             {'ts': t4 + 1800, 'time': fmt(t4 + 1800), 'who': '老板', 'kind': '验收', 'text': '验收通过'}]},
    ]

    conv = [
        {'ts': t1, 'time': fmt(t1), 'role': 'human', 'who': '老板',
         'content': '写一篇《一个人怎么管 5 个 AI 员工》初稿'},
        {'ts': t1 + 1, 'time': fmt(t1 + 1), 'role': 'assistant', 'who': '总指挥',
         'content': '【派活】%s → 写手：写一篇《一个人怎么管 5 个 AI 员工》初稿（完成后回复 [DONE] 开头的一行总结）' % tid(1)},
        {'ts': t3, 'time': fmt(t3), 'role': 'assistant', 'who': '审核',
         'content': '[DONE] 审完了：3 处建议，第 2 段开头太绕'},
    ]

    approvals = [
        {'id': 'AP-%s-01' % day, 'title': '给新客户发一份报价单',
         'detail': '对外发送、不可撤回。批准后由总指挥执行。', 'status': '待拍板',
         'created': fmt(t2), 'created_ts': t2, 'decided_by': '', 'decided_at': ''},
    ]

    board = [
        {'ts': t4, 'time': fmt(t4), 'title': '本周交付：报价单已发', 'by': '总指挥',
         'content': '对外发送这类事，进审批箱人批之后才动。'},
        {'ts': t2, 'time': fmt(t2), 'title': 'tips：验收只能人来点', 'by': '系统',
         'content': 'Agent 交活只会把卡挪到「待验收」，最后那一下必须你点。'},
    ]

    def dump(name, obj):
        with open(os.path.join(DATA_DIR, name), 'w', encoding='utf-8') as f:
            json.dump(obj, f, ensure_ascii=False, indent=1)
            f.write('\n')

    dump('org.json', org)
    dump('tasks.json', tasks)
    dump('conversation.json', conv)
    dump('approvals.json', approvals)
    dump('board.json', board)
    print('demo data ->', DATA_DIR)


if __name__ == '__main__':
    main()
