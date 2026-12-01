#!/usr/bin/env python3
"""中转仓保守 GC：只删 selftest/segtest 测试占位，真实消息一条不动。

规矩（用户定的）：消息全追加、不覆盖。所以这里不碰：
  - model/inbox / model/outbox 里不带测试前缀的真实请求与回执
  - events/ 事件流水（审计账本）
  - debug/pending.json / ring.json / devlog/ 日志
  - push/ 里我主动发的消息
  - brain/ 状态、队列、精准回执

只清：
  - model/inbox|outbox 里 selftest* / segtest* 前缀的成对文件
  - 内容为空的 .json 占位（不含上面任何受保护目录）
删除走 GitHub Contents DELETE，带 sha；删了什么写进 events/ 流水，可追溯。
本机每天跑一次即可，仓侧 Actions 也挂了同一份。
"""
import sys
import time

sys.path.insert(0, '/data/workspace/relay_daemon')
import relay_watch as rw

TEST_PREFIX = ('selftest', 'segtest')
PROTECTED = ('events/', 'brain/', 'devlog/', 'push/', 'debug/', 'notes/', 'frames/', 'tools/')


def delete(path, sha, why):
    body = {'message': 'gc: ' + why, 'sha': sha, 'branch': rw.BRANCH}
    code, _ = rw.api(path, 'DELETE', body)
    return code in (200, 201)


def main():
    removed = []
    for folder in ('model/inbox', 'model/outbox'):
        code, listing = rw.api(folder)
        if code != 200 or not isinstance(listing, list):
            continue
        for x in listing:
            name = x['name']
            if not name.endswith('.json'):
                continue
            if not name.startswith(TEST_PREFIX):
                continue
            path = folder + '/' + name
            c, meta = rw.api(path)
            if c != 200 or not isinstance(meta, dict) or not meta.get('sha'):
                continue
            if delete(path, meta['sha'], 'test placeholder ' + name):
                removed.append(path)

    if removed:
        rw.append_event({
            't': int(time.time()), 'by': 'gc', 'kind': 'gc',
            'note': '清理测试占位 ' + str(len(removed)) + ' 个：' + ', '.join(removed[:12]),
        })
    print('gc: 删除', len(removed), '个测试占位；真实消息/流水/日志一条未动')
    return 0


if __name__ == '__main__':
    sys.exit(main())
