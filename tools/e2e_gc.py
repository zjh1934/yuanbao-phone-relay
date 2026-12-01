#!/usr/bin/env python3
"""v0.9 三端对齐端到端验证（真实中转仓，只新建测试数据、只删测试数据）。

跑法：配额恢复后 python3 e2e_gc.py
"""
import sys, json, time, os, tempfile, importlib.util
sys.path.insert(0, '/data/workspace/relay_daemon')
import relay_watch as rw

TS = int(time.time())
TID = 'selftest-gc-%d' % TS
RID = 'selftest-gcrid-%d' % TS
KEEP = 'a01ccee8-bbea-411d-a2d9-19ae31a04790'  # 真实在跑的对话，必须无损

# 造测试数据之前先记下真实对话，写一份「不含测试 tid」的 APP 存活快照
real = rw.known_tids() | {KEEP}
had_convos = rw.read_text(rw.CONVOS)[0] is not None
snap = json.dumps({'ts': TS, 'by': 'mika-app', 'alive': sorted(real)}, ensure_ascii=False)
print('=== ① 模拟 APP 写存活快照（%d 个真实对话）===' % len(real))
if not had_convos:
    print('  ', rw.put_new(rw.CONVOS, snap, 'selftest: APP 存活快照'))
else:
    print('  仓里已有 APP 快照，跳过（改用墓碑路径）')

paths = [
    ('model/inbox/%s.json' % RID, {'id': RID, 'ts': TS, 'thread': TID, 'selftest': True,
                                   'system': 'You are Mika, the user\'s personal assistant',
                                   'messages': [{'role': 'User', 'parts': [{'type': 'text', 'text': '测试'}]}],
                                   'tools': [{'name': 'phone_launch_app', 'description': '', 'schema': '{}'}]}),
    ('model/outbox/%s.json' % RID, {'parts': [{'type': 'text', 'text': 'ok'}]}),
    ('threads/%s/next_round.json' % TID, {'rid': RID, 'thread': TID, 'system': 'x', 'tools': []}),
    ('threads/%s/answers/%s.json' % (TID, RID), {'rid': RID, 'parts': []}),
    ('threads/%s/stream/%s/001.json' % (TID, RID), {'text': '一段'}),
    ('work/claims/%s.json' % TID, {'by': 'desk-selftest', 'thread': TID}),
    ('work/invites/%s.json' % TID, {'tid': TID}),
    ('push/invite-%s.json' % TID, {'thread': TID, 'kind': 'invite'}),
    ('brain/rounds/%s.json' % RID, {'rid': RID}),
    ('work/consumed/%s.json' % RID, {}),
    ('model/stream/%s/001.json' % RID, {'text': 's'}),
    ('work/tombstones/%s.json' % TID, {'tid': TID, 'by': 'mika-app', 'reason': 'conversation_deleted'}),
]

print('\n=== ② 造一个「已被删掉」的 Mika 对话 ===')
for p, o in paths:
    print('  ', rw.put_new(p, json.dumps(o, ensure_ascii=False), 'selftest gc'), p)

print('\n=== ③ 触发 GC ===')
n = rw.gc_once(force=True)
print('  删掉文件数:', n)

print('\n=== ④ 验证测试 tid 全清 ===')
left = [p for p, _ in paths if rw.read_text(p)[0]]
print('  残留:', left or '（无）')
assert not left, '没清干净：%s' % left
assert n >= 8, '删得太少，GC 没跑全：%d' % n

print('\n=== ⑤ 验证真实对话无损 ===')
c, l = rw.api(rw.THREADS)
names = [x['name'] for x in l if isinstance(l, list) and x.get('type') == 'dir']
print('  threads 里含 KEEP?', KEEP in names)
assert KEEP in names
c, l = rw.api(rw.CLAIMS)
print('  claims 还剩:', [x['name'] for x in l if isinstance(l, list) and x['name'].endswith('.json')])
log, _ = rw.read_text(rw.GC_LOG)
print('  gc-log 尾:', (log or '').strip().splitlines()[-1:] or '(无)')

print('\n=== ⑥ desk.py 拒绝已删 tid ===')
spec = importlib.util.spec_from_file_location('desk', '/data/workspace/relay_daemon/desk.py')
d = importlib.util.module_from_spec(spec); spec.loader.exec_module(d)
os.chdir(tempfile.mkdtemp())
d.TOKEN = rw.TOKEN
d.cmd_join(TID)   # 快照里没有它 → 应拒绝

print('\n=== ⑦ 清理测试痕迹（快照 / gc-log 里的测试行）===')
if not had_convos:
    print('  删模拟快照:', rw._delete(rw.CONVOS))
g, _ = rw.read_text(rw.GC_LOG)
if g:
    keep = [ln for ln in g.splitlines() if ln.strip() and TID not in ln]
    rw.put_if_changed(rw.GC_LOG, '\n'.join(keep) + ('\n' if keep else ''), 'selftest cleanup')
print('  完成')

print('\n✓ 三端对齐端到端通过')
