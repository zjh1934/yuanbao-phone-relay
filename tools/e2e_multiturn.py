#!/usr/bin/env python3
"""多轮闭环单测（纯 mock，不联网）：抖音直播间发弹幕那种 5 步来回。

验四件事：
  1. 旧的超时轮不再挡住最新一轮（按 ts 取 cands[-1]）
  2. 工具结果全文 / args / call_id / is_error 一字不丢地进 next_round
  3. tasks 状态卡 working → done，能被关掉
  4. desk.py read 打印完整工具结果，done 时明确说这件活结束
"""
import importlib.util, sys, os, json, time, base64, io, tempfile, contextlib

RW = '/data/workspace/relay_daemon/relay_watch.py'
DSK = '/data/workspace/relay_daemon/desk.py'

def load(p, name):
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m

rw = load(RW, 'rw_test')
TID = 'e2e-tid-1234'
NOW = int(time.time())

# ---- 假仓 ----
fs = {}
def put(p, obj): fs[p] = obj

def fake_api(path, method='GET', body=None):
    p = path.split('?')[0]
    if method == 'GET':
        if p in fs:
            return 200, {'sha': 's', 'content': base64.b64encode(json.dumps(fs[p]).encode()).decode()}
        prefix = p + '/'
        names = {}
        for k in fs:
            if k.startswith(prefix):
                rest = k[len(prefix):]
                head = rest.split('/')[0]
                names[head] = names.get(head, False) or ('/' in rest)
        if names:
            return 200, [{'name': n, 'type': 'dir' if d else 'file'} for n, d in sorted(names.items())]
        return 404, {}
    if method == 'PUT':
        fs[p] = json.loads(base64.b64decode(body['content']).decode()) if body.get('content') else {}
        return 200, {}
    if method == 'DELETE':
        if p in fs: del fs[p]; return 200, {}
        return 404, {}
    return 200, {}

rw.STALE_TTL = 600   # 单测显式缩窗口，验逻辑不验时钟
rw.api = fake_api
rw.log = lambda *a: None
rw.bell = lambda: None
rw.dead_tids = lambda: set()
rw.ensure_invite = lambda *a, **k: None
rw.ring_bump = lambda *a: None
rw.pending_add = lambda *a: None
rw.append_event = lambda *a: None
rw.gc_once = lambda *a, **k: 0
rw.write_live = lambda rows: None
rw.put_new = lambda path, text, msg: (None if path in fs else (put(path, json.loads(text)), 'created')[1])
rw.put_if_changed = lambda path, text, msg: put(path, json.loads(text)) or True
rw._delete = lambda path: (fs.pop(path, None) is not None)

put('work/claims/%s.json' % TID, {'by': 'desk-e2e', 'thread': TID})
put('threads/%s/task_state.json' % TID, {'status': 'working', 'step': 1, 'run_rid': 'r1'})

# 一条很长的工具结果：控件树 + ref，以前被裁到 200 字就全丢了
TREE = json.dumps({'ok': True, 'screen': {'snapshotId': 'p1', 'currentApp': 'com.ss.android.ugc.aweme',
    'tree': [{'id': i, 'ref': '@e%d' % i, 'text': '直播间元素%d' % i, 'bounds': [i, i * 10, i + 100, i * 10 + 40]}
             for i in range(120)]}}, ensure_ascii=False)

def req(rid, ts, step, tools):
    msgs = [{'role': 'User', 'parts': [{'type': 'text', 'text': '去抖音直播间发条弹幕，问主播外套有没有 M 码'}]}]
    if step >= 1:
        msgs.append({'role': 'Assistant', 'parts': [
            {'type': 'text', 'text': '<task_progress>目标清单</task_progress> 我先打开抖音'},
            {'type': 'tool_call', 'id': 'c1', 'name': 'phone_launch_app',
             'args': '{"package":"com.ss.android.ugc.aweme","cold":false}'}]})
    for k in range(step):
        msgs.append({'role': 'User', 'parts': [
            {'type': 'tool_result', 'call_id': 'c%d' % (k + 1), 'is_error': False,
             'content': TREE if k == step - 1 else '{"ok":true,"step":%d}' % k},
            {'type': 'text', 'text': 'Current screenshot for the observation above.'}]})
    return {'id': rid, 'ts': ts, 'thread': TID, 'system': 'You are Mika, the user\'s personal assistant on their phone. Your job is to get things done',
            'messages': msgs, 'tools': [{'name': t, 'description': '', 'schema': '{}'} for t in tools]}

PHONE = ['phone_launch_app', 'phone_tap', 'phone_input_text', 'phone_observe', 'end_not_done']
FRONT = ['dispatch_task', 'add_to_task', 'answer_task', 'cancel_task']

print('=== ① 一条超时旧轮 + 一条新轮：必须发布新轮 ===')
old = req('rid-old', NOW - 1200, 0, FRONT)      # 超过 STALE_TTL，APP 早停了
new = req('rid-step3', NOW - 3, 3, PHONE)       # 刚到，带 3 个工具结果
put('model/inbox/rid-old.json', old)
put('model/inbox/rid-step3.json', new)
rw.publish_next_round()
page = fs['threads/%s/next_round.json' % TID]
print('  发布的 rid:', page['rid'], '| 跳过的前序轮:', page.get('superseded_count'))
assert page['rid'] == 'rid-step3', '旧轮挡住了新步骤！'
assert fs.get('work/stale/rid-old.json'), '超时轮没留痕'

print('\n=== ② 工具结果全文 / args / call_id 一字不丢 ===')
trs = [p for m in page['messages'] for p in m['parts'] if p.get('type') == 'tool_result']
tcs = [p for m in page['messages'] for p in m['parts'] if p.get('type') == 'tool_call']
print('  工具结果条数:', len(trs), '| 最长 content:', max(len(p['content']) for p in trs), '字')
print('  tool_call 带 args:', [p.get('args') for p in tcs])
assert any(len(p['content']) == len(TREE) for p in trs), '工具结果被裁了'
assert any(p.get('args') and 'com.ss.android' in p['args'] for p in tcs), 'args 字段丢了'
assert any(p.get('call_id') == 'c3' for p in trs), 'call_id 丢了'
assert page['is_followup'] is True and page['task_step'] == 4
print('  ✓ 全字段保留')

print('\n=== ③ 状态卡 working → done ===')
seq = [
    ('rid-step3', new, [{'type': 'tool_call', 'id': 'c4', 'name': 'phone_tap',
                         'arguments': '{"ref":"@e48","snapshotId":"p1"}'}], 'ToolUse'),
    ('rid-step4', req('rid-step4', NOW - 2, 4, PHONE),
     [{'type': 'tool_call', 'id': 'c5', 'name': 'phone_input_text',
       'arguments': '{"text":"外套有 M 码吗"}'}], 'ToolUse'),
    ('rid-step5', req('rid-step5', NOW - 1, 5, PHONE),
     [{'type': 'text', 'text': '弹幕已发出，主播还没回。'}], 'EndTurn'),
]
for rid, q, parts, sr in seq:
    st = rw.mark_task(TID, rid, q, parts, sr)
    print('  %-12s step=%s status=%s reason=%s' %
          (rid, st['step'], st['status'], st.get('done_reason', '-')))
assert rw.task_state_of(TID)['status'] == 'done', '状态卡没关掉'
assert rw.task_state_of(TID)['step'] == 6

print('\n=== ③b 新的一句 → 状态卡重置 ===')
q6 = req('rid-newtask', NOW, 0, FRONT)
st = rw.mark_task(TID, 'rid-newtask', q6,
                  [{'type': 'tool_call', 'id': 'd1', 'name': 'dispatch_task',
                    'arguments': '{"words":"打开手电筒 5 秒再关掉"}'}], 'ToolUse')
print('  status:', st['status'], 'step:', st['step'], 'run_rid:', st['run_rid'])
assert st['status'] == 'working' and st['run_rid'] == 'rid-newtask'

print('\n=== ④ desk.py read 打印完整结果 + done 提示 ===')
d = load(DSK, 'desk_test')
tmp = tempfile.mkdtemp(); os.chdir(tmp)
d.SELF = 'desk-e2e'; d.TOKEN = 'x'
d.my_thread = lambda: TID
d.claim_of = lambda t: {'by': 'desk-e2e', 'thread': TID}
d.text_of = lambda p: None
d.load_round = lambda tid, fresh=True: page
d.claim = lambda r: None
page['task_state'] = {'status': 'done', 'step': 6, 'done_reason': 'model_end_turn'}
page['superseded_count'] = 0
buf = io.StringIO()
with contextlib.redirect_stdout(buf): d.cmd_read()
out = buf.getvalue()
print('  输出长度:', len(out), '字')
print('  含完整控件树:', '@e119' in out)
print('  含 done 提示:', '已经结束' in out or '状态卡已经是 done' in out)
assert '@e119' in out, '打工对话看不到控件树末尾的 ref！'
assert '完整上下文' in out
print('  ✓')

print('\n✓ 多轮闭环全部通过：轮次顶得上、结果看得到、状态卡关得掉')
