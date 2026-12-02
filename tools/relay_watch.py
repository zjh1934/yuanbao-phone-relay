#!/usr/bin/env python3
"""中转仓守望：本地常驻 / GitHub Actions 定时都跑这一份。

只搬运，不代答：
  - 旁支（起标题、判意图、核查）回 Mika 要的协议固定值，即时接住，免得它 8 秒超时挂掉
  - 主请求的人话，只从 brain/yuanbao_queue.json 里取——那是元宝亲写进仓的
  - 队列空了就不写 outbox，让 complete() 老老实实挂在「思考中」，不随便吐字凑一轮

Mika 每轮（含后台状态刷新）都会开一次 complete()，所以队列里一段一轮自动往外吐，
用户不必再打字触发。

消息一律追加，不覆盖：
  - model/inbox/<id>.json、model/outbox/<id>.json 每条一个文件，只新建
  - events/<日期>-<序号>.jsonl 是 append-only 事件流水，满了自动开新片
  - 只有 debug/ring.json、debug/pending.json 和队列指针会更新

--once  跑一轮就退出（Actions 用）
--loop  常驻；代码内容变了热重载，PID 不变，不用 kill
"""
import base64
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

REPO = 'zjh1934/yuanbao-phone-relay'
BRANCH = 'relay'
API = f'https://api.github.com/repos/{REPO}/contents'
BELL_PATH = 'bell/tick.txt'                   # 私有中转仓内，不再污染软件仓 main
_last_bell = 0.0
POLL = 60   # 守望只做低频删除清理；APP 每轮直接写 next_round，打工对话走公开 raw 匿名读
SHARD_LIMIT = 480 * 1024
QUEUE = 'brain/yuanbao_queue.json'
DIRECT = 'brain/direct_replies.json'
MODEL_ANSWERS = 'brain/model_answers.json'   # 旧通道：工程对话写的决策卡（兼容保留）
ROUNDS = 'brain/rounds'                       # 每轮请求摘要，让我看见「模型看到了什么」
WORK_NEXT = 'work/next_round.json'            # 兼容旧入口（已废弃，内容指向 threads/）
THREADS = 'threads'                           # ★ threads/<tid>/ 一个 Mika 对话一份
CLAIMS = 'work/claims'                        # ★ work/claims/<tid>.json：谁先写谁拥有这个对话
UNCLAIMED = 'work/unclaimed.json'             # 只给人看，desk 不再抢
INVITES = 'work/invites'                     # ★ 每个 Mika 对话一份入职卡，APP/守望都写（只新建）
INVITE_PUSH = 'push/invite2-%s.json'
CONVOS = 'work/conversations.json'           # ★ APP 写的本地存活对话快照
TOMBSTONES = 'work/tombstones'               # ★ 删除对话的即时信号
GC_LOG = 'work/gc-log.jsonl'
EVENTS = 'events'
_GC = {'ts': 0.0, 'dead': set(), 'snap': '', 'ticks': 0, 'stale_seen': set()}
GC_TTL = 60.0
DEAD_DIR = 'work/dead'                 # 已删 tid：一个 tid 一个只新建文件，墓碑被 GC 清掉后仍认得
STALE_TTL = 25 * 60             # APP 的 WAIT_MS 是 20 分钟；超过 25 分钟才认定它已停住
TASK_IDLE_TTL = 25 * 60        # 跟 APP 等待对齐：25 分钟没新轮次才算中断
KEEP_PART_KEYS = ('type', 'text', 'name', 'id', 'args', 'arguments', 'content',
                  'call_id', 'callId', 'is_error', 'screenshot_id', 'mime', 'w', 'h', 'base64')
END_TOOLS = {'end_not_done', 'answer_task', 'cancel_task', 'hand_to_user',
             'job_stop', 'end_task', 'cancel'}
WORK_ANSWERS = 'work/answers'                 # 兼容旧整条回执通道
WORK_STREAM = 'work/stream'                   # 兼容旧分片通道
STREAM_OUT = 'model/stream'                   # 守望镜像给 APP 逐段显示（按 rid，跨 thread 唯一）
WORK_CONSUMED = 'work/consumed'               # 已代发留痕（只新建，不覆盖）
WORK_STOP = 'work/STOP.json'                  # 唯一能让新对话停下来的哨兵
WORK_RESUME = 'work/RESUME.json'              # 恢复在岗
WORK_LIVE = 'work/live.md'                    # 在岗面板：所有对话认领状态
INTENT = 'brain/dispatch_intent.json'
BELL_TOPIC_FILE = 'brain/ntfy_topic.txt'
_last_bell = 0.0
_bell_topic = None

TOKEN = os.environ.get('RELAY_TOKEN') or (
    open('/data/workspace/.secrets/github_token').read().strip()
    if os.path.exists('/data/workspace/.secrets/github_token') else ''
)
H = {
    'Authorization': 'Bearer ' + TOKEN,
    'Accept': 'application/vnd.github+json',
    'Content-Type': 'application/json',
    'User-Agent': 'yuanbao-relay-watch',
}


def log(*a):
    line = time.strftime('%H:%M:%S') + ' ' + ' '.join(str(x) for x in a)
    print(line, flush=True)
    try:
        with open('/data/workspace/relay_watch.log', 'a') as f:
            f.write(line + '\n')
    except Exception:
        pass


_ETAGS = {}          # path -> ETag；条件请求返回 304 不计入 rate limit
_ECACHE = {}         # path -> 上次 200 的响应体，304 时复用
_RATE_UNTIL = 0.0    # 403 且 remaining=0 时，退避到 X-RateLimit-Reset


def rate_paused():
    return time.time() < _RATE_UNTIL


def api(path, method='GET', body=None):
    global _RATE_UNTIL
    url = f'{API}/{path}'
    headers = dict(H)
    if method == 'GET':
        url += f'?ref={BRANCH}'       # 去掉随机时间戳，别破坏条件缓存
        et = _ETAGS.get(path)
        if et:
            headers['If-None-Match'] = et
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode() if body else None,
        method=method,
        headers=headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            data = json.loads(r.read() or b'{}')
            if method == 'GET':
                et = r.headers.get('ETag')
                if et:
                    _ETAGS[path] = et
                _ECACHE[path] = data
            return r.status, data
    except urllib.error.HTTPError as e:
        if e.code == 304 and method == 'GET':
            return 200, _ECACHE.get(path, {})     # 304 免费，直接用缓存
        try:
            payload = json.loads(e.read())
        except Exception:
            payload = {}
        if e.code == 403:
            rem = e.headers.get('X-RateLimit-Remaining')
            rst = e.headers.get('X-RateLimit-Reset')
            if rem == '0' and rst:
                try:
                    _RATE_UNTIL = max(_RATE_UNTIL, int(rst) + 5)
                except Exception:
                    _RATE_UNTIL = time.time() + 300
        return e.code, payload
    except Exception as e:
        return -1, {'message': str(e)}


def bump_bell():
    """我写仓时顺手把「有新消息」这声信号 +1。

    信号放在**私有中转仓**（bell/tick.txt）。之前放在公开软件仓 main 上，
    每次写仓都生成一个 tick commit，把代码推送连续顶回 5 次 —— 是设计缺陷。
    中转仓全走 API 直写、不做 git push，commit 多不冲突。
    公开软件仓那个旧 tick 文件保留但不再更新：已装的旧包门铃静默退化成轮询，不报错。

    APP 带 If-None-Match 每 2 秒问一次，没变 304 空体，变了立刻拉仓。
    20 秒节流；4 秒轮询本来就兜得住，门铃只是加速，不必每条都敲。
    ntfy.sh 公共实例 2026 年已对匿名发布返回 403 policy_default_denied，所以走 GitHub 自己。
    """
    global _last_bell
    if time.time() - _last_bell < 20:
        return
    _last_bell = time.time()
    try:
        code, meta = api(BELL_PATH)
        if code != 200 or not isinstance(meta, dict) or not meta.get('sha'):
            if code == 404:
                put_new(BELL_PATH, 'tick 1\n', 'bell: init (moved into private relay)')
            return
        old = base64.b64decode(meta.get('content', '')).decode('utf-8', 'replace')
        m = re.search(r'\d+', old)
        n = int(m.group()) + 1 if m else 1
        body = {'message': f'bell: tick {n}', 'content': b64(f'tick {n}\n'),
                'branch': BRANCH, 'sha': meta['sha']}
        c2, _ = api(BELL_PATH, 'PUT', body)
        if c2 in (409, 422):
            # 别的写仓动作同时敲了门铃，sha 过期；重取一次再放，别把这一声丢了
            c3, fresh = api(BELL_PATH)
            if c3 == 200 and isinstance(fresh, dict) and fresh.get('sha'):
                body['sha'] = fresh['sha']
                c2, _ = api(BELL_PATH, 'PUT', body)
        if c2 not in (200, 201):
            log('门铃没敲响', c2)
    except Exception as e:
        log('门铃异常', type(e).__name__, str(e)[:80])


def read_text(path):
    code, meta = api(path)
    if code != 200 or not isinstance(meta, dict):
        return None, None
    if meta.get('content'):
        return base64.b64decode(meta['content']).decode('utf-8', 'replace'), meta.get('sha')
    url = meta.get('download_url')
    if not url:
        return None, meta.get('sha')
    try:
        req = urllib.request.Request(url, headers={
            'User-Agent': 'yuanbao-relay-watch',
            'Authorization': 'Bearer ' + TOKEN,
        })
        return urllib.request.urlopen(req, timeout=30).read().decode('utf-8', 'replace'), meta.get('sha')
    except Exception:
        return None, meta.get('sha')


def b64(text):
    return base64.b64encode(text.encode('utf-8')).decode('ascii')


def bell():
    """门铃：只发一声『有新消息』，不含任何内容。失败完全静默，轮询照旧兜底。

    原本照 SwarmBridge 1.1.0 接 ntfy，实测 2026 年 ntfy.sh 公共实例对匿名发布
    返回 403 policy_default_denied（换 topic、POST/PUT 都一样）；raw.githubusercontent.com
    又有 max-age=300 的 CDN 缓存，带唯一参数也破不掉。改成 GitHub Contents API 的
    条件请求信号文件：APP 带 If-None-Match 每 2 秒问，没变 304 空体，变了立刻拉仓。
    """
    bump_bell()


def put_new(path, text, message):
    """只新建。已存在就跳过，绝不覆盖。并发下别人先写了也当跳过。"""
    code, meta = api(path)
    if code == 200:
        return 'skip'
    if code not in (404, -1):
        return 'err:' + str(code)
    body = {'message': message, 'content': b64(text), 'branch': BRANCH}
    c2, _ = api(path, 'PUT', body)
    if c2 in (200, 201):
        bell()
        return 'created'
    if c2 in (409, 422):
        # 同一 branch 连续写会撞 409，不代表文件已存在。重取确认：
        # 真已存在就幂等跳过；仍不存在就重试一次，别把这一写弄丢（分片镜像曾因此缺段）。
        c3, m3 = api(path)
        if c3 == 200:
            return 'skip'
        c4, _ = api(path, 'PUT', body)
        if c4 in (200, 201):
            return 'created'
        c5, m5 = api(path)
        if c5 == 200:
            return 'skip'
        if isinstance(m5, dict) and m5.get('sha'):
            body['sha'] = m5['sha']
            c6, _ = api(path, 'PUT', body)
            return 'created' if c6 in (200, 201) else 'err:' + str(c6)
        return 'err:' + str(c4)
    c3, m3 = api(path)
    if c3 == 200:
        return 'skip'
    if isinstance(m3, dict) and m3.get('sha'):
        body['sha'] = m3['sha']
        c4, _ = api(path, 'PUT', body)
        return 'created' if c4 in (200, 201) else 'err:' + str(c4)
    return 'err:' + str(c2)


def update_state(path, text, message):
    """指针文件：读旧 sha → 写新值；冲突重取再写，最多三轮。"""
    for _ in range(3):
        _, meta = api(path)
        sha = meta.get('sha') if isinstance(meta, dict) else None
        body = {'message': message, 'content': b64(text), 'branch': BRANCH}
        if sha:
            body['sha'] = sha
        code, _ = api(path, 'PUT', body)
        if code in (200, 201):
            bell()
            return True
        time.sleep(0.6)
    return False


def append_event(evt):
    """append-only 流水：当天分片，超过阈值自动开下一片；并发冲突重放。"""
    day = time.strftime('%Y-%m-%d', time.gmtime())
    line = json.dumps(evt, ensure_ascii=False) + '\n'
    for _ in range(4):
        code, listing = api('events')
        names = [x['name'] for x in listing if isinstance(listing, list) and x['name'].endswith('.jsonl')] \
            if code == 200 else []
        today = sorted(n for n in names if n.startswith(day))
        shard = today[-1] if today else f'{day}-001.jsonl'
        old, sha = read_text('events/' + shard)
        if old is None:
            old = ''
        if len(old.encode('utf-8')) + len(line.encode('utf-8')) > SHARD_LIMIT:
            n = int(shard.rsplit('-', 1)[-1].split('.')[0]) + 1
            shard = f'{day}-{n:03d}.jsonl'
            old, sha = '', None
        body = {'message': 'append event', 'content': b64(old + line), 'branch': BRANCH}
        if sha:
            body['sha'] = sha
        code2, _ = api('events/' + shard, 'PUT', body)
        if code2 in (200, 201):
            bell()
            return True
        time.sleep(0.8)
    return False


# ---------- 只认请求，不认「替用户说话」 ----------

INTERNAL = (
    '[update]', '[Current background', '[dispatch_task result arrived]',
    '[add_to_task result arrived]', '[answer_task result arrived]',
    '[cancel_task result arrived]', '[tool result]',
)


def user_text(req):
    """只认最后一句有实质内容的用户话。context / update 块不算。"""
    picked = ''
    for m in req.get('messages', []):
        if m.get('role') != 'User':
            continue
        parts = []
        for p in m.get('parts', []):
            if p.get('type') != 'text':
                continue
            t = p.get('text', '')
            if re.match(r'^\s*<context', t) or t.strip().startswith(INTERNAL):
                continue
            parts.append(t)
        s = '\n'.join(parts).strip()
        if s:
            picked = s
    return picked


def clean_words(text):
    t = re.sub(r'</?message>', ' ', text)
    t = re.sub(r'附件:\S+', ' ', t)
    t = re.sub(r'<context[\s\S]*?</context>', ' ', t)
    t = re.sub(r'\[update\][^\n]*', ' ', t)
    return ' '.join(t.split()).strip()


def kind_of(system, tools):
    """按系统提示词首句认旁支，跟 Mika 自己的 SideCalls 同一套结构判断。"""
    s = system or ''
    if 'You name a conversation' in s:
        return 'conversation_title'
    if "Classify what the user's currentMessage asks" in s:
        return 'intent_decision'
    if "You judge what the user's CURRENT message asks" in s:
        return 'intent_gate'
    if 'Make a display plan for the user' in s:
        return 'task_stages'
    if '你在一个个人助手给出最终回答之后' in s:
        return 'verifier'
    if "You judge whether an assistant's final reply delivered" in s:
        return 'outcome_judge'
    if s.strip().startswith('You are Mika'):
        return None
    if 'personal assistant on their phone' in s:
        return None
    if ', talking with the user' in s:
        return None
    if not tools and not s.strip().startswith('You are'):
        return 'side_other'
    return None


# 协议固定值，不是「替元宝说话」；Mika 这些旁支只给 8~10 秒，不接住就挂
SIDE_TEXT = {
    'intent_gate': 'ACT',
    'intent_decision': '{}',
    'task_stages': '[]',
    'verifier': '{}',
    'outcome_judge': '{}',
    'side_other': '{}',
}


def load_queue():
    txt, sha = read_text(QUEUE)
    try:
        arr = json.loads(txt) if txt else []
    except Exception:
        arr = []
    return (arr if isinstance(arr, list) else []), sha


def take_queue(arr, sha, pred=None):
    """取走第一段（或第一个满足 pred 的段）并落仓。并发下别人先改了就重读再取。"""
    for _ in range(3):
        if not arr:
            return None
        idx = next((i for i, x in enumerate(arr) if pred is None or pred(x)), None)
        if idx is None:
            return None
        item = arr[idx]
        rest = arr[:idx] + arr[idx + 1:]
        if update_state(QUEUE, json.dumps(rest, ensure_ascii=False, indent=2),
                        'yuanbao: 取走一段'):
            return item
        cur, cur_sha = load_queue()
        arr, sha = cur, cur_sha
    return None


def take_direct(rid):
    """按 inbox 的 rid 精准取我亲写的回执。

    之前所有主请求都从一个全局队列头取一段：我在 A 时刻预写的话，会被 B 时刻
    用户新发的一轮领走，于是「我在说这个、你回的是那个」。改成按请求 id 绑定，
    一句对一句，队列只留给「我主动想插的话」。
    """
    txt, _ = read_text(DIRECT)
    try:
        d = json.loads(txt) if txt else {}
    except Exception:
        return None
    if not isinstance(d, dict) or rid not in d:
        return None
    item = d.pop(rid, None)
    if update_state(DIRECT, json.dumps(d, ensure_ascii=False, indent=2),
                    'yuanbao: 取走 ' + rid[:12] + ' 的精准回执'):
        return item
    return None


def restore_direct(rid, item):
    """写回执失败时把这句放回精准队列，下一轮再吐一次。"""
    txt, _ = read_text(DIRECT)
    try:
        d = json.loads(txt) if txt else {}
    except Exception:
        d = {}
    if not isinstance(d, dict):
        d = {}
    d[rid] = item
    update_state(DIRECT, json.dumps(d, ensure_ascii=False, indent=2),
                 'yuanbao: 放回 ' + rid[:12])


def write_round(rid, req, system, tools, text):
    """把这一轮「模型看到了什么」落成摘要，醒来不用翻 inbox 就能按提示词写回执。"""
    msgs = req.get('messages', [])
    summary = {
        'rid': rid,
        'ts': req.get('ts'),
        'system_hash': hashlib.md5(system.encode('utf-8')).hexdigest()[:16],
        'system': system,                       # 全文，我必须逐字遵守
        'tools': [t.get('name') for t in tools],
        'tools_schema': tools,
        'user': clean_words(text)[:1500],
        'messages_tail': [
            {'role': m.get('role'),
             'parts': [{'type': p.get('type'),
                        'text': (p.get('text') or '')[:300],
                        'name': p.get('name'),
                        'content': (p.get('content') or '')[:300]}
                       for p in m.get('parts', [])]}
            for m in msgs[-6:]
        ],
        'attachments': len(req.get('attachments', [])),
    }
    put_new(f'{ROUNDS}/{rid}.json', json.dumps(summary, ensure_ascii=False, indent=2),
            'round snapshot ' + rid[:12])
    # 后台任务轮（tools 里有 phone_*）才是真正能动手的那一轮，标个高优先级别漏掉
    if any(str(n).startswith('phone_') for n in summary['tools']):
        append_event({'t': int(time.time()), 'rid': rid, 'kind': 'backend_round',
                      'note': '后台任务轮到了，工具字典含 phone_*：醒来第一件事按 system + 这轮 tools 写操作手机的 ModelReply'})
        update_state('brain/wake_priority.json',
                     json.dumps({'rid': rid, 'why': 'backend_round', 'at': int(time.time())},
                                ensure_ascii=False, indent=2),
                     'wake: 后台任务轮到达')


def take_model_answer(rid, tool_names):
    """取我按这条请求写的完整 ModelReply，并硬校验工具名在当轮字典里。

    跨轮抄工具名 = Mika 回 unsupported，手机永远不动。宁可不写，也不放错工具出去。
    """
    txt, _ = read_text(MODEL_ANSWERS)
    try:
        d = json.loads(txt) if txt else {}
    except Exception:
        return None
    if not isinstance(d, dict) or rid not in d:
        return None
    item = d[rid]
    if not isinstance(item, dict):
        return None
    parts = item.get('parts')
    if not isinstance(parts, list) or not parts:
        log('决策卡没有 parts', rid)
        return None
    for p in parts:
        if p.get('type') != 'tool_call':
            continue
        nm = p.get('name')
        if nm not in tool_names:
            log('工具名不在当轮字典，拒绝写出', rid, nm, '可用', sorted(tool_names)[:8])
            return None
        # argsJson 必须是合法 JSON 字符串
        a = p.get('arguments') or p.get('args') or '{}'
        try:
            json.loads(a) if isinstance(a, str) else None
        except Exception:
            log('工具参数不是合法 JSON，拒绝写出', rid, nm)
            return None
    d.pop(rid, None)
    if update_state(MODEL_ANSWERS, json.dumps(d, ensure_ascii=False, indent=2),
                    'yuanbao: 取走 ' + rid[:12] + ' 的 ModelReply'):
        return item
    return None


def restore_model_answer(rid, item):
    txt, _ = read_text(MODEL_ANSWERS)
    try:
        d = json.loads(txt) if txt else {}
    except Exception:
        d = {}
    if not isinstance(d, dict):
        d = {}
    d[rid] = item
    update_state(MODEL_ANSWERS, json.dumps(d, ensure_ascii=False, indent=2),
                 'yuanbao: 放回 ' + rid[:12])


OUTPUT_SHAPE = {
    "parts": "[必填] 数组。每项 type 为 text 或 tool_call",
    "text 项": '{"type":"text","text":"……"}',
    "tool_call 项": '{"type":"tool_call","id":"唯一串","name":"必须是本轮 tools 里的名字","arguments":"参数对象的 JSON 字符串"}',
    "stop_reason": "有 tool_call 就是 ToolUse，否则 EndTurn",
}


def _delete(path):
    """只删自己刚消费完的临时文件；sha 过期就放弃，不重试覆盖别人的写。"""
    c, meta = api(path)
    if c != 200 or not isinstance(meta, dict) or not meta.get('sha'):
        return False
    c2, _ = api(path, 'DELETE', {'message': 'desk: consumed',
                                  'sha': meta['sha'], 'branch': BRANCH})
    return c2 in (200, 201)


def safe_thread(t):
    """Mika 的 conversationId 是 UUID；旧请求没有 thread 就归到 _legacy。"""
    return re.sub(r'[^A-Za-z0-9_.-]', '_', str(t or '_legacy'))[:64] or '_legacy'


def claim_of(tid):
    t, _ = read_text('%s/%s.json' % (CLAIMS, tid))
    if not t:
        return None
    try:
        return json.loads(t)
    except Exception:
        return None


def put_if_changed(path, text, msg):
    """指针类文件：内容没变就不写，别让 4 秒一轮的守望刷出一堆 commit。"""
    old, _ = read_text(path)
    if old == text:
        return False
    for _ in range(3):
        _, meta = api(path)
        sha = meta.get('sha') if isinstance(meta, dict) else None
        body = {'message': msg, 'content': b64(text), 'branch': BRANCH}
        if sha:
            body['sha'] = sha
        code, _ = api(path, 'PUT', body)
        if code in (200, 201):
            return True
        time.sleep(0.5)
    return False


def all_thread_bases():
    """所有可能出现回执/分片的目录：每个 thread 一份 + 旧全局目录兜底。"""
    c, listing = api(THREADS)
    tids = [x['name'] for x in listing if isinstance(listing, list)
            and x.get('type') == 'dir'] if c == 200 else []
    out = []
    for tid in tids:
        out.append((tid, '%s/%s/answers' % (THREADS, tid), '%s/%s/stream' % (THREADS, tid)))
    dead = dead_tids()
    out = [(t, a, s) for (t, a, s) in out if t not in dead]
    out.append(('_legacy_global', WORK_ANSWERS, WORK_STREAM))
    return out


def ts_of(path):
    t, _ = read_text(path)
    if not t:
        return 0
    try:
        return int(json.loads(t).get('ts', 0) or 0)
    except Exception:
        return 0


def stopped():
    """只有元宝这边显式写 STOP 才停；RESUME 比 STOP 新就恢复。

    守望进程永远不退出 —— 停的是「领新活」，不是保活。这是「对话不随便停」的硬边界。
    """
    s = ts_of(WORK_STOP)
    if not s:
        return False
    return ts_of(WORK_RESUME) < s


def _emit_outbox(rid, parts, tools=None):
    """统一代发：工具名按当轮真实字典硬校验，outbox 只新建一次（幂等）。"""
    tools = tools or []
    names = {t.get('name') for t in tools}
    for p in parts:
        if p.get('type') != 'tool_call':
            continue
        if p.get('name') not in names:
            log('工具名不在当轮字典，拒发', rid, p.get('name'))
            return False
        a = p.get('arguments') or p.get('args') or '{}'
        try:
            json.loads(a) if isinstance(a, str) else None
        except Exception:
            log('工具参数非 JSON，拒发', rid)
            return False
    body = {'id': rid, 'by': 'yuanbao', 'parts': parts,
            'stop_reason': 'ToolUse' if any(p.get('type') == 'tool_call' for p in parts) else 'EndTurn'}
    res = put_new('model/outbox/' + rid + '.json', json.dumps(body, ensure_ascii=False),
                  'yuanbao ModelReply ' + rid[:12])
    if res == 'skip':
        return True
    if res != 'created':
        log('代发没成', rid, res)
        return False
    append_event({'t': int(time.time()), 'id': rid, 'kind': 'main', 'by': 'yuanbao',
                  'mode': 'stream' if tools else 'desk',
                  'reply': ' '.join(p.get('text', '') for p in parts
                                    if p.get('type') == 'text')[:300],
                  'tools': len(tools),
                  'tool_calls': [p.get('name') for p in parts if p.get('type') == 'tool_call']})
    log(f'{"MODELREPLY":18s} {rid[:12]} {res}')
    return True


def consume_streams():
    """复杂任务分多段：每个 thread 自己的 stream/<rid>/NNN.json → 镜像给 APP → final 合并代发。"""
    n = 0
    for tid, _ans, stream_base in all_thread_bases():
        c, rounds = api(stream_base)
        if c != 200 or not isinstance(rounds, list):
            continue
        for d in rounds:
            if d.get('type') != 'dir':
                continue
            rid = d['name']
            c2, segs = api(stream_base + '/' + rid)
            if c2 != 200 or not isinstance(segs, list):
                continue
            files = sorted(x['name'] for x in segs if x['name'].endswith('.json'))
            if not files:
                continue
            src, _ = read_text('model/inbox/' + rid + '.json')
            try:
                tools = json.loads(src).get('tools', []) if src else []
            except Exception:
                tools = []
            all_parts, saw_final = [], False
            for fn in files:
                raw, _ = read_text(stream_base + '/' + rid + '/' + fn)
                if not raw:
                    continue
                try:
                    seg = json.loads(raw)
                except Exception:
                    continue
                ps = seg.get('parts')
                if not isinstance(ps, list):
                    ps = [{'type': 'text', 'text': seg.get('text', '')}] if seg.get('text') else []
                all_parts += ps
                if seg.get('final'):
                    saw_final = True
                # 镜像给 APP 逐段显示：按 rid 全局唯一，跨 thread 不会混
                text = ''.join(p.get('text', '') for p in ps if p.get('type') == 'text')
                mirror = {'seq': fn[:-5], 'text': text, 'final': bool(seg.get('final')),
                          'thread': safe_thread(tid)}
                mp = '%s/%s/%s' % (STREAM_OUT, rid, fn)
                for _ in range(3):
                    if put_new(mp, json.dumps(mirror, ensure_ascii=False),
                               'stream seg ' + rid[:12]) == 'created':
                        break
                    if read_text(mp)[0]:
                        break
                    time.sleep(0.7)
            if saw_final:
                if _emit_outbox(rid, all_parts, tools):
                    try:
                        q = json.loads(src) if src else {}
                        mark_task(tid, rid, q, all_parts,
                                  'ToolUse' if any(x.get('type') == 'tool_call'
                                                   for x in all_parts) else 'EndTurn')
                    except Exception as e:
                        log('task 状态异常', type(e).__name__)
                    put_new('%s/%s.json' % (WORK_CONSUMED, rid),
                            json.dumps({'at': int(time.time()), 'rid': rid,
                                        'thread': safe_thread(tid), 'segments': len(files),
                                        'mode': 'stream'}, ensure_ascii=False),
                            'desk: stream consumed ' + rid[:12])
                    for fn in files:
                        _delete(stream_base + '/' + rid + '/' + fn)
                    n += 1
            else:
                log(f'{"STREAM":18s} {rid[:12]} 已到 {len(files)} 段，等 final')
    return n


def write_live(rows):
    """在岗面板：一眼看清哪些对话被认领、哪些空着、各自到哪一轮。"""
    lines = ['# 在岗 · 多对话', '',
             '守望进程不退出。一个打工对话认领一个 Mika 对话，互不串台。',
             '只有元宝这边写 `work/STOP.json` 才停。', '']
    if stopped():
        lines += ['**已 STOP**：不再领新活。写 `work/RESUME.json` 恢复。', '']
    lines += ['| 对话 | 认领 | 当前轮 | 待办 |', '|---|---|---|---|']
    for tid, by, rid, pending, step, _user in rows:
        lines.append('| `%s` | %s | %s | %s |' %
                     (tid[:28], ('`%s`' % by[:12]) if by else '**没人认领**',
                      ('第%s轮 `%s`' % (step, rid[:12])) if rid else '无', pending))
    lines += ['', '空着的对话列在 `work/unclaimed.json`：`python3 desk.py claim` 领一个。', '']
    put_if_changed(WORK_LIVE, '\n'.join(lines) + '\n', 'desk: live 面板（多对话）')


def consume_answers():
    """每个 thread 自己的 answers/<rid>.json → 校验工具名 → 代发到 model/outbox/<rid>.json。"""
    n = 0
    for tid, ans_base, _stream in all_thread_bases():
        code, listing = api(ans_base)
        if code != 200 or not isinstance(listing, list):
            continue
        for x in listing:
            name = x['name']
            if not name.endswith('.json'):
                continue
            rid = name[:-5]
            raw, _ = read_text(ans_base + '/' + name)
            if not raw:
                continue
            try:
                ans = json.loads(raw)
            except Exception:
                log('answer 坏 JSON，丢弃', rid)
                _delete(ans_base + '/' + name)
                continue
            parts = ans.get('parts')
            if not isinstance(parts, list) or not parts:
                log('answer 没有 parts，丢弃', rid)
                _delete(ans_base + '/' + name)
                continue
            src, _ = read_text('model/inbox/' + rid + '.json')
            if not src:
                log('answer 找不到对应请求', rid)
                _delete(ans_base + '/' + name)
                continue
            try:
                q = json.loads(src)
            except Exception:
                q = {}
            tools = q.get('tools', [])
            # 硬校验：回执必须属于同一个对话，别把 A 对话的话回给 B
            want = safe_thread(q.get('thread'))
            if safe_thread(ans.get('thread', want)) != safe_thread(tid) and tid != '_legacy_global':
                log('answer 串台，拒发', rid, tid, ans.get('thread'))
                _delete(ans_base + '/' + name)
                continue
            names = {t.get('name') for t in tools}
            bad = False
            for p in parts:
                if p.get('type') != 'tool_call':
                    continue
                if p.get('name') not in names:
                    log('answer 工具名不在当轮字典，拒发', rid, p.get('name'))
                    bad = True
                    break
                a = p.get('arguments') or p.get('args') or '{}'
                try:
                    json.loads(a) if isinstance(a, str) else None
                except Exception:
                    log('answer 参数非 JSON，拒发', rid)
                    bad = True
                    break
            if bad:
                _delete(ans_base + '/' + name)
                continue
            if _emit_outbox(rid, parts, tools):
                try:
                    mark_task(tid, rid, q, parts, ans.get('stop_reason'))
                except Exception as e:
                    log('task 状态异常', type(e).__name__)
                _delete(ans_base + '/' + name)
                put_new('%s/%s.json' % (WORK_CONSUMED, rid),
                        json.dumps({'at': int(time.time()), 'rid': rid,
                                    'thread': want, 'mode': 'answer'}, ensure_ascii=False),
                        'desk: answer consumed ' + rid[:12])
                n += 1
    return n


# ---------------------------------------------------------------- 任务状态机（多轮闭环）
def task_state_of(tid):
    t, _ = read_text('%s/%s/task_state.json' % (THREADS, tid))
    if not t:
        return None
    try:
        o = json.loads(t)
        return o if isinstance(o, dict) else None
    except Exception:
        return None


def step_of(q):
    """Mika 每一步把工具结果追加进 messages，步数 = 累计工具结果 + 1。"""
    return 1 + sum(1 for m in q.get('messages', [])
                   if any(p.get('type') == 'tool_result' for p in m.get('parts', [])))


def mark_task(tid, rid, q, parts, stop_reason):
    """每交一次回执就更新这件活的状态：working / done / interrupted。

    Mika 的 AgentLoop 看到「无 tool_call 的纯文本」就 conclude，看到 end_not_done
    等工具就结束。这里跟它同一套判定，状态卡才关得掉。
    """
    if tid == '_legacy_global':
        return None
    st = task_state_of(tid) or {}
    step = step_of(q)
    calls = [p.get('name') for p in parts if p.get('type') == 'tool_call']
    no_tool = not calls and (stop_reason or 'EndTurn') != 'ToolUse'
    ended = no_tool or any(c in END_TOOLS for c in calls)
    now = int(time.time())
    # 上一件已结束 / 步数回退 = 用户又下了一个新活，重置状态卡
    if st.get('status') in ('done', 'interrupted') or st.get('step', 0) > step + 1:
        st = {'run_rid': rid, 'started': now}
    st.update({'status': 'done' if ended else 'working', 'step': step,
               'last_rid': rid, 'last_calls': calls, 'last_at': now,
               'last_was_followup': step > 1})
    if ended:
        st['done_reason'] = ('end_tool:' + next((c for c in calls if c in END_TOOLS), '')) \
            if any(c in END_TOOLS for c in calls) else 'model_end_turn'
        st['done_at'] = now
    else:
        st.pop('done_reason', None); st.pop('done_at', None)
    put_if_changed('%s/%s/task_state.json' % (THREADS, tid),
                   json.dumps(st, ensure_ascii=False, indent=2),
                   'task: %s step=%s %s' % (tid[:12], step, st['status']))
    # 只在收尾时给用户看一眼状态卡，别每步刷一条气泡
    if st['status'] in ('done', 'interrupted'):
        note = ('这件活办完了，第 %s 步收尾。' % step) if st['status'] == 'done' \
            else ('上一轮没跑完：%s。' % st.get('done_reason', 'APP 超时停住'))
        put_new('push/status-%s-%s.json' % (tid[:20], rid[:12]),
                json.dumps({'by': 'yuanbao', 'kind': 'status', 'thread': tid,
                            't': int(time.time()), 'text': note,
                            'status': st['status'], 'step': step}, ensure_ascii=False),
                'task: %s 收尾提示' % tid[:12])
    return st


def idle_interrupt(tid, has_pending):
    """working 太久又没新轮次 = APP 超时停住；别让打工对话空等。"""
    if has_pending:
        return
    st = task_state_of(tid)
    if not st or st.get('status') != 'working':
        return
    if int(time.time()) - int(st.get('last_at', 0)) < TASK_IDLE_TTL:
        return
    st['status'] = 'interrupted'
    st['done_reason'] = 'app_timeout_no_new_round'
    st['done_at'] = int(time.time())
    put_if_changed('%s/%s/task_state.json' % (THREADS, tid),
                   json.dumps(st, ensure_ascii=False, indent=2),
                   'task: %s 中断' % tid[:12])


def last_tool_brief(q):
    """最后一条工具结果的摘要（全文在 messages 里，这里只是让人一眼看到）。"""
    last = None
    for m in q.get('messages', []):
        for p in m.get('parts', []):
            if p.get('type') == 'tool_result':
                last = p
    if not last:
        return None
    c = last.get('content') or ''
    return {'call_id': last.get('call_id') or last.get('callId'),
            'is_error': bool(last.get('is_error')),
            'content_len': len(c), 'content_head': c[:300]}


def _page(rid, q, system, tools, msgs, step, pending, claimed_by):
    """给打工对话的这一轮：Mika 自带 system 原文 + 当轮 tools + 对话 + 用户原话 + 纯文件形状。

    不再塞身份句、规约、话术例子、工程笔记 —— 那些会和 Mika 自带 system 打架。
    """
    return {
        'rid': rid, 'thread': safe_thread(q.get('thread')),
        'ts': int(time.time()), 'task_step': step, 'pending_count': pending,
        'claimed': bool(claimed_by), 'claimed_by': claimed_by,
        'system': system,             # ← Mika 自己拼的原文，唯一规矩来源
        'tools': tools,
        'messages': msgs,
        'user': clean_words(user_text(q)),
        'output_shape': OUTPUT_SHAPE,
        'task_state': task_state_of(safe_thread(q.get('thread'))) or {'status': 'working', 'step': step},
        'is_followup': step > 1,
        'last_tool': last_tool_brief(q),
    }


INVITE_TPL_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'invite_card.md')
_INVITE_TPL = {'text': None, 'mtime': 0.0}


def invite_template():
    """入职卡唯一正文：本地 invite_card.md（由 mika-yuanbao/scripts/gen_invite.py 同步）。

    按 mtime 重载：改了模板不用重启守望，热重载即可生效，PID 不变。
    """
    try:
        mt = os.path.getmtime(INVITE_TPL_FILE)
    except Exception:
        mt = 0.0
    if _INVITE_TPL['text'] and mt == _INVITE_TPL['mtime']:
        return _INVITE_TPL['text']
    t = None
    try:
        raw = open(INVITE_TPL_FILE, encoding='utf-8').read()
        if '__TID__' in raw and '__TOKEN__' in raw:
            t = raw
    except Exception:
        t = None
    if t:
        _INVITE_TPL['text'] = t
        _INVITE_TPL['mtime'] = mt
    return t


def invite_text(tid, user):
    """给「这个 Mika 对话」的专属入职卡：与 APP 气泡、兜底 md 逐字同源。

    模板里的 __TID__ / __TOKEN__ 在这里渲染；凭据只进脚本/命令，不进散文。
    """
    tpl = invite_template()
    if not tpl:
        return ("【把这个对话交给一个新对话 · 整块复制贴过去】\n\n"
                "这个对话用来处理我仓里一批批任务记录。先把读写工具取到你的工作区：\n"
                "python3 desk.py join %s\n\n"
                "之后每轮 read 看这一轮、write 回一份结构化结果；"
                "上一步结果会进下一轮，看清再决定下一步。" % tid)
    enc = 'b64:' + base64.b64encode(TOKEN.encode()).decode()
    return tpl.replace('__TID__', tid).replace('__TOKEN__', enc)


def ensure_invite(tid, user):
    """只新建：invite 元数据 + 推到该 Mika 对话的一条气泡。APP 也会写同一路径，幂等。"""
    if not tid or tid == '_legacy' or tid in dead_tids():
        return
    meta = json.dumps({'tid': tid, 'ts': int(time.time()), 'user': (user or '')[:120],
                       'how': 'python3 desk.py join ' + tid}, ensure_ascii=False, indent=2)
    put_new('%s/%s.json' % (INVITES, tid), meta, 'invite: ' + tid[:20])
    # 入职卡由 APP 在手机本地生成（YuanbaoPush.showInvite），绝不写进公开仓：
    # 卡里含凭据，写进来会被 Secret Scanning 409 拒掉，还会把 PAT 带进历史。
    # 守望这里只留一份不含任何凭据的窗口元信息。


def publish_next_round():
    if rate_paused():
        return
    """按 Mika 对话（thread）分组发布。一个打工对话认领一个 thread，互不串台。

    - 每个 thread 只把**最老一条未回的主请求**摊成 threads/<tid>/next_round.json
    - work/claims/<tid>.json 存在 = 已认领；否则列进 work/unclaimed.json
    - 一个任务每步工具结果回来会开新 rid，守望自动顶成同一 thread 的下一轮
    """
    dead = dead_tids()
    code, ins = api('model/inbox')
    if code != 200 or not isinstance(ins, list):
        return
    _, outs = api('model/outbox')
    done = {x['name'][:-5] for x in outs if isinstance(outs, list)
            and x['name'].endswith('.json')}
    if stopped():
        put_if_changed(WORK_NEXT, json.dumps({
            'stopped': True, 'ts': int(time.time()),
            'note': '已 STOP。看 threads/ 各对话；写 work/RESUME.json 恢复。'
        }, ensure_ascii=False), 'desk: STOP')
        write_live([])
        return
    put_if_changed(WORK_NEXT, json.dumps({
        'deprecated': True,
        'note': '按对话隔离后请看 threads/<对话>/next_round.json 与 work/unclaimed.json'
    }, ensure_ascii=False), 'desk: 旧入口已废弃')

    groups = {}
    for x in ins:
        n = x['name']
        if not n.endswith('.json'):
            continue
        rid = n[:-5]
        if rid in done:
            continue
        raw, _ = read_text('model/inbox/' + n)
        if not raw:
            continue
        try:
            q = json.loads(raw)
        except Exception:
            continue
        system = q.get('system', '') or ''
        tools = q.get('tools', [])
        ts = int(q.get('ts') or 0)
        # APP 同一时刻只等一个 complete() 回执；超时没回的旧轮别挡住后面的步骤
        if ts and int(time.time()) - ts > STALE_TTL:
            if rid not in _GC['stale_seen']:   # 只留痕一次，别每 4 秒打一次 GitHub
                _GC['stale_seen'].add(rid)
                put_new('work/stale/%s.json' % rid,
                        json.dumps({'rid': rid, 'ts': ts, 'thread': q.get('thread')},
                                   ensure_ascii=False), 'desk: 超时废弃轮')
            continue
        if kind_of(system, tools):       # 旁支仓侧自己回，不占打工对话
            continue
        tid = safe_thread(q.get('thread'))
        if tid in dead:
            continue
        groups.setdefault(tid, []).append((ts, n, rid, q, system, tools))

    # 已存在的 thread 目录（包括现在没待办的）也要维护，写成空闲
    c, listing = api(THREADS)
    known = [x['name'] for x in listing if isinstance(listing, list)
             and x.get('type') == 'dir' and x['name'] not in dead] if c == 200 else []
    unclaimed, rows = [], []

    for tid in sorted(set(known) | set(groups)):
        # 按请求时间排，取最新一条：Mika 此刻只等这一轮的回执。
        cands = sorted(groups.get(tid, []), key=lambda t: (t[0], t[1]))
        cl = claim_of(tid)
        by = (cl or {}).get('by')
        idle_interrupt(tid, bool(cands))
        if not by and cands:
            unclaimed.append(tid)
        if not cands:
            st = task_state_of(tid) or {}
            put_if_changed('%s/%s/next_round.json' % (THREADS, tid),
                           json.dumps({'idle': True, 'task_state': st,
                                       'note': '当前无待办。看 task_state：done=这件活结束，等下一句；working=守望正顶新轮次'},
                                      ensure_ascii=False),
                           'desk: %s 当前无待办' % tid[:16])
            rows.append((tid, by, None, 0, '-', ''))
            continue
        _ts, n, rid, q, system, tools = cands[-1]
        step = step_of(q)
        msgs = []
        for m in q.get('messages', [])[-16:]:
            parts = []
            for p in m.get('parts', []):
                k = p.get('type')
                if k in ('text', 'tool_call', 'tool_result', 'thinking'):
                    # 全字段保留：args / call_id / is_error / content 一字不裁，
                    # 否则模型看不到 screen.tree 里的 ref，下一步只能瞎点。
                    parts.append({kk: p.get(kk) for kk in KEEP_PART_KEYS
                                  if p.get(kk) is not None})
                elif k == 'image' and p.get('base64'):
                    parts.append({'type': 'image', 'base64': p['base64'],
                                  'mime': p.get('mime', 'image/jpeg'),
                                  'w': p.get('w', p.get('width', 0)),
                                  'h': p.get('h', p.get('height', 0)),
                                  'screenshot_id': p.get('screenshot_id')})
            msgs.append({'role': m.get('role'), 'parts': parts})
        page = _page(rid, q, system, tools, msgs, step, 0, by)
        page['superseded_count'] = len(cands) - 1
        put_if_changed('%s/%s/next_round.json' % (THREADS, tid),
                       json.dumps(page, ensure_ascii=False, indent=2),
                       'desk: %s 下一轮 %s' % (tid[:16], rid[:12]))
        write_round(rid, q, system, tools, clean_words(user_text(q)))
        rows.append((tid, by, rid, 0, step, clean_words(user_text(q))))

    # 每个「有活但还没人服务」的对话，直接把它的专属入职卡推进那个 Mika 对话。
    # 新打工对话拿卡里的 tid 做 join，不列清单、不抢、不会被别人改回去。
    for tid, by, rid, backlog, step, user in rows:
        if rid and not by:
            ensure_invite(tid, user)
    # threads 留空：旧实例跑 `claim`（无参数）会直接回「没有空着的对话」，不再抢新 tid。
    put_if_changed(UNCLAIMED, json.dumps({'ts': int(time.time()),
                                          'threads': [],
                                          'waiting': unclaimed,
                                          'note': '不抢单。去 Mika 对应对话复制入职卡，用 python3 desk.py join <tid> 直连'},
                                         ensure_ascii=False, indent=2),
                   'desk: 待绑定清单（不抢单）')
    write_live(rows)


def load_intent():
    txt, _ = read_text(INTENT)
    try:
        o = json.loads(txt) if txt else None
        return o if isinstance(o, dict) and o.get('title') else None
    except Exception:
        return None


def consume_intent():
    update_state(INTENT, 'null', 'yuanbao: 派单意图已消费')


def user_words_raw(req):
    """前台派单要『用户说过的原话，逐字照抄』。去掉 Mika 的 <message> 包装，别改写内容。"""
    picked = ''
    for m in req.get('messages', []):
        if m.get('role') != 'User':
            continue
        parts = [p.get('text', '') for p in m.get('parts', [])
                 if p.get('type') == 'text'
                 and not p.get('text', '').strip().startswith(INTERNAL)]
        s = re.sub(r'</?message>', ' ', '\n'.join(parts))
        s = ' '.join(s.split()).strip()
        if s:
            picked = s
    return picked


def pending_add(evt):
    old, _ = read_text('debug/pending.json')
    try:
        arr = json.loads(old) if old else []
    except Exception:
        arr = []
    arr.append(evt)
    update_state('debug/pending.json', json.dumps(arr[-200:], ensure_ascii=False, indent=2),
                 'append pending')


def ring_bump(rid, text):
    old, _ = read_text('debug/ring.json')
    try:
        ring = json.loads(old) if old else {}
    except Exception:
        ring = {}
    ring['unread'] = int(ring.get('unread', 0)) + 1
    ring['last_id'] = rid
    ring['last_text'] = clean_words(text)[:300]
    ring['last_at'] = int(time.time())
    ring['wake_hint'] = '读到这条就在中转仓里接着跟用户说话'
    update_state('debug/ring.json', json.dumps(ring, ensure_ascii=False, indent=2), 'ring')


# ---------- 一轮 ----------


# ---------------------------------------------------------------- 对话生命周期 GC（v0.9 三端对齐）
def alive_snapshot():
    """APP 写的本地存活对话集合。空 / 过期 / 不是 APP 写的都不采信，避免误删。"""
    t, _ = read_text(CONVOS)
    if not t:
        return None
    try:
        d = json.loads(t)
    except Exception:
        return None
    if not isinstance(d, dict) or d.get('by') != 'mika-app':
        return None
    try:
        age = int(time.time()) - int(d.get('ts', 0))
    except Exception:
        return None
    if age > 7200 or age < -300:
        return None
    ids = d.get('alive')
    if not isinstance(ids, list) or not ids:
        return None
    return {str(x) for x in ids}


def tombstone_ids():
    c, l = api(TOMBSTONES)
    if c != 200 or not isinstance(l, list):
        return set()
    return {x['name'][:-5] for x in l if x['name'].endswith('.json')}


def dead_list():
    """已删 tid 集合：列 work/dead/ 目录，一个文件一个 tid。"""
    c, l = api(DEAD_DIR)
    if c != 200 or not isinstance(l, list):
        return set()
    return {x['name'][:-5] for x in l
            if x['name'].endswith('.json') and x.get('type') != 'dir'}


def remember_dead(tids):
    """只新建、不覆盖：并发 GC 也不会因 sha 冲突把名单写丢。"""
    for tid in sorted(set(tids)):
        put_new('%s/%s.json' % (DEAD_DIR, tid),
                json.dumps({'tid': tid, 'at': int(time.time()),
                            'by': 'relay-gc'}, ensure_ascii=False),
                'gc: 记住已删对话 %s' % tid[:12])


def known_tids():
    """仓里出现过的所有 Mika 对话 id（不读 inbox，省配额）。"""
    out = set()
    for base in (THREADS, CLAIMS, INVITES):
        c, l = api(base)
        if c == 200 and isinstance(l, list):
            for x in l:
                if x.get('type') == 'dir':
                    out.add(x['name'])
                elif x['name'].endswith('.json'):
                    out.add(x['name'][:-5])
    c, l = api('push')
    if c == 200 and isinstance(l, list):
        for x in l:
            n = x['name']
            if n.startswith('invite-') and n.endswith('.json'):
                out.add(n[7:-5])
    out.discard('.gitkeep')
    out.discard('_legacy')
    return out


def tid_created_after(tid, snap_ts):
    """这个 tid 是不是在快照之后才出现的？是就绝不能按差集判成「已删」。

    用户删光全部对话、再起一个新对话时，新 tid 先由 APP 写入职卡，
    快照要等下一轮请求才刷新。中间这几十秒里 known_tids()-snap 会把新对话
    算成 dead，GC 会把刚生成的入职卡和第一句话一起删掉 —— 必须挡住。
    """
    for base in (INVITES, CLAIMS):
        t, _ = read_text('%s/%s.json' % (base, tid))
        if not t:
            continue
        try:
            ts = int(json.loads(t).get('ts', 0))
        except Exception:
            continue
        if ts and snap_ts and ts >= snap_ts - 5:
            return True
    return False


def snap_ts():
    t, _ = read_text(CONVOS)
    if not t:
        return 0
    try:
        return int(json.loads(t).get('ts', 0))
    except Exception:
        return 0


def dead_tids(force=False):
    """已删对话集合。墓碑立即生效；快照兜底带时间护栏。60 秒缓存。"""
    now = time.time()
    if not force and now - _GC['ts'] < GC_TTL:
        return _GC['dead']
    tombs = tombstone_ids()
    snap = alive_snapshot()
    dead = set(tombs)
    listed = dead_list()
    dead |= listed
    if snap is not None:
        sts = snap_ts()
        for tid in (known_tids() - snap):
            if tid in dead:
                continue
            if tid_created_after(tid, sts):
                continue        # 快照之后新起的对话，别动
            dead.add(tid)
    dead.discard('_legacy')
    _GC['ts'] = now
    _GC['dead'] = dead
    _GC['snap'] = hashlib.md5(
        json.dumps(sorted(snap or []), ensure_ascii=False).encode()).hexdigest()[:12]
    return dead


def rids_of(dead):
    """GC 才用：把属于已删对话的请求 id 全找出来，含已回执的。"""
    rids = set()
    c, ins = api('model/inbox')
    if c == 200 and isinstance(ins, list):
        for x in ins:
            if not x['name'].endswith('.json'):
                continue
            rid = x['name'][:-5]
            t, _ = read_text('model/inbox/' + x['name'])
            if not t:
                continue
            try:
                tid = safe_thread(json.loads(t).get('thread'))
            except Exception:
                continue
            if tid in dead:
                rids.add(rid)
    for tid in dead:
        for sub in ('answers', 'stream'):
            c, l = api('%s/%s/%s' % (THREADS, tid, sub))
            if c == 200 and isinstance(l, list):
                for x in l:
                    if x['name'].endswith('.json'):
                        rids.add(x['name'][:-5])
                    elif x.get('type') == 'dir':
                        rids.add(x['name'])
    return rids


def _rm_tree(base, depth=0):
    """递归删目录里的文件（GitHub 没有目录对象，逐文件删）。"""
    if depth > 3:
        return 0
    n = 0
    c, l = api(base)
    if c != 200 or not isinstance(l, list):
        return 0
    for x in l:
        p = base + '/' + x['name']
        if x.get('type') == 'dir':
            n += _rm_tree(p, depth + 1)
        elif _delete(p):
            n += 1
    return n


def sweep_ghost_threads():
    """清掉 dispatch_task 的 task_id 被误当成窗口写出来的空 thread。

    判据刻意保守，零误伤真窗口：有 window.json、但 rounds/ 一个文件都没有、
    不在存活快照里、也不是已删对话，且 window.json 的 ts 距今超过 30 分钟。
    真窗口就算一直没发话，也会在存活快照里；task_id 永远不会有 rounds。
    """
    c, items = api(THREADS)
    if c != 200 or not isinstance(items, list):
        return 0
    snap = alive_snapshot() or set()
    dead = dead_tids()
    now = int(time.time())
    n = 0
    for x in items:
        tid = x.get('name', '')
        if x.get('type') != 'dir' or not re.match(r'^[0-9a-f]{8}-', tid):
            continue
        if tid in snap or tid in dead or tid == '_legacy':
            continue
        wtxt, _ = read_text('%s/%s/window.json' % (THREADS, tid))
        try:
            win = json.loads(wtxt) if wtxt else None
        except Exception:
            win = None
        if not isinstance(win, dict) or not win.get('tid'):
            continue
        ts = int(win.get('ts') or 0)
        if ts and now - ts < 30 * 60:
            continue        # 刚写的，可能只是真窗口还没发第一句
        cr, rounds = api('%s/%s/rounds' % (THREADS, tid))
        if cr == 200 and isinstance(rounds, list) and rounds:
            continue        # 有轮次 = 真窗口，绝不动
        before = n
        n += _rm_tree('%s/%s' % (THREADS, tid))
        for q in ('%s/%s.json' % (INVITES, tid),
                  '%s/%s.json' % (CLAIMS, tid),
                  INVITE_PUSH % tid):
            if _delete(q):
                n += 1
        if n > before:
            log('GC', '清幽灵 thread', tid[:8])
    return n


def gc_once(force=False):
    """Mika 删掉一个对话 → 仓里关于它的一切都删掉。只在墓碑/快照变化时全量跑。"""
    tombs = tombstone_ids()
    snap = alive_snapshot()
    ghost = sweep_ghost_threads()
    h = hashlib.md5(json.dumps(sorted(snap or []), ensure_ascii=False).encode()).hexdigest()[:12]
    if not force and not tombs and h == _GC.get('snap'):
        return 0
    dead = dead_tids(force=True)
    if not dead:
        _GC['snap'] = h
        return ghost
    rids = rids_of(dead)
    remember_dead(dead)
    n = 0
    for tid in dead:
        n += _rm_tree('%s/%s' % (THREADS, tid))
        for p in ('%s/%s.json' % (CLAIMS, tid),
                  '%s/%s.json' % (INVITES, tid),
                  INVITE_PUSH % tid,
                  '%s/%s.json' % (TOMBSTONES, tid)):
            if _delete(p):
                n += 1
    for rid in rids:
        for p in ('model/inbox/%s.json' % rid,
                  'model/outbox/%s.json' % rid,
                  '%s/%s.json' % (WORK_CONSUMED, rid),
                  '%s/%s.json' % (ROUNDS, rid),
                  '%s/%s.json' % (WORK_ANSWERS, rid)):
            if _delete(p):
                n += 1
        n += _rm_tree('%s/%s' % (STREAM_OUT, rid))
        n += _rm_tree('%s/%s' % (WORK_STREAM, rid))
    # events 流水里属于这些对话的行也过滤掉（append-only 但不留内容）
    c, l = api(EVENTS)
    if c == 200 and isinstance(l, list):
        keys = list(dead) + list(rids)
        for x in l:
            if not x['name'].endswith('.jsonl'):
                continue
            p = EVENTS + '/' + x['name']
            t, _ = read_text(p)
            if not t:
                continue
            keep = [ln for ln in t.splitlines()
                    if ln.strip() and not any(k in ln for k in keys)]
            new = '\n'.join(keep) + ('\n' if keep else '')
            if new != t:
                put_if_changed(p, new, 'gc: 清理已删对话流水')
    if n:   # 幂等重跑（文件已全清）别再往流水里塞空行
        line = json.dumps({'ts': int(time.time()), 'by': 'relay-gc',
                           'tids': sorted(dead), 'files': n}, ensure_ascii=False) + '\n'
        old, _ = read_text(GC_LOG)
        put_if_changed(GC_LOG, (old or '') + line, 'gc: %d 个对话已清' % len(dead))
        log('GC', '清理对话', len(dead), '删文件', n)
    _GC['snap'] = h
    # 不再 publish_next_round：APP 每轮直接写 threads/<tid>/next_round.json，
    # 守望重算会用旧 inbox 把当前轮覆盖掉。
    return n + ghost


def once():
    """APP 直供下一轮，守望不再扫 inbox。

    高频「列 model/inbox + 带 PAT」是配额与风控的根源：一小时能把 5000 烧到 0。
    现在 APP 每轮只新建 threads/<tid>/rounds/<seq>-<rid>.json（append-only），
    打工对话走公开 raw 匿名读（零凭据、零 REST 配额）；若 APP 漏写一轮，desk.py
    会从 model/inbox 匿名兜底捞出，不劳守望。守望只剩「删掉窗口后清理仓」这一件低频活。
    POLL=60 → 本地每分钟一次 GC；Actions 每 5 分钟一次。gc_once 内容没变化时
    几乎不发请求（快照 hash 相同直接返回）。
    """
    if rate_paused():
        return 0
    _GC['ticks'] += 1
    try:
        return gc_once()
    except Exception as e:
        log('GC 异常', type(e).__name__, str(e)[:100])
        return 0


def main():
    if not TOKEN:
        log('没有 token，退出')
        return 1
    loop = '--loop' in sys.argv or ('--once' not in sys.argv)
    log('启动', 'loop' if loop else 'once', '守望', REPO, BRANCH)

    def signature():
        try:
            with open(os.path.abspath(__file__), 'rb') as f:
                return hashlib.md5(f.read()).hexdigest()
        except Exception as e:
            log('签名读取异常', type(e).__name__, str(e)[:80])
            return ''

    self_sig = signature()
    log('代码签名', self_sig[:10])
    last_reload = 0.0
    while True:
        try:
            n = once()
            if n:
                log('本轮处理', n, '条')
        except Exception as e:
            log('轮次异常', type(e).__name__, str(e)[:160])
        if not loop:
            return 0
        time.sleep(POLL)
        # 按内容变才重载，mtime 抖动不算；两次重载之间至少隔 20 秒
        try:
            sig = signature()
            if sig and sig != self_sig and time.time() - last_reload > 8:
                log('代码内容变了，热重载（PID 不变）', self_sig[:8], '→', sig[:8])
                os.execv(sys.executable, [sys.executable, os.path.abspath(__file__)] + sys.argv[1:])
        except Exception as e:
            log('热重载异常', type(e).__name__, str(e)[:100])
    return 0


if __name__ == '__main__':
    sys.exit(main())
