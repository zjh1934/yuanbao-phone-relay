#!/usr/bin/env python3
"""打工台：一个 Mika 对话窗口 = 一个 tid = 一个打工对话。

链路（v0.11 起改成 append-only 轮次队列）：

  APP 每轮 complete() 只新建 threads/<tid>/rounds/<seq>-<rid>.json，绝不覆盖。
  Mika 一句话会连续/并发发起好几轮：派活轮、收尾轮、真正点屏幕的轮、
  每一步工具结果回来再一轮。旧版全写同一份 next_round.json，后写覆盖先写，
  并发带 sha 的 PUT 还会 409 把某一轮整个打断 —— 34 工具的那一轮直接丢在仓外。

  desk.py read 按文件名顺序列出 rounds/，取最早一个还没有回执的轮次，
  整轮摊开。并发轮次一个不丢，按序处理。若 APP 漏写了 rounds/（同分支
  并发 PUT 撞 409），会从 model/inbox 匿名兜底捞出属于这个窗口的轮次。

读写分离：
  读轮次内容走 raw 匿名直取（不调 REST、不计数、不带凭据）；
  只有「列目录」和「交回执」用凭据，凭据由 init 存本地 .yuanbao_auth，不进仓。

纯标准库。审计：python3 -m py_compile desk.py && head -40 desk.py

  python3 desk.py init '<TOKEN>' <TID>   # 只跑一次，凭据落本地
  python3 desk.py join <TID>            # 认领这个窗口
  python3 desk.py read                  # 读最早一个待办轮次（匿名读内容）
  python3 desk.py wait                  # 交完回执立刻接同一窗口别的待办轮次
  python3 desk.py write '<JSON>'        # 交这一轮的回执
  python3 desk.py check '<JSON>'        # 只校验格式
  python3 desk.py schema <工具名>       # 查这一轮某个工具的参数
  python3 desk.py stream '一段'          # 内容长时分几段
  python3 desk.py release               # 放弃这个窗口
"""
import base64
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

REPO = "zjh1934/yuanbao-phone-relay"
BRANCH = "relay"
RAW = "https://raw.githubusercontent.com/%s/%s" % (REPO, BRANCH)
API = "https://api.github.com/repos/%s/contents" % REPO
AUTH_FILE = ".yuanbao_auth"
DONE_FILE = ".yuanbao_done"      # 本地记已交回执的 rid，不等 CDN 刷新
ETAG_FILE = ".yuanbao_etag"      # 目录清单的 ETag：304 不计费，省 PAT
ROUNDS_CACHE = ".yuanbao_rounds" # 304 时复用的轮次文件名列表
INBOX_CACHE = ".yuanbao_inbox"   # 从 model/inbox 兜底捞到的轮次（rid -> ts）
TASK_FILE = ".yuanbao_task"      # 跨轮参考清单（criteria + 已确认）
LAST_FILE = ".yuanbao_last"       # 刚交掉回执的 rid：wait 只跳过它，不再跳过当前待办
OUTBOX_Q_FILE = ".yuanbao_outbox_q"  # 回执 PUT 失败时落盘，wait 每心跳冲账
STOP_SEEN_FILE = ".yuanbao_stop_seen"  # 最近一次已经告知过的停止事件 ts
_STOP_CACHE = {"ts": 0.0, "data": None}
_LAST_STOPPED = 0
# 两端超时以仓里 work/ttl.json 为单一真值。读不到时用同一个默认值：
# 以前 APP 20 分钟、desk 25 分钟，同一轮两端各自放弃，用户重说就重复执行。
DEFAULT_TTL_MS = 20 * 60 * 1000
STALE_ROUND_TTL = DEFAULT_TTL_MS // 1000
_LAST_STALE = 0
_STALE_RIDS = []
_TTL_CACHE = {"ts": 0.0, "app_wait_ms": DEFAULT_TTL_MS,
              "stale_ms": DEFAULT_TTL_MS, "desk_wait_minutes": 120}
FRAMES = "frames"
UA = {"User-Agent": "yuanbao-desk/1.0"}


# ---------------------------------------------------------------- 本地状态
def load_state():
    try:
        d = json.load(open(AUTH_FILE, encoding="utf-8"))
        if isinstance(d, dict):
            return d
    except Exception:
        pass
    return {}


def save_state(d):
    with open(AUTH_FILE, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=2)
    try:
        os.chmod(AUTH_FILE, 0o600)
    except Exception:
        pass


def load_done():
    try:
        d = json.load(open(DONE_FILE, encoding="utf-8"))
        if isinstance(d, list):
            return set(str(x) for x in d)
    except Exception:
        pass
    return set()


def mark_done(rid):
    s = load_done()
    s.add(str(rid))
    try:
        with open(DONE_FILE, "w", encoding="utf-8") as f:
            json.dump(sorted(s), f)
        os.chmod(DONE_FILE, 0o600)
    except Exception:
        pass


def load_last():
    """刚刚交掉回执的那一轮 rid。wait 只跳过它，不跳过别的待办。"""
    try:
        return str(json.load(open(LAST_FILE, encoding="utf-8")).get("rid") or "")
    except Exception:
        return ""


def mark_last(rid):
    try:
        with open(LAST_FILE, "w", encoding="utf-8") as f:
            json.dump({"rid": str(rid)}, f)
        os.chmod(LAST_FILE, 0o600)
    except Exception:
        pass


def load_etag():
    try:
        return json.load(open(ETAG_FILE, encoding="utf-8"))
    except Exception:
        return {}


def save_etag(d):
    try:
        with open(ETAG_FILE, "w", encoding="utf-8") as f:
            json.dump(d, f)
    except Exception:
        pass


def window_info(t):
    """匿名 raw 读这个窗口的凭证（APP 开窗口时只新建一次，不含凭据）。

    这就是「卡 ↔ 窗口」的匹配点：卡上印的短码必须和仓里这份一致。
    不存在 = 卡贴错了 / 窗口已被删，立刻说清，不再空等 80 秒。
    """
    path = "threads/%s/window.json" % t
    v = None
    if token():
        c, d, _ = api_call(path)
        if c == 200 and isinstance(d, dict) and d.get("content"):
            try:
                v = json.loads(base64.b64decode(d["content"]).decode("utf-8", "replace"))
            except Exception:
                pass
    if not (isinstance(v, dict) and v.get("code")):
        v = raw_json(path)
    return v if isinstance(v, dict) and v.get("code") else None


def alive_snapshot():
    """APP 维护的存活窗口快照，公开仓匿名可读。"""
    v = raw_json("work/conversations.json")
    if isinstance(v, dict) and isinstance(v.get("alive"), list):
        return v["alive"]
    return []


def window_check(t, code=None, quiet=False):
    """返回 (ok, 提示)。join/read 都先过这一关。

    窗口凭证由 APP 在「这个 tid 真的发出过 complete()」时才写 —— dispatch_task
    的 task_id 也会走 newConversation，但它永远发不出请求。所以新建窗口后、
    第一句话之前仓里可能还没有 window.json：只要这个编号没被删、也不是
    「活着的是别的窗口」，就先记下，不硬拒；read 会明说去发一句。
    """
    w = window_info(t)
    if w is None:
        if is_gone(t):
            return False, ("这个窗口已被删掉，仓里关于它的记录会清干净。"
                           "去 Mika 新窗口复制气泡里那张新卡，用新编号重新 join。")
        alive = alive_snapshot()
        if alive and t not in alive:
            hint = "仓里现在活着的窗口：" + ", ".join(
                "%s（短码 %s）" % (a, a[:8]) for a in alive[:5])
            return False, ("卡上的编号 %s 不在存活快照里，多半来自已删或旧窗口。"
                           "去 Mika 当前窗口复制那张新卡。" % t + " " + hint)
        if code and code != t[:8]:
            return False, ("短码对不上：卡上是 %s，编号前八位是 %s。"
                           "别用旧卡，去 Mika 当前窗口复制那张。" % (code, t[:8]))
        if not quiet:
            return True, ("窗口 %s 已记下；仓里的凭证还没建。"
                          "在 Mika 这个窗口发一句话，APP 会补写，read 就能看到轮次。" % t)
        return True, ""
    if code and w.get("code") != code:
        return False, ("短码对不上：卡上是 %s，仓里这个窗口是 %s。"
                       "别用旧卡，去 Mika 当前窗口复制那张。" % (code, w.get("code")))
    if not quiet:
        return True, "窗口 %s 已核对（短码 %s）" % (t, w.get("code"))
    return True, ""


def token():
    return load_state().get("token", "").strip()


def tid():
    return load_state().get("tid", "").strip()


# ---------------------------------------------------------------- 匿名读（零配额）
def raw_get(path, tries=1, timeout=4):
    """公开仓 raw 直取；?t= 破 CDN 缓存。不调 REST、不计数、不带凭据。

    永不抛异常：404 = 正常「不存在」秒回；超时/5xx 短重试一次，还不行返回 None。
    """
    for i in range(tries):
        url = "%s/%s?t=%d" % (RAW, urllib.parse.quote(path, safe="/"),
                              time.time_ns() // 1000 + i)
        try:
            with urllib.request.urlopen(
                urllib.request.Request(url, headers=UA), timeout=timeout
            ) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code == 404 or e.code < 500:
                return None
            time.sleep(0.4)
        except Exception:
            time.sleep(0.4)
    return None


def raw_json(path, default=None):
    try:
        t = raw_get(path)
    except Exception:
        return default
    if t is None or not t.strip():
        return default
    try:
        return json.loads(t)
    except Exception:
        return default


# ---------------------------------------------------------------- 带凭据的 REST（只用于列目录 / 交回执）
def api_call(path, method="GET", body=None, tok=None, etag=None):
    url = API + "/" + urllib.parse.quote(path, safe="/")
    headers = {
        "Authorization": "Bearer " + (tok or token()),
        "Accept": "application/vnd.github+json",
        "User-Agent": "yuanbao-desk/1.0",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if method == "GET":
        url += "?ref=" + BRANCH + "&_=" + str(time.time_ns() // 1000)
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if etag:
        req.add_header("If-None-Match", etag)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            body_out = json.loads(r.read() or b"{}")
            return r.status, body_out, r.headers.get("ETag")
    except urllib.error.HTTPError as e:
        if e.code == 304:
            return 304, {}, e.headers.get("ETag") or etag
        try:
            return e.code, json.loads(e.read()), None
        except Exception:
            return e.code, {}, None
    except Exception as e:
        return -1, {"message": str(e)}, None


def list_rounds(t, fresh=False):
    """列出这个窗口所有轮次文件，按文件名（含 seq）升序。

    唯一需要凭据「列目录」的地方。加 If-None-Match 条件请求：
    目录没变时 GitHub 回 304，**不消耗 core 配额**，直接复用本地缓存。
    wait 里反复查目录就从「每 4 秒烧一次 PAT」变成「只有真变了才计费一次」。
    """
    if not token():
        return []
    key = "threads/%s/rounds" % t
    st = load_etag()
    c, d, newtag = api_call(key, etag=None if fresh else st.get(key))
    if c == 304 and not fresh:
        try:
            return json.load(open(ROUNDS_CACHE, encoding="utf-8"))
        except Exception:
            return []
    if c != 200 or not isinstance(d, list):
        return []
    names = sorted(x.get("name", "") for x in d
                   if x.get("name", "").endswith(".json"))
    if newtag:
        st[key] = newtag
        save_etag(st)
    try:
        with open(ROUNDS_CACHE, "w", encoding="utf-8") as f:
            json.dump(names, f)
    except Exception:
        pass
    return names


PAGES_CACHE = ".yuanbao_pages"      # 读过的轮次页落盘缓存（append-only，永不变）


def _page_cache_path(path):
    return os.path.join(PAGES_CACHE, hashlib.md5(path.encode()).hexdigest() + ".json")


def read_page(path):
    """读一份轮次页。

    实测 raw.githubusercontent 对中转仓这些新文件经常挂到 6~8 秒才超时，
    而带凭据的 contents GET 稳定 0.4 秒。所以单文件反过来：优先 GET，
    raw 只兜底。再加落盘缓存 —— 轮次文件只新建、从不改，第二次 read
    直接读本地，wait 反复轮询几乎零网络请求，也不烧配额。
    """
    cp = _page_cache_path(path)
    try:
        c = json.load(open(cp, encoding="utf-8"))
        if isinstance(c, dict) and c.get("rid"):
            return c
    except Exception:
        pass
    obj = None
    if token():
        st, d, _ = api_call(path)
        if st == 200 and isinstance(d, dict) and d.get("content"):
            try:
                obj = json.loads(base64.b64decode(d["content"]).decode("utf-8", "replace"))
            except Exception:
                obj = None
    if not (isinstance(obj, dict) and obj.get("rid")):
        obj = raw_json(path)
    if isinstance(obj, dict) and obj.get("rid"):
        try:
            os.makedirs(PAGES_CACHE, exist_ok=True)
            json.dump(obj, open(cp, "w", encoding="utf-8"), ensure_ascii=False)
        except Exception:
            pass
        return obj
    return obj


def load_inbox_cache():
    try:
        d = json.load(open(INBOX_CACHE, encoding="utf-8"))
        if isinstance(d, dict):
            return d
    except Exception:
        return {}
    return {}


def save_inbox_cache(d):
    try:
        with open(INBOX_CACHE, "w", encoding="utf-8") as f:
            json.dump(d, f)
    except Exception:
        pass


def inbox_pages(t):
    """兜底：APP 把请求写进 model/inbox 却没写成 rounds/ 时（并发 409 被吞），
    从 inbox 里把属于这个窗口、还没回执的轮次捞出来，补成一份可读的 page。

    省 PAT / 省时间三件事：
    · 列目录带 ETag，没变 304 直接不扫；
    · 本地记「已看过的文件名 + 属于本窗口的 rid」，只扫新增文件，单次上限 60 个；
    · 读每个文件走公开 raw 匿名直取、并发 20 路、单次 6 秒超时，零 REST 配额。
    """
    import concurrent.futures
    key = "model/inbox"
    st = load_etag()
    c, d, newtag = api_call(key, etag=st.get(key))
    if c == 304:
        return []
    if c != 200 or not isinstance(d, list):
        return []
    if newtag:
        st[key] = newtag
        save_etag(st)
    names = [x.get("name", "") for x in d if x.get("name", "").endswith(".json")]
    if not names:
        return []
    seen = load_inbox_cache()
    todo = [n for n in names if n not in seen][:40]
    # 已在缓存里、且判定属于本窗口的轮次，直接复用（不重复读文件）
    out = []
    for n, v in list(seen.items()):
        if isinstance(v, dict) and v.get("thread") == t:
            rid = n[:-5]
            if not has_reply(rid):
                out.append((rid, v))

    def one(n):
        rid = n[:-5]
        try:
            txt = raw_get("model/inbox/%s" % n, tries=1, timeout=6)
            if not txt:
                return n, None                      # CDN 偶发超时，下次再试
            o = json.loads(txt)
            if not isinstance(o, dict) or o.get("thread") != t:
                return n, "skip"                    # 不是本窗口，记下来别再读
            page = dict(o)
            page["rid"] = rid
            page["seq"] = o.get("ts", 0) * 1000
            # task_step / task_state / output_shape / user 是二开早期自造的
            # 状态字段，v0.18 主路径已删，这里兜底也清掉：只留 Mika 原始请求。
            page["from_inbox"] = True
            return n, page
        except Exception:
            return n, None

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        for n, r in ex.map(one, todo):
            if r is None:
                continue                            # 失败不记，下次重试
            if r == "skip":
                seen[n] = "skip"
            else:
                seen[n] = r
                if not has_reply(r.get("rid", "")):
                    out.append((r["rid"], r))
    save_inbox_cache(seen)
    return out


def all_pending(t, fresh=False):
    """合并两处来源，按 (seq, rid) 升序去重。

    rounds/ 是主路径；model/inbox 是兜底 —— APP 万一漏写一轮，这一轮也不会丢。
    用户手动停止前挂起的轮次在这里直接跳过：不交回执、不当完成、不占队列头。
    """
    global _LAST_STALE, _LAST_STOPPED
    ttl_config()
    items = {}
    _LAST_STALE = 0
    _LAST_STOPPED = 0
    _STALE_RIDS.clear()
    for name in list_rounds(t, fresh=fresh):
        m = re.match(r"^\d+-(.+)\.json$", name)
        rid = m.group(1) if m else name[:-5]
        page = read_page("threads/%s/rounds/%s" % (t, name))
        if not isinstance(page, dict) or not page.get("rid"):
            continue
        ts = int(page.get("ts") or 0)
        if is_stopped(t, page["rid"], ts):
            _LAST_STOPPED += 1
            continue        # 用户已手动停止，手机侧不会再收这份回执
        if ts and int(time.time()) - ts > STALE_ROUND_TTL and not has_reply(page["rid"]):
            _LAST_STALE += 1
            _STALE_RIDS.append(page["rid"])
            continue        # 手机侧已超时停住，别占着队列头
        if not has_reply(page["rid"]):
            items[page["rid"]] = (page.get("seq") or page.get("ts") or 0,
                                  name, page)
    # 兜底只在主路径里没有待办时才跑：rounds 正常时一次都不扫 inbox，
    # 避免为了「万一漏写」把 128 个文件全读一遍。
    if not items:
        try:
            for rid, page in inbox_pages(t):
                if rid in items or has_reply(rid):
                    continue
                if is_stopped(t, rid, page.get("ts") or 0):
                    _LAST_STOPPED += 1
                    continue
                items[rid] = (page.get("seq") or page.get("ts") or 0,
                              "inbox:%s" % rid, page)
        except Exception:
            pass
    return [v for _, v in sorted(items.items(), key=lambda kv: (kv[1][0], kv[0]))]


_OUTBOX = {"ts": 0.0, "etag": None, "rids": set()}


def outbox_rids(force=False):
    """一次列目录拿到所有已回执 rid，带 If-None-Match（304 不计费）。

    旧版对每个 rid 单独 raw GET 一个多半 404 的文件，实测单个挂到 8.5 秒，
    三个轮次 read 要 71 秒。目录没变时这里一个 304 就完事。
    """
    now = time.time()
    if not force and now - _OUTBOX["ts"] < 2.0:
        return _OUTBOX["rids"]
    c, d, tag = api_call("model/outbox", etag=_OUTBOX["etag"])
    if c == 304:
        _OUTBOX["ts"] = now
        return _OUTBOX["rids"]
    if c == 200 and isinstance(d, list):
        _OUTBOX["rids"] = {x.get("name", "")[:-5] for x in d
                           if isinstance(x, dict) and x.get("name", "").endswith(".json")}
        _OUTBOX["etag"] = tag
    _OUTBOX["ts"] = now
    return _OUTBOX["rids"]


def has_reply(rid):
    """这一轮是不是已经交过回执了。

    先查本地已交集合：raw 有约 5 分钟 CDN 缓存，刚 write 完立刻 wait，
    远端可能还读不到回执，会把刚交完的那一轮又当成待办返回。
    """
    if str(rid) in load_done():
        return True
    return str(rid) in outbox_rids()


def next_pending(t, skip_rid=None, fresh=False):
    """取最早一个还没回执的轮次，返回 (来源名, 内容 dict)。

    来源含 rounds/ 主路径和 model/inbox 兜底，按序合并、不丢轮次。
    skip_rid：刚交完回执那一轮，CDN 可能还没刷出来，跳过它继续找下一个。
    """
    for _, name, page in all_pending(t, fresh=fresh):
        rid = page.get("rid", "")
        if skip_rid and rid == skip_rid:
            continue
        if has_reply(rid):
            continue
        return name, page
    return None, None


# ---------------------------------------------------------------- 写回执
def put_new(path, content, msg):
    """只新建，不覆盖。同一轮重复交不会把回执改掉。"""
    for attempt in range(3):
        c, _, _ = api_call(path)
        if c == 200:
            return "skip"
        body = {
            "message": msg,
            "content": base64.b64encode(content.encode("utf-8")).decode(),
            "branch": BRANCH,
        }
        c2, _, _ = api_call(path, "PUT", body)
        if c2 in (200, 201, 204):
            return "created"
        if c2 in (409, 422):
            time.sleep(0.5 * (attempt + 1))
            continue
        return "error:%s" % c2
    return "error:retry"


def ttl_config():
    """两端超时读同一份 work/ttl.json；读不到就用两端一致的默认值。

    匿名 raw 读、五分钟缓存一次，失败不抛异常。stale 阈值随配置走，
    APP 的等待上限也读同一份，避免双端各自放弃。
    """
    global STALE_ROUND_TTL
    if time.time() - _TTL_CACHE["ts"] < 300:
        return _TTL_CACHE
    try:
        txt = raw_get("work/ttl.json")
        d = json.loads(txt) if txt else None
        if isinstance(d, dict):
            for k in ("app_wait_ms", "stale_ms", "desk_wait_minutes"):
                if k in d:
                    _TTL_CACHE[k] = int(d[k])
    except Exception:
        pass
    _TTL_CACHE["ts"] = time.time()
    STALE_ROUND_TTL = _TTL_CACHE["stale_ms"] // 1000
    return _TTL_CACHE


# ---------------------------------------------------------------- 用户停止事件
def stop_state(t):
    """APP 在用户手动停止任务时写的传输层取消信号。匿名 raw 读，60 秒缓存。

    work/stop/<tid>.json 带 ts、reason=user_cancelled、rids。上游点停止是
    直接 cancel 协程，AgentLoop 那次 complete() 没有任何回执；不写这一份，
    打工对话会把已停的轮次一直挂着，还可能迟交一份没人收的回执。
    它只说明「这些轮次停了」，不是给模型的第二套规矩。
    """
    now = time.time()
    if now - _STOP_CACHE["ts"] < 60 and _STOP_CACHE["data"] is not None:
        return _STOP_CACHE["data"]
    d = raw_json("work/stop/%s.json" % t, default=None)
    if not isinstance(d, dict) or d.get("reason") != "user_cancelled":
        d = {}
    _STOP_CACHE["data"] = d
    _STOP_CACHE["ts"] = now
    return d


def stop_ts(t):
    try:
        return int(stop_state(t).get("ts") or 0)
    except Exception:
        return 0


def stopped_rids(t):
    return set(str(x) for x in (stop_state(t).get("rids") or []))


def is_stopped(t, rid, page_ts=0):
    """这一轮是不是被用户手动停掉了：显式清单，或停止时刻前挂起的轮次。"""
    s = stop_ts(t)
    if not s:
        return False
    if str(rid) in stopped_rids(t):
        return True
    try:
        return bool(page_ts) and int(page_ts) <= s + 2
    except Exception:
        return False


def stop_notice(t):
    """新停止事件只告知一次。说状态，不替模型下结论、不教它该怎么想。"""
    s = stop_ts(t)
    if not s:
        return False
    try:
        seen = int(open(STOP_SEEN_FILE, encoding="utf-8").read().strip() or 0)
    except Exception:
        seen = 0
    if s <= seen:
        return False
    try:
        with open(STOP_SEEN_FILE, "w", encoding="utf-8") as f:
            f.write(str(s))
    except Exception:
        pass
    print("[user_stopped] 用户在手机上手动停掉了这个任务，停在原处："
          "停止前挂起的那几轮不用交回执，也不要把它们写成完成。"
          "这个窗口里之后出现的新记录，再接着处理。")
    return True


def flush_outbox_q():
    """把上次 PUT 没交出去的回执补交，成功一条删一条。

    回执只在内存里时，进程一退出就失忆，手机永远不动。写盘后 wait
    每个心跳都冲一次账；put_new 只新建，重复冲不会覆盖已有回执。
    """
    if not token():
        return 0
    try:
        rows = [json.loads(l) for l in open(OUTBOX_Q_FILE, encoding="utf-8") if l.strip()]
    except Exception:
        return 0
    if not rows:
        return 0
    left, sent = [], 0
    for row in rows:
        rid = str(row.get("rid") or "")
        body = row.get("body")
        if not rid or not body:
            continue
        res = put_new("model/outbox/%s.json" % rid, body,
                      "desk: 冲账回执 %s" % rid[:12])
        if res in ("created", "skip"):
            sent += 1
            mark_done(rid)
            _OUTBOX["rids"].add(rid)
        else:
            left.append(row)
    try:
        with open(OUTBOX_Q_FILE, "w", encoding="utf-8") as f:
            for row in left:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
        os.chmod(OUTBOX_Q_FILE, 0o600)
    except Exception:
        pass
    if sent:
        print("[queue] 补交 %d 份回执" % sent)
    return sent


def enqueue_reply(rid, body):
    """回执 PUT 失败时落盘，别让它只活在内存里。"""
    try:
        with open(OUTBOX_Q_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps({"rid": str(rid), "body": body},
                               ensure_ascii=False) + "\n")
        os.chmod(OUTBOX_Q_FILE, 0o600)
    except Exception:
        pass


def write_stale_markers(t, rids):
    """被跳过的旧轮次留墓碑，不再静默消失。只新建，重复写会被 put_new 跳过。"""
    if not token() or not rids:
        return
    for rid in rids[:12]:
        body = json.dumps({"rid": rid, "thread": t, "ts": int(time.time()),
                           "reason": "no_reply_within_ttl"}, ensure_ascii=False)
        res = put_new("work/stale/%s.json" % rid, body, "desk: stale %s" % rid[:12])
        if res.startswith("error"):
            return


# ---------------------------------------------------------------- 命令
def cmd_init(args):
    if len(args) < 2:
        print("用法：python3 desk.py init '<TOKEN>' <TID>")
        return 1
    tok, t = args[0].strip(), args[1].strip()
    if tok.startswith("b64:"):
        try:
            tok = base64.b64decode(tok[4:]).decode("utf-8")
        except Exception as e:
            print("凭据解码没成：%s" % e)
            return 1
    if not tok or not t:
        print("token 和 tid 都不能为空")
        return 1
    st = load_state()
    st["token"] = tok
    st["tid"] = t
    save_state(st)
    print("已记下这个窗口。凭据只在本地 %s，后面所有命令都不用再带它。" % AUTH_FILE)
    print("tid = %s" % t)
    return 0


def cmd_join(args):
    if len(args) < 1:
        print("用法：python3 desk.py join <TID> [短码]")
        return 1
    t = args[0].strip()
    code = args[1].strip() if len(args) > 1 else None
    ok, msg = window_check(t, code)
    if not ok:
        print(msg)
        return 2                      # 明确失败，不写本地 tid，不会空等
    st = load_state()
    st["tid"] = t
    st["code"] = code or (window_info(t) or {}).get("code") or t[:8]
    save_state(st)
    print(msg)
    print("这个窗口里来来回回多少句、多少件活，都是同一个编号。")
    return 0


def cmd_release(args):
    import shutil
    shutil.rmtree(PAGES_CACHE, ignore_errors=True)
    for p in (AUTH_FILE, DONE_FILE, ETAG_FILE, ROUNDS_CACHE, INBOX_CACHE,
              TASK_FILE, LAST_FILE):
        if os.path.exists(p):
            os.remove(p)
    print("已退出这个窗口。")
    return 0


def clean_words(s):
    s = re.sub(r"<context[\s\S]*?</context>", " ", s or "")
    s = re.sub(r"附件:\S+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def user_text(page):
    """取真正的用户那一句，跳过 Mika 注入的运行时背景文本。"""
    skip = ('[Current background', '<context', '<request', '[System',
            '[Runtime', 'Current screenshot for the observation above')
    for m in reversed(page.get("messages", [])):
        if not (m.get("role") or "").lower().startswith("user"):
            continue
        t = "".join(p.get("text", "") for p in m.get("parts", [])
                    if p.get("type") == "text").strip()
        if not t or any(t.startswith(x) for x in skip):
            continue
        return t
    u = (page.get("user") or "").strip()
    if u and not any(u.startswith(x) for x in skip):
        return u
    return ""


def is_gone(t):
    """窗口是不是被删了：只认守望写下的明确名单，404 秒回。"""
    try:
        mark = raw_get("work/dead/%s.json" % t)
        return bool(mark and mark.strip())
    except Exception:
        return False


def frame_file(t, b64, mime, sid=None):
    """把一张图落到 frames/<tid8>/ 下的稳定路径。

    有 screenshot_id 就按它命名：同一屏在多轮里指向同一个文件，跟上游
    view_past_screens 按 screenshotId 回看同一屏是同一个语义（E 岗核实
    screenshotId 是 Int，这里只当文件名用，不回写 id）。没有 sid 的
    （用户贴的附件、读到的图片文件）按内容哈希命名。

    只复用路径、不重复写盘；不去重、不丢弃——用户重复贴同一张图也照常带，
    upstream 的 HistoryPruner.limitImages 本来就对用户消息整条豁免。
    """
    key = str(sid).strip() if sid not in (None, "", "-") else ""
    digest = hashlib.sha256(b64.encode("ascii", "replace")).hexdigest()[:12]
    ext = "jpg" if "jpeg" in (mime or "") else "png"
    fn = ("s%s.%s" % (key, ext)) if key else ("a%s.%s" % (digest, ext))
    d = os.path.join(FRAMES, (t or "no_tid")[:8])
    try:
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, fn)
        if not os.path.exists(path):
            with open(path, "wb") as f:
                f.write(base64.b64decode(b64))
        return path
    except Exception:
        return None


def build_view(page, t, pos=1, total=1):
    """把 Mika 这一轮原样摊开。只做搬运，不替模型判断该回什么。

    v0.18 删掉了形态判定、目标清单、进度块教学、观测诊断、ref 校验 ——
    那些都是在 Mika 自带 system 之外另立的一套规矩。14:00 那轮 system
    明明写着「anything that needs doing … you start with a tool」，模型
    本来会 dispatch_task，却被「本轮形态：按角色说明回文字的轮次」引到
    回了一句纯文字，后台任务根本没起。规矩只在 system 里，这里不添一字。
    """
    out = []
    out.append("=" * 64)
    out.append("窗口 tid : %s" % t)
    out.append("本轮 rid : %s   （队列位置 %d/%d）" % (page.get("rid", ""), pos, total))
    out.append("=" * 64)
    out.append("【这一轮的角色说明 · system 全文】\n")
    out.append(page.get("system", "") or "（这一轮没给 system）")
    out.append("\n\n【这一轮能用的工具 · tools】\n")
    out.append(json.dumps(page.get("tools", []), ensure_ascii=False, indent=2))
    out.append("\n【对话经过 · messages 全文】\n")
    for i, m in enumerate(page.get("messages", [])):
        parts = []
        for p in m.get("parts", []):
            if p.get("type") == "image" and p.get("base64"):
                sid = p.get("screenshot_id") or p.get("screenshotId")
                fn = frame_file(t, p["base64"], p.get("mime"), sid)
                if fn:
                    parts.append({"type": "image", "file": fn,
                                  "w": p.get("w"), "h": p.get("h"),
                                  "screenshot_id": sid or "-"})
                else:
                    parts.append({"type": "image", "note": "落盘失败"})
            else:
                parts.append(p)
        out.append(json.dumps({"role": m.get("role"), "parts": parts},
                             ensure_ascii=False))
    # 用户贴的截图在 messages 里只是一行「附件:/workspace/...jpg(403 KB)」，
    # 画面由 APP 放在顶层 attachments。旧版 read 完全不摊开这一项，看图位
    # 一直是空的，模型只能每轮重新读屏。这里和 image part 同口径落盘，
    # 不讲解、不教学，只把 Mika 本来带过来的那一份图摆出来。
    attachments = page.get("attachments") or []
    if attachments:
        out.append("\n【附件】\n")
        for a in attachments:
            if not a.get("base64"):
                continue
            fn = frame_file(t, a["base64"], a.get("mime"))
            if fn:
                out.append(json.dumps({"type": "image", "file": fn,
                                       "name": a.get("name"),
                                       "w": a.get("w"), "h": a.get("h")},
                                      ensure_ascii=False))
    out.append("\n【回执 · 一段 JSON，rid 由 write 自己带上】\n"
               '{"parts":[{"type":"text","text":"..."}],"stop_reason":"EndTurn"}\n'
               '{"parts":[{"type":"tool_call","id":"c1","name":"...",'
               '"arguments":"{}"}],"stop_reason":"ToolUse"}')
    out.append("\n" + "=" * 64)
    return "\n".join(out)


def cmd_read(args):
    t = tid()
    if not t:
        print("还没认领窗口。先 python3 desk.py join <TID>")
        return 1
    if is_gone(t):
        print("这个窗口已被删掉，仓里关于它的记录清干净了。去 Mika 新窗口复制新卡，用新 tid 重新 join。")
        return 2
    ok, msg = window_check(t, load_state().get("code"), quiet=True)
    if not ok:
        print(msg)
        return 2
    # 用户手动停止过的任务，第一次看到就讲清状态；只讲一次，不当成完成。
    stop_notice(t)
    items = all_pending(t, fresh=True)
    pending = [p for _, _, p in items]
    name, page = (items[0][1], items[0][2]) if items else (None, None)
    stale = _LAST_STALE
    stopped = _LAST_STOPPED
    if stale:
        write_stale_markers(t, _STALE_RIDS)
        print("[stale] 跳过 %d 份超过 ttl 未回执的轮次，墓碑在 work/stale/" % stale)
    if stopped:
        print("[stopped] 跳过 %d 份用户停止前挂起的轮次（不交回执、不报完成）" % stopped)
    if not page:
        # 兼容旧版单份 next_round.json（还没升级 APP 的窗口）
        legacy = raw_json("threads/%s/next_round.json" % t)
        if isinstance(legacy, dict) and legacy.get("rid"):
            lts = int(legacy.get("ts") or 0)
            if not (lts and int(time.time()) - lts > STALE_ROUND_TTL) and not is_stopped(t, legacy["rid"], lts):
                print(build_view(legacy, t, 1, 1))
                return 0
        # 队列状态用机器记号，不翻译成人话结论：空队列不等于这件活办完了。
        print("[idle] queue_empty tid=%s stale=%d stopped=%d" % (t[:8], stale, stopped))
        return 0
    try:
        pos = [p.get("rid") for p in pending].index(page.get("rid")) + 1
    except ValueError:
        pos = 1
    print(build_view(page, t, pos, len(pending)))
    return 0


def current_page():
    t = tid()
    if not t:
        return None, None, None
    name, page = next_pending(t, fresh=True)
    if page:
        return t, page, name
    legacy = raw_json("threads/%s/next_round.json" % t)
    if isinstance(legacy, dict) and legacy.get("rid"):
        return t, legacy, None
    return t, None, None


def validate_reply(o):
    parts = o.get("parts")
    if not isinstance(parts, list) or not parts:
        return False, "parts 不能为空"
    t, page, _ = current_page()
    names = {x.get("name") for x in (page or {}).get("tools", [])}
    for p in parts:
        if p.get("type") != "tool_call":
            continue
        if p.get("name") not in names:
            return False, "工具 %s 不在这一轮 tools 里" % p.get("name")
        a = p.get("arguments") or p.get("args") or "{}"
        try:
            json.loads(a) if isinstance(a, str) else None
        except Exception:
            return False, "参数不是 JSON"
    return True, "OK"


def cmd_check(args):
    if not args:
        print("用法：python3 desk.py check '<JSON>'")
        return 1
    try:
        o = json.loads(" ".join(args))
    except Exception as e:
        print("不是合法 JSON：%s" % e)
        return 1
    ok, why = validate_reply(o)
    print("格式 %s：%s" % ("OK" if ok else "不行", why))
    return 0 if ok else 1


def cmd_write(args):
    if not args:
        print("用法：python3 desk.py write '<JSON>'")
        return 1
    if not token():
        print("还没记凭据。先跑一次 python3 desk.py init '<TOKEN>' <TID>")
        return 1
    raw = " ".join(args).strip()
    i, j = raw.find("{"), raw.rfind("}")
    if i < 0 or j <= i:
        print("回执得是一段 JSON")
        return 1
    try:
        o = json.loads(raw[i:j + 1])
    except Exception as e:
        print("不是合法 JSON：%s" % e)
        return 1
    ok, why = validate_reply(o)
    if not ok:
        print("没交：%s" % why)
        return 1
    t, page, name = current_page()
    rid = o.get("rid") or (page or {}).get("rid")
    if not rid:
        if stop_ts(t):
            print("这一轮已被用户在手机上手动停止，不用交回执，也没人收。")
            return 0
        print("拿不到 rid，先 read")
        return 1
    if is_stopped(t, str(rid), int((page or {}).get("ts") or 0)):
        print("这一轮已被用户在手机上手动停止，不用交回执，也没人收。")
        return 0
    sr = o.get("stop_reason") or (
        "ToolUse" if any(x.get("type") == "tool_call" for x in o["parts"]) else "EndTurn")
    body = json.dumps({"id": rid, "by": "desk", "thread": t,
                       "parts": o["parts"], "stop_reason": sr},
                      ensure_ascii=False)
    flush_outbox_q()
    res = put_new("model/outbox/%s.json" % rid, body, "desk: 回执 %s" % rid[:12])
    if res == "skip":
        print("这一轮已经有回执了，跳过重复提交。")
        return 0
    if res != "created":
        enqueue_reply(rid, body)
        print("[queue] 本份回执没交出去（%s），已存本地冲账队列；"
              "wait 每个心跳会自动补交。" % res)
        return 0
    mark_done(rid)
    mark_last(rid)
    _OUTBOX["rids"].add(str(rid))
    print("已交 %s（%s）。立刻 python3 desk.py wait 接下一个待办轮次。" % (rid[:12], sr))
    return 0


def cmd_wait(args):
    """交完回执后在岗等这个窗口别的待办轮次。

    13:10 那次实测：执行轮 13:10:50 就进仓，确认轮回执 13:13:37 才交。
    旧版把 current_page() 的 rid 当成「刚交完的」，交完确认轮后当前待办
    正好是执行轮，于是它被设成 skip_rid 又跳过 —— 死等一份不会来的轮次，
    手机一步没动。这里只跳过 .yuanbao_last 里真正刚交掉的那一份，并且
    进循环前先立刻查一次：别的待办早就在仓里就马上摊开，不等 60 秒。
    """
    t = tid()
    if not t:
        print("还没认领窗口。")
        return 1
    try:
        minutes = int(args[0]) if args else ttl_config()["desk_wait_minutes"]
    except Exception:
        minutes = ttl_config()["desk_wait_minutes"]
    minutes = max(1, min(minutes, 480))
    last = load_last()
    print("[wait] last=%s budget=%dmin tick=60s" % (last[:20] or "-", minutes))
    flush_outbox_q()
    stop_notice(t)

    def find():
        return next_pending(t, skip_rid=last or None, fresh=True)

    # 别干等第一个 60 秒：Mika 的几轮常常同时进仓，交完一份时下一份早就在了。
    name, page = find()
    if page:
        print("[round]")
        print(build_view(page, t, 1, 1))
        return 0
    for i in range(minutes):
        time.sleep(60)
        if is_gone(t):
            print("这个窗口已被删掉。不是任务完成；去 Mika 新窗口复制新卡。")
            return 2
        flush_outbox_q()
        stop_notice(t)
        name, page = find()
        if page:
            print("[round]")
            print(build_view(page, t, 1, 1))
            return 0
        if i % 5 == 4:
            print("[wait] %dmin" % (i + 1))
    # 只给不可解释的机器记号：别把「队列空」写成人话结论，那会被读成活干完了。
    print("[idle] wait_budget_exhausted")
    return 0


def cmd_schema(args):
    if not args:
        print("用法：python3 desk.py schema <工具名>")
        return 1
    _, page, _ = current_page()
    for x in (page or {}).get("tools", []):
        if x.get("name") == args[0]:
            print(json.dumps(x, ensure_ascii=False, indent=2))
            return 0
    print("这一轮没有这个工具 %s" % args[0])
    return 1


def cmd_stream(args):
    if not args:
        print("用法：python3 desk.py stream '一段'")
        return 1
    if not token():
        print("还没记凭据。先 init。")
        return 1
    _, page, _ = current_page()
    rid = (page or {}).get("rid")
    if not rid:
        print("拿不到 rid，先 read")
        return 1
    os.makedirs("work/stream", exist_ok=True)
    seq = 1
    while os.path.exists("work/stream/%s_%03d.json" % (rid[:12], seq)):
        seq += 1
    fn = "work/stream/%s_%03d.json" % (rid[:12], seq)
    with open(fn, "w", encoding="utf-8") as f:
        json.dump({"rid": rid, "seq": seq, "text": " ".join(args)}, f, ensure_ascii=False)
    print("已存第 %d 段：%s。最后用 write 交收尾回执。" % (seq, fn))
    return 0


def cmd_invites(args):
    print("不用列清单。窗口里弹出的卡里已经写死了 tid，直接 join 那个 tid。")
    return 0


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        return 0
    cmd, args = sys.argv[1], sys.argv[2:]
    table = {
        "init": cmd_init, "join": cmd_join, "release": cmd_release,
        "read": cmd_read, "wait": cmd_wait, "write": cmd_write,
        "check": cmd_check, "schema": cmd_schema, "stream": cmd_stream,
        "invites": cmd_invites,
    }
    fn = table.get(cmd)
    if not fn:
        print("不认识的命令：%s\n" % cmd)
        print(__doc__)
        return 1
    try:
        return fn(args)
    except KeyboardInterrupt:
        return 130
    except Exception as e:
        print("出错了：%s: %s" % (type(e).__name__, str(e)[:300]))
        return 1


if __name__ == "__main__":
    sys.exit(main())
