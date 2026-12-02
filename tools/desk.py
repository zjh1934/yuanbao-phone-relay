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
LAST_FILE = ".yuanbao_last"      # 刚交掉回执的 rid：wait 只跳过它，不再跳过当前待办
# Mika 派完任务后会自己开一轮「只说话」的确认轮：tools 只有这四个。
# 这一轮按它自带的 system 只该回一段文字；真正点屏幕的轮次 tools 远不止这四个。
# 用它区分本轮形态，不靠上游文案硬编码，也不另写一套规矩。
TALK_TOOLS = {"dispatch_task", "add_to_task", "answer_task", "cancel_task"}
# APP 等回执上限 20 分钟；超过 25 分钟仍无回执的轮次，手机侧早已 conclude，
# 写回执也没人收。跳过它，别让队列永远卡在一个死轮次上（文件仍保留）。
STALE_ROUND_TTL = 25 * 60
_LAST_STALE = 0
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
            page.setdefault("task_step", 1)
            page.setdefault("task_state", {"status": "working", "step": 1})
            page.setdefault("output_shape", {})
            page.setdefault("user", "")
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
    """
    global _LAST_STALE
    items = {}
    _LAST_STALE = 0
    for name in list_rounds(t, fresh=fresh):
        m = re.match(r"^\d+-(.+)\.json$", name)
        rid = m.group(1) if m else name[:-5]
        page = read_page("threads/%s/rounds/%s" % (t, name))
        if not isinstance(page, dict) or not page.get("rid"):
            continue
        ts = int(page.get("ts") or 0)
        if ts and int(time.time()) - ts > STALE_ROUND_TTL and not has_reply(page["rid"]):
            _LAST_STALE += 1
            continue        # 手机侧已超时停住，别占着队列头
        if not has_reply(page["rid"]):
            items[page["rid"]] = (page.get("seq") or page.get("ts") or 0,
                                  name, page)
    # 兜底只在主路径里没有待办时才跑：rounds 正常时一次都不扫 inbox，
    # 避免为了「万一漏写」把 128 个文件全读一遍。
    if not items:
        try:
            for rid, page in inbox_pages(t):
                if rid not in items and not has_reply(rid):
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


def is_exec_round(page):
    """本轮 tools 里有没有「派活四件套」之外的动作 → 这一轮是执行轮。"""
    names = {t.get("name") for t in (page.get("tools") or [])
             if isinstance(t, dict)}
    return bool(names - TALK_TOOLS)


def extract_progress(page):
    """从历史 Assistant 文本里抽出 <task_progress> 的 criteria 和 confirmed。

    第一轮的 criteria 是用户要的可观察结果；后面的 confirmed 是每一步用证据
    划掉的项。这份清单跨轮存活，避免「交完一份就以为整件活办完了」。
    """
    criteria, done = [], set()
    for m in page.get("messages", []):
        for p in m.get("parts", []):
            if p.get("type") != "text":
                continue
            txt = str(p.get("text", ""))
            for mm in re.finditer(r"<task_progress>(.*?)</task_progress>", txt, re.S):
                try:
                    o = json.loads(mm.group(1))
                except Exception:
                    continue
                for i, c in enumerate(o.get("criteria") or [], 1):
                    if isinstance(c, dict):
                        c = c.get("text") or c.get("label") or str(c)
                    if i not in [x["id"] for x in criteria]:
                        criteria.append({"id": i, "text": str(c), "done": False})
                for c in o.get("confirmed") or []:
                    if isinstance(c, dict):
                        done.add(int(c.get("id", 0)))
                    elif isinstance(c, int):
                        done.add(c)
    for c in criteria:
        if c["id"] in done:
            c["done"] = True
    return criteria


def task_view(page, t, is_exec=True):
    """只作参考：把本轮 messages 里的进度块与本地缓存拼成一份清单。

    Mika 自己的清单由上游 TaskProgressTracker 管：进度块必须写在「执行轮」
    的回执文本里，AgentLoop 的 CompletionPlanBlock 才会取走、剥离、建出
    界面上那张 0/N 卡；下一轮用 runtime_state 的 "Pending goal IDs" 提醒。
    这里不再往仓里写平行的 task.json —— 那份上游根本不认，写再多也关不掉
    卡片，还白烧配额。
    """
    local = {}
    try:
        local = json.load(open(TASK_FILE, encoding="utf-8"))
    except Exception:
        pass
    base = local.get("criteria") or []
    cur = extract_progress(page)
    merged = {}
    for c in base + cur:
        if not isinstance(c, dict) or "id" not in c:
            continue
        k = int(c["id"])
        prev = merged.get(k, {"id": k, "text": "", "done": False})
        merged[k] = {"id": k, "text": c.get("text") or prev["text"],
                     "done": bool(prev.get("done") or c.get("done"))}
    rows = [merged[k] for k in sorted(merged)]
    try:
        json.dump({"criteria": rows, "ts": int(time.time())},
                  open(TASK_FILE, "w", encoding="utf-8"), ensure_ascii=False)
    except Exception:
        pass
    if not rows:
        if is_exec:
            return ('【目标清单 · 参考】这一轮还没有 criteria。按 system 要求，'
                    '在第一个 tool_call 的同一份回执文本里写 '
                    '<task_progress>{"criteria":["结果一","结果二"]}</task_progress>，'
                    'Mika 的任务卡才会建起来。\n')
        return ('【目标清单 · 参考】这一轮按角色说明给文字即可；'
                '清单由执行轮第一份带 tool_call 的回执建立，别在这一轮写。\n')
    left = [c for c in rows if not c["done"]]
    out = ["【目标清单 · 参考，以本轮 system 与 runtime_state 的 Pending goal IDs 为准】"]
    for c in rows:
        out.append("  %s %d. %s" % ("✓" if c["done"] else "□", c["id"], c["text"]))
    if left:
        if is_exec:
            out.append('还有 %d 项没有证据标记完成：继续出 tool_call；看到结果就在同一份'
                       '回执文本里写 '
                       '<task_progress>{"confirmed":[{"id":N,"evidence":"……"}]}</task_progress>'
                       ' 划掉它。' % len(left))
        else:
            out.append("还有 %d 项没有证据标记完成。这一轮按角色说明给文字，"
                       "交完立刻 wait 接执行轮去推进。" % len(left))
    else:
        out.append("清单各项都有确认证据；仍要按本轮 system 判断能否收尾。")
    return "\n".join(out) + "\n"


def observation_view(page):
    """把最新工具结果里的观测质量、定位失败、帧时序挑到最前面。"""
    msgs = page.get("messages") or []
    last = None
    for m in reversed(msgs):
        for p in m.get("parts", []):
            if p.get("type") == "tool_result":
                last = str(p.get("content", ""))
                break
        if last is not None:
            break
    flags = page.get("observation_flags") or {}
    out = ["\n【本轮观测诊断 · 先看这个再决定下一个动作】"]
    if page.get("frame_is_current") is False:
        out.append("· 这一轮最后一条消息没有截图。最近一帧是 msg[%s] 的旧画面，"
                   "不是当前屏；别拿它当现在的界面来点。" % page.get("frame_index", "?"))
    if page.get("latest_snapshot_id"):
        out.append("· 本轮最新 snapshotId：%s。回执里引用的 ref / snapshotId 必须来自本轮观测。" %
                   page["latest_snapshot_id"])
    if flags:
        out.append("· APP 标注的观测标记：%s" % json.dumps(flags, ensure_ascii=False))
    if last:
        try:
            o = json.loads(last)
        except Exception:
            o = {}
        if isinstance(o, dict):
            for k in ("treeQuality", "imageReason", "screenChangedDuringRead",
                      "readable", "found", "reason", "snapshotId", "screenshotId",
                      "total", "truncated", "currentApp"):
                if k in o:
                    out.append("· %s = %s" % (k, json.dumps(o[k], ensure_ascii=False)[:120]))
            if o.get("treeQuality") in ("partial", "unusable"):
                out.append("· 控件树是部分的，再 observe 也补不全：按 system 走 visibleText + 截图，"
                           "或用 phone_find_visually / phone_describe，别说「看不清」就收尾。")
            if o.get("found") is False or o.get("reason") == "not_found":
                out.append("· 上一步没找到目标：换一种描述、用屏上精确文字、phone_describe 读整屏、"
                           "view_past_screens 回看旧帧，或 handle_obstacle / phone_back 绕开弹窗；"
                           "工具字典里有这些，别退化成一句纯文字。")
            screen = o.get("screen") or {}
            if isinstance(screen, dict):
                for k in ("snapshotId", "full", "truncated", "treeQuality"):
                    if k in screen:
                        out.append("· screen.%s = %s" % (k, json.dumps(screen[k], ensure_ascii=False)[:100]))
    out.append("· 截图落在 frames/，文件名带 msg 序号与 screenshotId；打开亲眼看，分清哪张是当前帧。")
    return "\n".join(out) + "\n"


def validate_refs(o, page):
    """回执里引用的 ref / snapshotId 必须在本轮 messages 里出现过。

    stale ref 是最容易静默点错元素的坑：树一变旧 @eN 全作废。宁可挡回
    重新 observe，也不要让动作打到一个不确定的目标上。
    """
    blob = json.dumps(page.get("messages", []), ensure_ascii=False)
    for p in o.get("parts") or []:
        if p.get("type") != "tool_call":
            continue
        a = p.get("arguments") or p.get("args") or "{}"
        a = a if isinstance(a, str) else json.dumps(a, ensure_ascii=False)
        refs = re.findall(r'@[ev]\d+', a)
        snaps = re.findall(r'"snapshotId"\s*:\s*"([^"]+)"', a)
        for r in refs:
            if r not in blob:
                return False, ("回执用了 %s，但这一轮的观测里没有它。先出 phone_observe / "
                               "phone_find_visually 重新拿本轮 ref，别用旧印象。" % r)
        for sn in snaps:
            if sn not in blob:
                return False, ("回执用了 snapshotId %s，本轮观测里没有。重新 observe 拿当前快照。" % sn)
    return True, ""


def build_view(page, t, pos=1, total=1):
    """把这一轮摊开打印。messages 一字不裁，截图落盘。"""
    names = [x.get("name") for x in page.get("tools", [])]
    out = []
    out.append("=" * 64)
    out.append("窗口 tid : %s" % t)
    out.append("本轮 rid : %s   （待办 %d/%d）" % (page.get("rid", ""), pos, total))
    out.append("第几步   : %s" % page.get("task_step", 1))
    out.append("任务状态 : %s" % json.dumps(page.get("task_state"), ensure_ascii=False))
    out.append("=" * 64)
    ex = is_exec_round(page)
    out.append(task_view(page, t, ex))
    out.append(observation_view(page))
    if ex:
        progress_hint = (
            '\n【进度块只写在执行轮】这一轮是真正去点屏幕的那一轮。第一次出 '
            'tool_call 时，把 <task_progress>{"criteria":["可观察结果一",'
            '"可观察结果二"]}</task_progress> 放在同一份回执的 text 里，'
            'Mika 的 AgentLoop 会取走它、界面上的任务卡才会建起来。之后每看到'
            '一项结果，写 <task_progress>{"confirmed":[{"id":N,'
            '"evidence":"……"}]}</task_progress> 划掉它。'
            '别把进度块写在只有派活四件套的那一轮：那一轮 system 没有这条约定、'
            '也不走 AgentLoop，写进去只会原样显示成一段 JSON 气泡。\n')
    else:
        progress_hint = (
            '\n【这一轮别写进度块】按角色说明给文字就行。<task_progress> 只在'
            '真正去点屏幕的执行轮第一份带 tool_call 的回执里写；写在这一轮'
            '没人解析，会原样显示成 JSON 气泡。交完立刻 wait 接下一份。\n')
    out.append("""
【先读这一段 · 每一轮都要重新读】
下面【system 全文】就是 Mika 给这一轮的全部规矩：要不要出 tool_call、
出哪一个、工具结果回来下一步怎么接、什么时候可以收尾，全写在里面。
【tools】就是这一轮能动的手，工具名和参数只从这一份取 —— 轮与轮之间
工具集会变、system 也会整段变，绝不沿用上一轮的印象。
每一轮按它自带的角色说明写回执：这一轮要一段文字就给一段文字，要动作
就出 tool_call，别拿别的轮次的印象替这一轮做决定。角色说明要动作的那一轮，
事没办完就继续出 tool_call（一次一个动作），只有确实办成了才回纯文字收尾；
角色说明要文字的那一轮，按它给文字，交完立刻 python3 desk.py wait 接下一份，
别停在这一轮，也别替下一轮提前出动作。
上一步的工具结果会进下一轮 messages（控件树 ref、snapshotId 都在里面），
截图自动落盘请打开亲眼看。按序来，不挑、不跳、不拿旧 rid 死等。
本轮工具数 %d，本轮形态：%s。
%s
""" % (len(names), "执行轮" if ex else "按角色说明回文字的轮次", progress_hint))
    out.append("【这一轮的角色说明 system 全文】（按它来写这一轮）\n")
    out.append(page.get("system", "") or "（与上一轮相同）")
    out.append("\n\n【这一轮能用的工具 tools】\n")
    out.append(json.dumps(page.get("tools", []), ensure_ascii=False, indent=2))
    out.append("\n【用户这一句】\n%s" % (clean_words(user_text(page)) or "（见下方 messages）"))
    out.append("\n【messages 全文：含上一步工具结果、控件树 ref / snapshotId】\n")
    for i, m in enumerate(page.get("messages", [])):
        parts = []
        for p in m.get("parts", []):
            if p.get("type") == "image" and p.get("base64"):
                os.makedirs(FRAMES, exist_ok=True)
                sid = p.get("screenshot_id") or p.get("screenshotId") or "-"
                fn = os.path.join(FRAMES, "%s_msg%02d_s%s.png" % (
                    page.get("rid", "r")[:12], i, sid))
                try:
                    with open(fn, "wb") as f:
                        f.write(base64.b64decode(p["base64"]))
                    role = ("本轮最新帧" if i == page.get("frame_index")
                            else "旧帧：上一步的屏幕，不是当前屏")
                    parts.append({"type": "image", "file": fn,
                                  "w": p.get("w"), "h": p.get("h"),
                                  "screenshot_id": sid, "frame_role": role,
                                  "note": "请打开亲眼看；%s" % role})
                except Exception:
                    parts.append({"type": "image", "note": "落盘失败"})
            else:
                parts.append(p)
        out.append(json.dumps({"role": m.get("role"), "parts": parts},
                             ensure_ascii=False))
    out.append("\n【回执形状】\n%s" %
               json.dumps(page.get("output_shape", {}), ensure_ascii=False, indent=2))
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
    items = all_pending(t, fresh=True)
    pending = [p for _, _, p in items]
    name, page = (items[0][1], items[0][2]) if items else (None, None)
    stale = _LAST_STALE
    if stale:
        print("【已跳过 %d 份等待过久的旧轮次】手机侧早已停住，写回执也没人收；"
              "在 Mika 这个窗口再发一句会生成新的一份。" % stale)
    if not page:
        # 兼容旧版单份 next_round.json（还没升级 APP 的窗口）
        legacy = raw_json("threads/%s/next_round.json" % t)
        if isinstance(legacy, dict) and legacy.get("rid"):
            lts = int(legacy.get("ts") or 0)
            if not (lts and int(time.time()) - lts > STALE_ROUND_TTL):
                print(build_view(legacy, t, 1, 1))
                return 0
        print("窗口 %s 已核对，暂时没有待办轮次。" % t)
        print("在 Mika 这个窗口里发一句，APP 会把那一轮写进仓；等一下再 read，别拿模板凑一份。")
        return 0
    try:
        pos = [p.get("rid") for p in pending].index(page.get("rid")) + 1
    except ValueError:
        pos = 1
    print(build_view(page, t, pos, len(pending)))
    if len(pending) > pos:
        print("\n【注意】后面还有 %d 个待办轮次，交完这一份立刻 wait 接着处理，别停。" % (len(pending) - pos))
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
    if page:
        ok, why = validate_refs(o, page)
        if not ok:
            print("没交：%s" % why)
            return 1
    rid = o.get("rid") or (page or {}).get("rid")
    if not rid:
        print("拿不到 rid，先 read")
        return 1
    sr = o.get("stop_reason") or (
        "ToolUse" if any(x.get("type") == "tool_call" for x in o["parts"]) else "EndTurn")
    body = json.dumps({"id": rid, "by": "desk", "thread": t,
                       "parts": o["parts"], "stop_reason": sr},
                      ensure_ascii=False)
    res = put_new("model/outbox/%s.json" % rid, body, "desk: 回执 %s" % rid[:12])
    if res == "skip":
        print("这一轮已经有回执了，跳过重复提交。")
        return 0
    if res != "created":
        print("写仓没成：%s" % res)
        return 1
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
        minutes = int(args[0]) if args else 120
    except Exception:
        minutes = 120
    minutes = max(1, min(minutes, 480))
    last = load_last()
    print("刚交掉 %s，在岗等这个窗口别的待办轮次（%d 分钟，每 60 秒一次心跳）…"
          % (last[:20] or "（无记录）", minutes))

    def find():
        return next_pending(t, skip_rid=last or None, fresh=True)

    # 别干等第一个 60 秒：Mika 的几轮常常同时进仓，交完一份时下一份早就在了。
    name, page = find()
    if page:
        print("\n下一份待办轮次已在仓里：")
        print(build_view(page, t, 1, 1))
        return 0
    for i in range(minutes):
        time.sleep(60)
        if is_gone(t):
            print("这个窗口已被删掉。不是任务完成；去 Mika 新窗口复制新卡。")
            return 2
        name, page = find()
        if page:
            print("\n新待办轮次到了：")
            print(build_view(page, t, 1, 1))
            return 0
        if i % 5 == 4:
            print("  …还在岗（%d 分钟）。这是等待，不是完成；别因此回一段收尾文字。"
                  % (i + 1))
    print("【等待预算用完，不是任务完成】这件活没结束，也不是没轮次。"
          "重新 python3 desk.py wait 接着在岗。")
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
