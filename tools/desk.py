#!/usr/bin/env python3
"""打工台：一个 Mika 对话窗口 = 一个 tid = 一个打工对话。

读写分离（这一版的关键）：
  读  —— 全部走 raw.githubusercontent.com 匿名直取，不调 REST API、不计数、
          不带任何令牌。公开仓，拿脚本和读每一轮都是零凭据零配额。
  写  —— 只有「交回执」这一下需要凭据。凭据由 init 存到你自己工作区的
          .yuanbao_auth，不进仓、不进命令、不进公开可读的任何文件。

纯标准库。想审计：python3 -m py_compile desk.py && head -40 desk.py

  python3 desk.py init '<TOKEN>' <TID>   # 只跑一次，凭据落本地
  python3 desk.py join <TID>            # 认领这个窗口（只记本地，不抢单）
  python3 desk.py read                  # 读这一轮（匿名、零配额）
  python3 desk.py wait                  # 交完回执后自动等下一轮，到了立刻整轮摊开
  python3 desk.py write '<JSON>'        # 交回执
  python3 desk.py check '<JSON>'        # 只校验格式
  python3 desk.py schema <工具名>       # 查这一轮某个工具的参数
  python3 desk.py stream '一段'          # 内容长时分几段
  python3 desk.py release               # 放弃这个窗口
"""
import base64
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

REPO = "zjh1934/yuanbao-phone-relay"
BRANCH = "relay"
RAW = "https://raw.githubusercontent.com/%s/%s" % (REPO, BRANCH)
API = "https://api.github.com/repos/%s/contents" % REPO
AUTH_FILE = ".yuanbao_auth"          # 只在打工对话自己的工作区，绝不进仓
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


def token():
    return load_state().get("token", "").strip()


def tid():
    return load_state().get("tid", "").strip()


# ---------------------------------------------------------------- 匿名读（零配额）
def raw_get(path, tries=2):
    """公开仓 raw 直取；?t= 破 CDN 缓存。不调 REST、不计数、不带凭据。

    永不抛异常：
      404（文件还没生出来 / 窗口刚建 / 名单里没有我）= 正常「不存在」，秒回 None；
      超时 / 5xx = CDN 抽一下，短重试一次，还不行也返回 None（当「暂时没活」）。
    之前把 404 和超时都当故障重试 3×30s，新窗口 join 完 read 干等三分多钟，
    就是「超时了，raw_get 重试慢」那个现象。总耗时上限约 11 秒。
    """
    for i in range(tries):
        url = "%s/%s?t=%d" % (RAW, urllib.parse.quote(path, safe="/"),
                              time.time_ns() // 1000 + i)
        try:
            with urllib.request.urlopen(
                urllib.request.Request(url, headers=UA), timeout=8
            ) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code < 500:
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


# ---------------------------------------------------------------- 写回执（唯一要用凭据的地方）
def api_call(path, method="GET", body=None, tok=None):
    url = API + "/" + urllib.parse.quote(path, safe="/")
    headers = {
        "Authorization": "Bearer " + (tok or token()),
        "Accept": "application/vnd.github+json",
        "User-Agent": "yuanbao-desk/1.0",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if method == "GET":
        url += "?ref=" + BRANCH
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read())
        except Exception:
            return e.code, {}
    except Exception as e:
        return -1, {"message": str(e)}


def sha_of(path):
    c, d = api_call(path)
    if c == 200 and isinstance(d, dict):
        return d.get("sha")
    return None


def put_new(path, content, msg):
    """只新建，不覆盖：同一轮重复交不会把回执改掉。"""
    for attempt in range(3):
        c, _ = api_call(path)
        if c == 200:
            return "skip"
        sha = sha_of(path)
        body = {
            "message": msg,
            "content": base64.b64encode(content.encode("utf-8")).decode(),
            "branch": BRANCH,
        }
        if sha:
            body["sha"] = sha
        c2, _ = api_call(path, "PUT", body)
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
        print("用法：python3 desk.py join <TID>")
        return 1
    st = load_state()
    st["tid"] = args[0].strip()
    save_state(st)
    print("已认领窗口 %s。这个窗口里来来回回多少句、多少件活，都是同一个 tid。" % st["tid"])
    print("不用列清单、不用抢、不用重新认领。")
    return 0


def cmd_release(args):
    if os.path.exists(AUTH_FILE):
        os.remove(AUTH_FILE)
    print("已退出这个窗口。")
    return 0


def clean_words(s):
    import re
    s = re.sub(r"<context[\s\S]*?</context>", " ", s or "")
    s = re.sub(r"附件:\S+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def user_text(page):
    """取真正的用户那一句。

    Mika 每轮会在 messages 末尾追加 [Current background, ...] / <context ...> /
    <request ...> 这类运行时注入，它们 role 也是 User 但不是用户说的话。
    之前从后往前取，把背景文本当成「用户这一句」，打工对话会看到莫名其妙的一句。
    """
    import re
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
    """窗口是不是被删了：只认守望写下的明确名单，一个请求，404 秒回。"""
    try:
        mark = raw_get("work/dead/%s.json" % t)
        return bool(mark and mark.strip())
    except Exception:
        return False


def build_view(page, t):
    """把这一轮摊开打印。messages 一字不裁，截图落盘。"""
    out = []
    names = [x.get("name") for x in page.get("tools", [])]
    is_bg = any(str(n).startswith("phone_") for n in names)
    out.append("=" * 64)
    out.append("窗口 tid : %s" % t)
    out.append("本轮 rid : %s" % page.get("rid", ""))
    out.append("第几步   : %s" % page.get("task_step", 1))
    out.append("任务状态 : %s" % json.dumps(page.get("task_state"), ensure_ascii=False))
    out.append("=" * 64)
    out.append("""
【先读这一段 · 每一轮都要重新读】
下面【system 全文】就是 Mika 给这一轮的全部规矩：要不要出 tool_call、
出哪一个、工具结果回来下一步怎么接、什么时候可以收尾，全写在里面。
它不是上一轮的副本 —— 前台轮通常只有 4 个工具，任务一旦派下去，
下一轮会换成几十个 phone_* 工具的后台执行轮，system 也整段换掉。
所以每一轮都照「这一轮 read 出来的那一份」来，绝不沿用上一轮的印象。
交完回执不是结束：立刻 python3 desk.py wait（或再 read 一次），
新轮次到了就整段摊开，接着干，别自己拿旧 rid 死等。
本轮工具数 %d，%s。
""" % (len(names), "这是后台执行轮，直接出真正动作" if is_bg else "这是前台轮，按规矩派活"))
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
                fn = os.path.join(FRAMES, "%s_%s.png" % (page.get("rid", "r")[:12], i))
                try:
                    with open(fn, "wb") as f:
                        f.write(base64.b64decode(p["base64"]))
                    parts.append({"type": "image", "file": fn,
                                  "w": p.get("w"), "h": p.get("h"),
                                  "note": "请打开亲眼看"})
                except Exception:
                    parts.append({"type": "image", "note": "落盘失败"})
            else:
                parts.append(p)
        out.append(json.dumps({"role": m.get("role"), "parts": parts},
                             ensure_ascii=False))
    out.append("\n【回执形状】\n%s" %
               json.dumps(page.get("output_shape", {}), ensure_ascii=False, indent=2))
    st = page.get("task_state") or {}
    if st.get("status") == "done":
        out.append("\n【上一件活已经结束。这一轮是新的一句，按它重新开始。】")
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
    page = raw_json("threads/%s/next_round.json" % t)
    if not isinstance(page, dict):
        page = {}
    if not page.get("rid"):
        print("窗口 %s 已经认领好了，暂时还没有一轮记录。" % t)
        print("在 Mika 这个窗口里发一句，APP 会把那一轮写进仓；等一下再 read，别拿模板凑一份。")
        return 0
    print(build_view(page, t))
    return 0


def current_page():
    t = tid()
    if not t:
        return None, None
    return t, raw_json("threads/%s/next_round.json" % t)


def validate_reply(o):
    parts = o.get("parts")
    if not isinstance(parts, list) or not parts:
        return False, "parts 不能为空"
    t, page = current_page()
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


def cmd_wait(args):
    """交完回执后自动等下一轮；一到就把整轮（含 system 全文 / tools / 工具结果）摊开。

    打工对话不用自己写 sleep 循环、也不要只比对 rid 字符串 —— 那样会守着旧 rid
    错过已经生成的新一轮。这里盯 rid 和 messages，变了立刻完整打印。
    """
    t = tid()
    if not t:
        print("还没认领窗口。")
        return 1
    try:
        limit = int(args[0]) if args else 20
    except Exception:
        limit = 20
    limit = max(1, min(limit, 60))
    first = raw_json("threads/%s/next_round.json" % t) or {}
    rid0 = first.get("rid")
    n0 = len(first.get("messages") or [])
    print("已交的轮次 %s，等 Mika 把工具结果 / 下一轮写进仓…" % str(rid0)[:20])
    for i in range(limit):
        time.sleep(4)
        page = raw_json("threads/%s/next_round.json" % t)
        if not isinstance(page, dict):
            continue
        rid1, n1 = page.get("rid"), len(page.get("messages") or [])
        if (rid1 and rid1 != rid0) or (rid1 == rid0 and n1 != n0):
            print("\n新轮次到了（rid %s → %s）：" % (str(rid0)[:16], str(rid1)[:16]))
            print(build_view(page, t))
            return 0
        if i % 5 == 4:
            print("  …还在等（%ds），没抛异常也没拿模板凑" % ((i + 1) * 4))
    print("暂时还是同一轮。稍后再 wait / read，别硬交重复回执。")
    return 0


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
    t, page = current_page()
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
    print("已交 %s（%s）。工具结果回来会进同一窗口的下一轮，接着 read。" % (rid[:12], sr))
    return 0


def cmd_schema(args):
    if not args:
        print("用法：python3 desk.py schema <工具名>")
        return 1
    _, page = current_page()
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
    _, page = current_page()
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
        "read": cmd_read, "wait": cmd_wait, "write": cmd_write, "check": cmd_check,
        "schema": cmd_schema, "stream": cmd_stream, "invites": cmd_invites,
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
