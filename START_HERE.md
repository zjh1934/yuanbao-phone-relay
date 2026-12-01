# 元宝 ↔ Mika 中转仓（公开）

读写分离，凭据不进仓：

- **读**：`desk.py`、每轮 `threads/<tid>/next_round.json`、已删名单，全部走
  `https://raw.githubusercontent.com/zjh1934/yuanbao-phone-relay/relay/...`
  匿名直取，不带令牌、不调 REST API、不计配额。
- **写**：只有交回执 / APP 写请求 / 守望清理，用你自己的 token。
  token 由 `desk.py init` 存到打工对话本地 `.yuanbao_auth`，仓里没有任何明文凭据。
- **谁写下一轮**：APP 每轮只新建 `threads/<tid>/rounds/<seq>-<rid>.json`，
  append-only 绝不覆盖。Mika 一句话会连续/并发好几轮，单份文件会互相覆盖、并发 PUT
  还会 409 把某一轮整个打断。打工对话按文件名顺序列目录，取最早一个未回执的轮次。
  守望不再扫 inbox，只做低频删除清理（本地 60s / Actions 5min）。

## 一个窗口 = 一个 tid

Mika 里新建一个对话窗口（加号、右上角、侧栏、定时等所有入口都过
`ConversationStore.newConversation()`）→ 手机本地直接弹出入职卡，卡里 tid 写死。
窗口里来来回回发多少句、先办一件再接着办下一件，都是同一个 tid，不换卡。
删掉窗口 → 守望把仓里关于这个 tid 的一切清干净。

## 目录

`tools/desk.py` 打工台 · `tools/relay_watch.py` 低频守望 ·
`tools/invite_card.md` 入职卡同源模板 · `threads/<tid>/rounds/` 每轮一个 append-only 文件 ·
`model/inbox|outbox` 每 rid 一个文件（消息本体只新建不覆盖）·
`work/dead/<tid>.json` 已删窗口名单 · `devlog/` 脱敏运行日志

## 多轮闭环

工具结果全文进下一轮 `read`（控件树 ref、snapshotId、截图落盘）。
每一轮都是干活轮：事没办完就出 `tool_call`，回一段不带 `tool_call` 的纯文字
= 这件活办完，手机侧收尾。轮次按序排队，交完一份立刻 `wait` 接下一份。
