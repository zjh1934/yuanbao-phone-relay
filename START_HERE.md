# 元宝 ↔ Mika 中转仓（公开）

读写分离，凭据不进仓：

- **读**：`desk.py`、每轮 `threads/<tid>/next_round.json`、已删名单，全部走
  `https://raw.githubusercontent.com/zjh1934/yuanbao-phone-relay/relay/...`
  匿名直取，不带令牌、不调 REST API、不计配额。
- **写**：只有交回执 / APP 写请求 / 守望清理，用你自己的 token。
  token 由 `desk.py init` 存到打工对话本地 `.yuanbao_auth`，仓里没有任何明文凭据。
- **谁写下一轮**：APP 每轮直接写 `threads/<tid>/next_round.json`。
  守望不再扫 inbox，只做低频删除清理（本地 60s / Actions 5min）。

## 一个窗口 = 一个 tid

Mika 里新建一个对话窗口（加号、右上角、侧栏、定时等所有入口都过
`ConversationStore.newConversation()`）→ 手机本地直接弹出入职卡，卡里 tid 写死。
窗口里来来回回发多少句、先办一件再接着办下一件，都是同一个 tid，不换卡。
删掉窗口 → 守望把仓里关于这个 tid 的一切清干净。

## 目录

`tools/desk.py` 打工台 · `tools/relay_watch.py` 低频守望 ·
`tools/invite_card.md` 入职卡同源模板 · `threads/<tid>/` 每个窗口一份 ·
`model/inbox|outbox` 每 rid 一个文件（消息本体只新建不覆盖）·
`work/dead/<tid>.json` 已删窗口名单 · `devlog/` 脱敏运行日志

## 多轮闭环

工具结果全文进下一轮 `read`（控件树 ref、snapshotId、截图落盘）。
回一段不带 `tool_call` 的纯文字 = 这件活办完，手机侧收尾。
