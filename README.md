# yuanbao-phone-relay

Mika 的「脑子」放在这个仓里。**一个零上下文的新对话认领一个 Mika 对话，然后持续在岗。**

> 打工者只看 `START_HERE.md`。下面其余目录是工程区，读了不会更懂，只会稀释注意力。

## 三端对齐

| 端 | 改动 |
|---|---|
| APP（`YuanbaoRelay.kt`） | `buildRequest` 带 `thread` = `ConversationStore.currentChat()` 的对话 id；`YuanbaoPush` 按 thread 插话；实现 `StreamingChatModel` 让分片边到边显示 |
| 中转仓（守望） | 按 `thread` 分目录发布、认领表、未认领清单、按 thread 消费回执 |
| 打工的新对话（`desk.py`） | `claim` 认领一个对话，`read` 读该对话的 `next_round.json`，`write` / `stream` 交回执，一直在岗 |

`complete()` 的签名里没有 conversationId，所以 APP 只能取「当前打开的对话」；
取不到或旧请求一律归 `_legacy`，至少不会把多个对话混成一条全局队列。

## 打工面

| 路径 | 作用 |
|---|---|
| `START_HERE.md` | 入职卡（不含凭据） |
| `tools/desk.py` | 零依赖客户端：`threads` / `claim` / `read` / `schema` / `stream` / `write` / `check` / `say` / `loop` / `daemon` |
| `threads/<对话>/next_round.json` | 该对话当前一轮：**Mika 自带 system 原文 + 当轮 tools + 对话（含截图）+ 用户原话 + 回执文件形状** |
| `threads/<对话>/answers/` | 整条回执 |
| `threads/<对话>/stream/<轮次>/NNN.json` | 复杂任务分多段；见到 `final` 才合并代发 |
| `work/claims/<对话>.json` | 认领表：谁先写谁拥有这个 Mika 对话 |
| `work/unclaimed.json` | 有活但没人认领的对话 |
| `work/live.md` | 在岗面板 |
| `work/STOP.json` / `RESUME.json` | 停 / 恢复领新活（**守望进程本身永不退出**） |
| `work/consumed/` | 已代发留痕，只新建 |

`work/next_round.json` 已废弃（旧全局单份指针，会把多个对话混在一起）。

## 协议两侧（守望负责，新对话不碰）

- `model/inbox/<rid>.json` — Mika 每轮完整快照，含 `thread`
- `model/outbox/<rid>.json` — 完整 `ModelReply`，由守望从各 thread 的 answers/stream 代发并硬校验工具名
- `model/stream/<rid>/NNN.json` — 分段镜像，APP 按 rid 逐段 `onText`
- `push/` — 主动插进对话气泡的话；带 `thread`，`YuanbaoPush` 只落到那个对话

## 工程区（不要给新对话看）

`notes/`、`brain/`、`debug/`、`events/`、`frames/`、`devlog/`、`tools/relay_watch.py`、`tools/gc.py`。

## 不变量

- 消息只追加、不覆盖；`PUT` 只用于指针类文件（`next_round` / `unclaimed` / `live` / `STOP`），且内容不变就不写。
- 工具名必须来自**当轮** tools 字典（前台 4 个 / 后台任务轮 34→71 个），跨轮抄会被拒。
- 手机动作一次只发一个；截图在 `messages` 的 `image` part 里，不在 `attachments`。
- 本地 4 秒守望 + 仓侧 5 分钟 Actions 兜底 + `supervisor.py` 子进程守护。
- 门铃在私有仓 `bell/tick.txt`，只传「有新消息」；公开软件仓旧 tick 已停更。
