# v0.9.0 · 三端对齐：Mika 对话的生死 = 仓里那份的生死

## 用户要的那句话

> 我删掉这个对话，仓库里关于这个对话的东西就全部删掉；我新建这个对话，
> 仓里就多一个。三端要对齐。

能实现，v0.9.0 已经做完。

## 三端各干什么

| 端 | 删对话 | 新建对话 |
|---|---|---|
| **APP** | patch `ConversationStore.delete()` → `YuanbaoLifecycle.onDeleted(tid)`：后台写 `work/tombstones/<tid>.json` + 重算存活快照 | 第一次发请求生成 `work/invites/<tid>.json`、`push/invite-<tid>.json`、`threads/<tid>/`；快照里多一项 |
| **守望** | `gc_once()`：按墓碑/快照把该 tid 的一切删光 | `publish_next_round()` 自然多一个 thread |
| **打工对话** | `desk.py read/join` 读快照+墓碑 → 明确回「已被删，去 Mika 复制新卡」，并释放本地认领 | `join <tid>` 直连新卡 |

## APP 侧怎么知道「删了」

`ConversationStore` 里本来就有 `fun delete(conversationId: String)`，补丁在它第一行插
一句全限定名调用（不改上游 import）：

```kotlin
com.wangzan101.mika.settings.YuanbaoLifecycle.onDeleted(conversationId)
```

`delete()` 是 `@Synchronized`，所以 `onDeleted` 里**所有网络活全部丢到后台协程**，
同步部分只做一件事：起协程，立刻返回，不挡 UI。

`YuanbaoLifecycle.sync()` 每轮请求顺带跑一次，读
`ConversationStore.shared(context).list(includeArchived = true)`（归档也算活着）+ 当前打开的
对话，写 `work/conversations.json`：

```json
{"ts":..., "by":"mika-app", "alive":["uuid-1","uuid-2",...]}
```

内容没变就一个请求都不发；**本地一个对话都没有时不写空快照**（防止守望误清）。

## 守望 GC 删什么

对每个已删 tid：

- `threads/<tid>/` 整棵（next_round、answers/、stream/ 的每一段）
- `work/claims/<tid>.json`、`work/invites/<tid>.json`、`push/invite-<tid>.json`
- `model/inbox/<rid>.json`、`model/outbox/<rid>.json`
- `work/consumed/<rid>.json`、`brain/rounds/<rid>.json`、`work/answers/<rid>.json`
- `model/stream/<rid>/`、`work/stream/<rid>/` 全部分片
- `events/*.jsonl` 里带该 tid 或 rid 的行（按内容过滤重写）
- 墓碑本身
- 留一条 `work/gc-log.jsonl`：`{"ts","by":"relay-gc","tids", "files"}` —— 不含任何对话内容

`_legacy`（旧包没带 thread 的请求）永远不参与 GC。
`devlog/` 是设备诊断日志，不归属某个对话，保留。

## 防误删（这层不能省）

- 墓碑立即生效；快照兜底
- 快照必须 `by == "mika-app"`、`alive` 非空、`ts` 在 2 小时内，否则不采信
- APP 不写空快照
- `dead_tids()` 有 60 秒缓存，`once()` 每 5 轮（约 20 秒）跑一次 GC 判定；
  全量删除只在「墓碑出现」或「快照内容变化」时发生，不是每轮扫全仓
- 仓侧 5 分钟兜底 `--once` 也会跑一次 GC

## 打工端

`desk.py` 新增 `is_gone(tid)`：`read` 和 `join` 都先查。已删就打印
「这个 Mika 对话已被你删掉，仓里关于它的东西都清干净了。别再守着它」，
删掉本地 `.desk_thread.json` / `.desk_current.json`，等新卡。
`join` 直接拒绝已删 tid，不会硬写一个孤儿 claim。

## 硬边界

- 删对话是 APP 侧事件。如果用户直接在 GitHub 网页删仓文件，APP 不知道，
  下次 `sync()` 会把快照写回来，守望按快照判定（属于兜底路径）
- 删除瞬间若有请求正在 `complete()` 挂起等回执，它会被 GC 一起清掉；
  Mika 侧那一轮会超时停下，属于预期
- 私有仓 `events/` 是 append-only 流水，GC 会按内容过滤重写分片，
  这是唯一一处「改写历史」——为了把该对话的内容真的清干净

## 怎么用（用户）

1. 装 v0.9.0（覆盖，别卸载）
2. Mika 里删掉任意对话 → 几秒到几分钟内，仓里那个 tid 的一切消失
3. Mika 里新起对话发一句 → 仓里多一份入职卡 + thread + 快照项
4. 打工对话守着旧卡会自己说「已被删，去复制新卡」，不会串台

---

## v0.9.0 补：多轮闭环（用户提的「好几轮来来回回 / 什么算结束」）

### 查上游源码查到的真实机制

`AgentLoop.start()` 是一个 step 循环：每步 `ModelCaller.askRouted(history, specs, ...)` →
模型回 `ModelReply` → 有 `Part.ToolCall` 就执行，`Part.ToolResult` 追加进 `history` →
下一步把**整段 history** 再发给模型。截图轮的用户文本是固定的
`Current screenshot for the observation above.`（`prompts/feedback/loop.md` 的
`screenshot_note`），动作结果里直接带 `screen.tree` 差分，不用每步再观察。
结束条件：模型回**没有 tool_call 的纯文本** → `conclude()` → `TaskState.Succeeded`；
或调 `end_not_done` / `answer_task` / `cancel_task` / `hand_to_user`；或步数用尽。
`ModelCaller.finish()` 也是按 parts 里有没有 ToolCall 定 `ToolUse` / `EndTurn`。

### 我们之前四处断了

1. **旧轮挡路**：`publish_next_round` 把同一 thread 的未回请求按**文件名**排序取第一条，
   而 rid 前缀是随机 hash、时间在后半段 —— 等于随机挑一条。APP 早已超时放弃的旧轮
   永远排在前面，新的工具结果轮顶不上来，状态卡就一直挂着。
2. **字段丢了**：APP 写的是 `args` / `call_id` / `is_error`，守望 `_page` 只保留
   `arguments` / `callId`，上一步工具调用的参数和结果编号直接消失。
3. **内容裁了**：`desk.py read` 把 `tool_result` 裁到 200 字。控件树几千字里
   `ref=@e48`、`snapshotId=p1` 全在后面，模型只看得到开头，下一步必然瞎点。
4. **没有完成态**：`next_round` 没待办时只写 `{}`，read 永远说「在岗，不结束」。

### 现在

- 按 `ts` 排序取**最新**一条未回主请求；超过 10 分钟没回执的旧轮标
  `work/stale/<rid>.json` 后跳过（只新建、留痕、内存去重不刷配额）
- `next_round` 里 `messages[-16:]` **全字段不裁**：`args` / `call_id` / `is_error` /
  `content` / `image.base64` 原样给打工对话
- `desk.py read` 完整打印工具结果（上限 2 万字），截图落盘 `frames/`，
  followup 轮明说「这是上一步结果回来的下一步」
- 新增 `threads/<tid>/task_state.json`：`working / done / interrupted` + step +
  done_reason。每交一次回执由 `mark_task()` 更新，判定跟 `AgentLoop` 同一套：
  无 tool_call 的纯文本或 end 类工具 → `done`；新一句使步数回退 → 重置 working；
  15 分钟无新轮次 → `interrupted`（APP 超时，不是完成）
- `read` / `loop` 在 done 时明确「这件活结束，等下一句」，不再假装还在跑

### 单测

`relay_daemon/e2e_multiturn.py`：模拟「去抖音直播间发弹幕」5 步来回，
验旧轮不挡路、9403 字控件树全文与 `@e119` 都在、`args` 保留、状态卡
working→done→新活重置、desk read 输出 11318 字含完整结果与 done 提示。全绿。
