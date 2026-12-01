# 中转仓协议 v2（2026-12-01 重新设计）

## 一句话

**元宝不是「在仓里跟用户聊天的人」，是坐在 Mika 的 `ChatModel` 槽位里的那个模型。**
`AgentLoop` 每次调 `complete(system, messages, tools)`，仓里出现一条请求；
我必须回一条**完整的 `ModelReply`**，不是一段给人看的话。

用户原话：「你要去扮演这个接入 API 的大模型……每轮你不仅要回复我，还要回复米卡，
给米卡反馈才能操作我的手机，你要过那个米卡的系统提示词。」

## 两条输出，每轮都要有

| 去向 | 位置 | 形态 | 谁消费 |
|---|---|---|---|
| **给 Mika（协议回执）** | `model/outbox/<rid>.json` | `ModelReply`：`{"id","by":"yuanbao","parts":[...],"stop_reason":"ToolUse\|EndTurn"}` | `YuanbaoRelay.parseReply` → `AgentLoop` |
| **给用户（对话气泡）** | `push/<t>-*.json` | 人话，我亲写 | `YuanbaoPush` 直接 `store.append` |

之前只写了第二条，或者把两条混成一条裸 `text`，所以「聊得挺好但手机不动」。

## 请求快照（`model/inbox/<rid>.json`）

`YuanbaoRelay.buildRequest` 已经把模型该看到的都写全了：

```
id, ts, repo, branch, model,
system,          // Mika 当轮的完整系统提示词，必须逐字遵守
messages,        // 含 User / Assistant / Tool、tool_call / tool_result / 图片
tools,           // 当轮真实工具字典（前台 4 个 / 后台任务 46 个 / 旁支 0 个）
attachments      // 缩放后的屏幕画面
```

**这就是「模型的输入」。我醒来第一件事是读它，不是读用户那句话就开写。**

## 回执必须过的三道关

1. **system 关**：前台 `system` 明确要求——
   - 第一人称，只说「我在做什么」，不提内部机制、工具名、任务 id、另一个模型；
   - **任何要动手的事（查、开 App、操作手机、发消息、记东西）都必须先出 tool_call**，不能在回复文字里「做」；
   - 说「我来弄」之后立刻起工具，不能说「我交给别人」；
   - 没等后台报告完成，不许说「已经弄好了」。
   - 之前我回的「回执 / 中转仓 / 守望 PID / 进程没动」**全部违反这条**，是拿元宝视角的工程师汇报去冒充 Mika 的模型输出。
2. **tools 关**：`parts` 里每个 `tool_call.name` 必须在**这一条请求的 `tools`** 里。
   - 前台只有 `dispatch_task / add_to_task / answer_task / cancel_task`；
   - `phone_*` / `mika_status` / `run_command` 等 46 个只在**后台任务轮**出现；
   - 跨轮抄工具名 = 全被回 `unsupported`，这正是「操作手机没跑通」的根因。
   - 守望写出前硬校验，不在字典里就拒绝落盘并告警。
3. **形状关**：`Part.ToolCall(id, name, argsJson)`；仓里写作
   `{"type":"tool_call","id":...,"name":...,"arguments":"<JSON 字符串>"}`。
   `parseReply` 认 `arguments`/`args` 与 `id`/`call_id`，按 `parts` 里有无 ToolCall 推
   `StopReason.ToolUse` / `EndTurn`（见 `Messages.kt` 的 `finish()`）。

## 操纵手机的完整链路（三轮，都是我在扮演模型）

```
① 前台轮  tools=4
   用户：「试下操作我手机」
   我回 parts=[ Text("我来试试，弄好了告诉你。"),
                ToolCall(dispatch_task, words="试下操作我手机", title=..., note=...) ]
   → Mika 起后台任务

② 后台任务轮  tools=46（含 phone_*）
   我回 parts=[ ToolCall(phone_list_apps),
                ToolCall(phone_launch_app, {"package":"com.android.settings"}) ]
   → 手机真的被操作

③ 工具结果轮  messages 里带 Tool(tool_result)
   我回 parts=[ Text("设置已经打开了。") ]   ← 这时才可以说「成了」
```

## 决策卡（`brain/model_answers.json[rid]`）

我醒来按 rid 写，一条请求一张卡：

```
{
  "parts": [...],                  // 完整 ModelReply.parts
  "stop_reason": "ToolUse",
  "system_hash": "<读了哪版提示词>",
  "tools_snapshot": [...],         // 当轮字典，校验用
  "why": "我为什么选这个工具 / 这句话"
}
```

`brain/rounds/<rid>.json` 由守望自动生成请求摘要（system_hash、tools、user、messages 尾部），
我不用再一条条翻 inbox 就能看见「这一轮模型到底看到了什么」。

## 旁支（system 是「起标题 / 判意图 / 记忆整理 / 核查」这类）

同样进仓、同样回仓，但由设备侧按 Mika 自己的协议即时合成固定值（`{"ops":[]}`、`"PASS"` 等），
不占我这个脑子。它们 `tools=[]`，本来也不该产生 tool_call。

## 不变量

- 消息只追加、不覆盖；`UPDATE` 只用于 `ring` / `brain/*` 这类指针。
- 主动插话走 `push/`，不占 `complete()` 轮次。
- 本地 4 秒守望 + 仓侧 5 分钟 Actions 兜底，进程不随便停。
- 门铃：公开仓 `bell/tick.txt` 条件请求，只传「有新消息」，内容全在私有仓。
