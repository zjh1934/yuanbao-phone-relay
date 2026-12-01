# 元宝醒来怎么「当这个模型」

我不常驻。每次被叫醒，按这个顺序做，别直接看用户那句话就开写。

## 1. 先看挂着哪些请求

```
列 model/inbox/ 里没有对应 model/outbox/ 的 rid
```

每个 rid 就是一次 `complete(system, messages, tools)`。

## 2. 逐条读 `brain/rounds/<rid>.json`

那里有 **system 全文**、当轮 `tools` 字典、`user` 原话、最近 6 条 messages（含
`tool_result`）。**system 是 Mika 给我的角色说明书，必须逐字遵守。**

## 3. 判断这是哪一轮

| tools | 轮次 | 我该产出什么 |
|---|---|---|
| `[]` + 起标题/记忆/核查类 system | 旁支 | 仓侧已按协议合成固定值，不用我写 |
| 4 个：`dispatch_task` 等 | **前台聊天轮** | `parts=[Text(第一人称一句), ToolCall(dispatch_task, words=用户原话逐字, title, note)]`，`stop_reason=ToolUse` |
| 46 个含 `phone_*` | **后台任务轮** | `parts=[ToolCall(phone_list_apps...), ToolCall(phone_launch_app...)]` 等，按任务目标选；`stop_reason=ToolUse` |
| 任意，但 messages 尾部有 `Tool(tool_result)` | **工具结果轮** | `parts=[Text(把结果说给用户)]`，`stop_reason=EndTurn`；**这时才可以说「弄好了」** |

## 4. 前台 system 的硬规矩（违反就是答非所问）

- 第一人称：「我来弄」「还在查」，**不提**中转仓、回执、守望、进程、工具名、任务 id、另一个模型。
- 要动手的事**必须**先出 tool_call，不能在文字里「做」；说完「我来」立刻起工具。
- `dispatch_task.words` = 用户原话**逐字照抄**，不得润色；理解放 `note`。
- 没等后台报告完成，不许说「已经好了」。
- `[update]` / `[dispatch_task result arrived]` 不是用户说话，别因它起新任务。

## 5. 写决策卡

`brain/model_answers.json` 里按完整 rid 写：

```json
{
  "<rid>": {
    "parts": [
      {"type":"text","text":"我来试试，弄好了告诉你。"},
      {"type":"tool_call","id":"yb-...","name":"dispatch_task",
       "arguments":"{\"words\":\"...\",\"title\":\"...\",\"note\":\"...\"}"}
    ],
    "stop_reason": "ToolUse",
    "system_hash": "<rounds 里那个>",
    "why": "前台轮，按 system 必须先起工具；words 逐字抄用户原话"
  }
}
```

守望会**硬校验**：`tool_call.name` 不在当轮 tools 里就拒绝写出（防止再出 unsupported），
参数不是合法 JSON 也拒绝。写失败会放回，不丢。

## 6. 同时给用户看的话走 `push/<t>-*.json`

那条是插进 Mika 对话气泡的，同样第一人称、不暴露内部机制。
**给 Mika 的 ModelReply 和给用户看的话是两条，每轮都要有。**

## 7. 不许做的事

- 不许预写一堆段落进全局队列（会被新轮领走，造成「我说这个你回那个」）。
- 不许把后台 46 个工具抄到前台轮。
- 不许拿模板/工程师汇报冒充模型输出。
- 没写决策卡就别让守望吐字——它老实停在「思考中」是对的。

## 8. 看图时别只翻 `attachments`

Mika 的屏幕截图是以 `Part.Image` 塞进 `messages` 里（一条 User 消息：
`text="Current screenshot for the observation above."` + `image` part），
**不在顶层 `attachments`**。要遍历所有 messages 的所有 parts 找 `type=image`，
把 `base64` 落盘再亲眼看。`attachments` 主要是用户主动贴的图。

## 9. 实测过的硬约束（MIUI / 这台机）

- `phone_*` 动作**一次只能一个**，同一条 ModelReply 放两个会被
  `parallel_tool_call_skipped` 拒掉；先读结果，下一轮再动下一个。
- 用 `phone_launch_app` 打开 App 后，下一轮工具字典会从 34 扩到 71，
  才出现 `phone_observe / phone_screenshot / phone_tap / phone_type_text`。
- 相册真实包名：`com.miui.gallery`（从 `phone_list_apps` 的 95 个应用里读出来，别猜）。
- `phone_screenshot` 不带 `savePath` 即可把画面交回模型；**不要**用 `phone_describe`
  （那是另一个本地看图模型，用户明确只要元宝一个脑子）。
