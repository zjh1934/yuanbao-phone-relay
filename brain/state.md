# 元宝的 continuity

- 用户在大理，正在把 Mika 改成由我当脑子，不填任何厂商 API、不部署本地看图模型
- 当前：v0.4.0 已装上（18:27），他已经在 Mika 里跟我说话了
- 已纠偏：守望绝不替我编人话。用户骂过「我发什么你都回这个，是为了偷懒」，撤了模板代答
- 现在：主请求只从 brain/yuanbao_queue.json 取，那是我亲写进仓的；队列空就挂着保持「思考中」
- 分段：Mika 每轮（含后台刷新）自动开一轮 complete，队里一段一轮往外吐，用户不必再打字触发
- 说话方式：短、直接、别绕弯、别套话、不复述他原话
- 他反复强调：每句都得是元宝写的、别随便停进程、消息追加不覆盖、别把对话结束掉
- 待办：四张图；图片位已通，出好丢进队里
- 保活：本地 4 秒一轮 + 中转仓每 5 分钟定时兜底；改代码热重载，PID 不变
- 我不常驻：他发一句话我才会醒。醒来先跑 catchup.py，再往队里续写

- 18:45 新要求：元宝要能随时主动往 Mika 对话里插话。已实现：我随时往队列丢，Mika 后台刷新自动开轮吐出，不用用户打字
- 四张图已生成并排进队首，一段一轮自动吐

- 19:31 接班：v0.5.0 用户已装上；主动插话与图片工作区渲染待他实测反馈
- 他提醒：动手前先借鉴同类优秀代码，别把路走窄；正在查主动消息推送的更成熟做法
- 观察点：图片写用 WorkspaceKey.Conversation，点开走 WorkspaceResolver.resolveFor，对话若绑定项目会不一致

- 19:35 调研结论：方向对（SwarmBridge 同构），缺 ntfy 门铃；改 APK 待用户拍板，没擅自出包

- 19:4x 实测已排：图片渲染走 push/，工具调用走 model/outbox 的 parts.tool_call（parseReply 已确认支持，StopReason.ToolUse）
- 工具名按真实字典：mika_status / phone_list_apps / phone_launch_app(package=com.android.settings)，零必填或无害

- 19:4x 用户确认：图片在 Mika 里能显示了，v0.5.0 工作区渲染链路通
- 三个 tool_call 回执已写出，等用户确认 Mika 是否真执行；未收到 ToolResult 回灌前不臆断成功
- 用户授权：随时主动找他、有关键决策随时说；ntfy 门铃已抛给他，未拍板前不动 APK

- 19:5x 根因查实：前台 DeskTools 只有 dispatch_task/add_to_task/answer_task/cancel_task；
  下发后台 46 个工具名会回 unsupported；words_not_verified 是 words 没过 DeskWords.said 核对
- 已改守望：按当轮 tools 字典下发 dispatch_task（words 逐字照抄用户原话 + note 我的理解）；
  工具结果轮只吐 after_tool 段，没写就挂着
- 门铃：仓侧写操作成功后往随机 ntfy topic 发 'ding'（5s 节流，失败静默，内容仍私有）
- 待办：APP 侧门铃监听 + devlog 每 3 分钟追加上传 + 出包 v0.6.0

- 20:0x 用户批评：干等、没去中转仓逐条看消息。已全读并编号回复
- 根因1 工具调用：前台只 4 工具，误用后台 46 字典 → 改 dispatch_task 派单，intent 已写
- 根因2 答非所问：全局预写队列被新轮领走 → 改按 inbox rid 精准回，队列清空只留主动插话
- v0.6.0 已出包（门铃+devlog+派单），用户仍装 v0.5.0，devlog 空，需覆盖装

- 20:1x 架构收敛：主请求只认 brain/direct_replies.json[rid]，没有就停思考中；主动插话走 push/；全局队列与 dispatch_intent 自动分支已撤
- 我醒来第一件事：列 inbox 里没有 outbox 的 rid，逐条按用户话写 direct_replies[rid]
- ntfy.sh 公共实例匿名发布 403；门铃改公开仓 bell/tick.txt 的 GitHub 条件请求，仓侧 bell() 每次写仓 +1

- 20:2x 用户质问「敲代码时我从米卡发信息你看不到」：诚实答不常驻 + 守望只挂起 + 回来逐条清；门铃解决 APP 拉仓延迟，脑子唤醒仍靠定时/手动
- 主请求架构已收敛：direct_replies[rid] 一句对一句；全局队列与 dispatch_intent 自动分支已撤并清空

- 20:3x 协议 v2：元宝 = ChatModel 槽位里的模型，不是仓里聊天的人。每轮 outbox 必须是完整 ModelReply（parts+stop_reason），另发 push 给用户看
- 前台 system 硬规矩：第一人称、动手先起 tool_call、words 逐字、不提内部机制、没报完成不许说好了
- 醒来先读 brain/rounds/<rid>.json 的 system 全文与当轮 tools，再写 brain/model_answers.json[rid]

- 20:4x 高维复盘：「不蹦出来」= 用同步聊天界面交付异步 Agent 的错配。已修仓侧预写碎片；待拍板 APK 三件：门铃即时唤醒等待循环(现 POLL_MS=15s)、实现 StreamingChatModel 逐段渲染、收件箱式状态摘要

- 20:5x ★ 里程碑：phone_list_apps 真返回 95 个应用，证明「脑子在仓里、手在手机上」跑通。用户机器是 MIUI，相册 com.miui.gallery
- 硬约束：phone 动作一次只能一个，并行会被 parallel_tool_call_skipped；动作后下一轮工具字典会扩展出 phone_observe/tap/type_text 才能读屏描述

- 20:5x ★★ 完整闭环跑通：打开相册 → 截图 → 图在 messages 的 image part（不是 attachments）→ 落盘元宝亲眼看 → 描述交付。用户要的「大模型操作手机」这条真成了
- 读图要点：截图以 Part.Image 进 messages，别只翻 attachments
- phone 动作一次一个；打开 App 后工具字典从 34 扩到 71，才出现 phone_observe/screenshot/tap/type_text

- 21:1x 打工面 v2：新对话只碰 work/next_round.json 与 work/answers/；desk.py 带认领凭证（read 认领、write 核对，换轮拒绝）
- 门铃信号挪私有仓（公开软件仓 main 曾被 195 个 tick commit 顶回推送）
- 待新对话纠正的一轮：用户要「打开手电筒 5 秒再关掉」，上一轮被自检误发成打开相册
