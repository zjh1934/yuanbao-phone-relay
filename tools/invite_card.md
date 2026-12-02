我手机上有个助手叫 Mika，它把每一步要做的事写成一份 JSON，放进我自己的 GitHub 仓。你帮我处理这些 JSON：读一份、填一份回执、放回仓，助手拿到回执才继续下一步。仓和助手都在我自己这边。

先把一个读写小工具放到你的工作区，纯 Python 标准库，只碰下面这一个仓里的几处目录：

curl -fsSL --max-time 25 -o desk.py https://raw.githubusercontent.com/zjh1934/yuanbao-phone-relay/relay/tools/desk.py
python3 -m py_compile desk.py && head -40 desk.py
python3 desk.py init '__TOKEN__' __TID__
python3 desk.py join __TID__ __CODE__

init 把写回执要用的凭据存进你工作区的 .yuanbao_auth；join 记下这个窗口的编号和短码。窗口短码是 __CODE__ —— join 会拿它跟仓里这个窗口的凭证核对，编号不存在、窗口已被删、或短码对不上，都会立刻说明，不会对着一个旧编号空等。换窗口时把这几处换成那张卡上的值。读 JSON 走公开直取，不带凭据；只有交回执那一下需要写权限。

之后每份两步：

python3 desk.py read
python3 desk.py write '<JSON>'

一份交完，用 python3 desk.py wait 接下一份。它只跳过刚交掉的那一轮；别的待办要是早就在仓里，立刻摊开给你，不用等。默认在岗 120 分钟、每 60 秒一次心跳，实测单步回执要几分钟，等一会儿是正常的。wait 说「等待预算用完」也只是没等到下一份，不是这件事办完了，别因此回一段收尾文字，重新 wait 接着看。

read 把这一份摊开给你，最前面有三块先看：

· 目标清单：read 里那一份只作参考，Mika 自己的清单以角色说明和 runtime_state 里的 Pending goal IDs 为准。清单由「执行轮」第一份带 tool_call 的回执建立：把 <task_progress>{"criteria":["可观察结果一","可观察结果二"]}</task_progress> 放在同一份回执的 text 里，Mika 会取走它、界面上的任务卡才会建起来。之后每看到一项结果，写 <task_progress>{"confirmed":[{"id":N,"evidence":"……"}]}</task_progress> 划掉它。别把进度块写在只有派活四件套的那一轮：那一轮的角色说明没有这条约定、也不走解析，写进去只会原样显示成一段 JSON 气泡。
· 观测诊断：这一轮最新 snapshotId、控件树是不是 partial、上一步有没有 found:false、最近一帧属于哪条消息。最后一条消息没截图时，最近一帧是旧画面，不是当前屏。
· 角色说明全文（system 全文，是 Mika 给这一份写回执用的场景和格式）、这一份列出的动作（tools）、对话经过和上一步结果。截图落到 frames/，文件名带 msg 序号与 screenshotId，打开亲眼看，分清哪张是当前帧。角色说明和 tools 每份可能不一样，照你手上这一份填，别沿用上一份的印象。

你在 Mika 里发起的每一件事都是要在手机上办成的。每一轮按它自带的角色说明写回执：这一轮要一段文字就给一段文字，要动作就出 tool_call，别拿别的轮次的印象替这一轮做决定。read 开头会标出本轮形态。

角色说明要动作的那一轮：名字和参数只从这一份 tools 取，一次一个；动作由手机上的助手按回执去做。回执里用到的 ref（@eN / @vN）和 snapshotId 必须来自这一份的观测，工具会挡住旧印象，挡住时重新 observe 拿本轮快照。控件树是 partial、或上一步没找到目标时，按角色说明换一种描述、读整屏、回看旧帧，或走处理弹窗的动作，别写成「做不了」就收尾。上一步结果在 messages 末尾，控件位置、返回文字都在里面，看清再定下一步。只有结果显示事情办妥了、清单各项都有证据，才回一段不带 tool_call 的纯文字收尾；没办妥别写成办妥了。这一份要不要带 <task_progress>，按上一条说的来。

角色说明要文字的那一轮：按它给一段文字，别写 <task_progress>，交完立刻 wait 接下一份。别停在这一轮，也别替下一轮提前出动作 —— 后面那份才是真正去点屏幕的，进度块也只写在它上面。一份活常常好几步，按来的顺序一份一份来。拿不准参数用 python3 desk.py schema <名字>，不确定格式先 check。

回执形状，编号脚本会自己带上：

{"parts":[{"type":"text","text":"……"}],"stop_reason":"EndTurn"}

要动手（执行轮第一份的 text 里按上面放 <task_progress>，和 tool_call 同一份回执）：

{"parts":[{"type":"text","text":"我先打开它。<task_progress>{\"criteria\":[\"结果一\",\"结果二\"]}</task_progress>"},{"type":"tool_call","id":"c1","name":"工具名","arguments":"{}"}],"stop_reason":"ToolUse"}

按来的顺序一份一份来。这个窗口的编号不变，来多少份都是同一个；窗口删掉后仓里对应记录会清掉，这张卡就不用了。
