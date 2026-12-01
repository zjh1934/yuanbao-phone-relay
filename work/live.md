# 在岗说明

一个 Mika 对话窗口 = 一个 tid = 一张入职卡。新对话用卡上的编号和短码 join，只处理这个窗口的轮次。

仓里 `threads/<tid>/rounds/` 是 append-only 轮次流水；`threads/<tid>/task.json` 是跨轮目标清单。
`desk.py wait` 默认在岗 120 分钟，等待预算用完不等于任务完成。

守望只做「删掉窗口后清理仓」这一件低频活，不参与轮次投递，也不扫 inbox。
