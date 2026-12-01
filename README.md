# muxlab — 单连接高多路复用 vs 分级连接池对照实验

在本地 TCP 之上实现一套带独立流编号的多路复用协议，验证：

1. **多请求复用一条后端连接**，响应按 `stream_id` 独立编号匹配；
2. **取消单个请求**只发 `RST`，不误中断同连接其他流；
3. **协议错误隔离整条连接**，但已接收部分响应、不适合重试的请求有单独结果；
4. 用可注入**迟到响应、乱序片段、坏帧/硬关闭**的本地后端，量化比较
   高复用单连接与分级连接池的**队列时间、故障波及面、重试边界**。

## 运行

```bash
python3 -I run_experiments.py                 # 全部 5 场景 × 2 池 × 3 轮
python3 -I run_experiments.py --rounds 1 --scenario proto_err
```

`-I` 隔离模式运行（忽略环境变量与用户 site-packages，仅用标准库）。
结果写入 `results/`：`metrics.json`（原始指标）、`report.md`（断言与结论）、
`charts.svg`（队列时间对比图）。

## 工程结构

| 文件 | 职责 |
|---|---|
| `muxlab/protocol.py` | 长度前缀分帧：`type(1B) + stream_id(4B) + len(4B) + payload`；坏帧/未知类型/超长即 `ProtocolError` |
| `muxlab/server.py` | 本地后端，按流编号并发处理；可注入迟到、乱序、`reset` 硬关闭、`garbage` 坏帧（含在途 DATA 后写坏帧的确定性窗口） |
| `muxlab/client.py` | `MuxConnection`（读循环分发 + 写循环串行发送 + 优先级槽位调度）、`HighMuxPool`、`TieredPool`（priority / shard 两模式）、`RequestHandle` 取消句柄 |
| `muxlab/metrics.py` | 队列时间分位、故障波及、重试/取消计数 |
| `muxlab/experiments.py` | 5 个场景定义、负载构造、正确性断言 |
| `muxlab/report.py` | Markdown / SVG / JSON 报告 |

## 协议与关键语义

帧类型：`REQUEST(1) / DATA(2) / END(3) / RST(4) / GOAWAY(5)`。

- **取消**：`RequestHandle.cancel()` 置取消事件。在途流发一个 `RST` 后结束；
  排队等槽期间取消则一帧不发。服务端收到 `RST` 只取消对应流任务。
- **连接隔离**：读循环遇到坏帧/EOF/重置即 `_kill()`：标记死亡、唤醒全部排队者、
  给每个在途流独立结算，然后池幂等重建连接（并发失败者共享重建任务）。
- **重试边界**：
  - 流状态到达过 `DATA_RECEIVED` → `FAILED_NON_RETRYABLE`，保留部分数据、`attempts==1`，不重发；
  - 未收到任何数据且 `retryable=True` → 退避后在重建连接上重试，最多 `max_attempts` 次；
  - 排队等槽的请求通过 `dead_event` 被立即唤醒转重试，不会永久挂起。
- **优先级调度**：每条连接维护高优/普通两个等待队列，空槽先唤醒高优等待者。

## 五个场景

| 场景 | 注入 | 核心断言 |
|---|---|---|
| `baseline` | 迟到响应 + 乱序片段 | 全部成功，乱序片段重组数据完整 |
| `cancel` | 11 个慢请求中途取消 | RST 两端计数一致、连接零隔离、其余成功 |
| `proto_err` | 在途 DATA 后写坏帧 | 连接隔离 + 重建；已收 DATA 者不可重试、排队者重试成功 |
| `priority` | 60 低优慢请求占队 + 12 高优混入 | 分级池高优排队远低于高复用（实测约 16×） |
| `mixed_stress` | 迟到 + 乱序 + 取消 + 硬关闭 | 波及面 21 vs 7，账目守恒 |

## 实测结论（3 轮聚合，见 `results/report.md`）

- **队列时间**：无故障时两池接近；快慢混合下分级池高优 lane 排队 ~11ms，
  高复用池 ~185ms（队头阻塞）。
- **故障波及**：高复用池一次协议错误波及全部 32 个在途流；分片分级池仅 8 个（单 lane）。
- **重试边界**：已收 DATA 的请求恒为不可重试独立结果，未收数据的请求在重建连接上恢复。
