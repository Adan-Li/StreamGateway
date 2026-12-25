# StreamGateway

高可靠实时数据接入与分发服务（C++17 / Linux）。学习用仿真系统，非量产车载软件。

通过日志回放（后续支持 SocketCAN/vcan）接收 CAN 帧，解码为信号，维护最新值与数据质量，经 TCP + epoll 向多个客户端提供发布订阅服务。

## 架构

```
CAN 接收线程 (LogReplaySource)
  → BoundedQueue<CanFrame>            有界阻塞队列，带关闭/丢弃指标
  → 单解码线程 (can_decoder → SignalRepository)
  → BoundedQueue<SignalUpdate> + eventfd
  → Broker 线程 (epoll + timerfd + TCP)
  → 多个订阅客户端
```

第一版只用单解码线程，保持处理顺序。

## 目录结构

```
include/stream_gateway/   公共头文件
  bounded_queue.h         有界阻塞队列（容量、关闭、丢弃三类指标）
  can_frame.h             CAN 帧定义
  can_log_reader.h        candump -L 风格日志解析（同步）
  log_replay_source.h     日志回放工作线程（EOF 关闭队列）
  signal.h                信号值 / 数据质量 / 信号更新
  can_decoder.h           信号数据库 + CAN 帧解码
  signal_repository.h     线程安全最新值仓库 + 超时降级 stale
  eventfd_notifier.h      eventfd 封装（生产者通知）
  broker.h                TCP 发布订阅 Broker（epoll + timerfd）
src/                      实现
tests/                    GoogleTest 单元/集成测试（66 个）
demo.log                  生成的示例回放日志
```

## 构建与测试

```bash
cmake -S . -B build
cmake --build build
./build/stream_gateway_tests     # 单元 + 集成测试
```

## 压测

```bash
./build/load_test                      # 默认：4 客户端 × 10 万帧
./build/load_test 8 200000 2048        # 8 客户端 × 20 万帧
./build/load_test 4 50000 4 alert      # 慢消费者复现：告警洪泛 + 极小 outbox
```

工具在进程内搭建完整流水线并连接 N 个真实 TCP 客户端，输出：
吞吐（frames/s、UPD/s）、Broker 队列时延（UPD age_ms 的 avg/p95/max）、
合并/丢弃/踢出指标、每客户端接收量。不变量失败时退出码非零，
已注册为 ctest 冒烟用例（`load_test_smoke`）。

本机实测（WSL2，20 万帧 × 8 客户端，outbox 2048）：

| 构建类型 | 吞吐 | 说明 |
|---|---|---|
| Debug（`-g`，无优化） | 约 107–121 万 frames/s | 基准 |
| Release（`-O2 -DNDEBUG`） | 约 195 万 frames/s | ≈1.7x |
| Release（`-O3 -DNDEBUG`，CMake 默认） | 约 165–192 万 frames/s | 与 -O2 基本持平，波动更大 |

加速比只有 ~1.7x 而非数量级：流水线瓶颈在同步原语（每帧一次
队列锁/条件变量、epoll 唤醒），不在计算，优化选项跨不过锁的边界。
`-O2` 与 `-O3` 无差异也印证了这一点。

慢消费者复现（5 万告警帧 × 4 客户端，outbox 4）：

| 结果 |
|---|
| 4 客户端全部被踢（kicked=4），各自仅收到 `+OK`，告警 UPD 零送达——慢消费者保护按设计生效 |

## Sanitizer 验证

一键跑三种 Sanitizer（各自独立构建目录，互不污染）：

```bash
scripts/sanitize_check.sh            # ASan + UBSan + TSan
scripts/sanitize_check.sh asan       # 只跑某一种
```

对应的手动配置方式：`cmake -S . -B build-asan -DSTREAMGATEWAY_SANITIZER=asan`。

当前验证状态：

| Sanitizer | 状态 |
|---|---|
| ASan（含 LSan 泄漏检测） | ✅ 66/66 通过（含压测冒烟），无泄漏报告 |
| UBSan（`-fno-sanitize-recover=all`，发现即中止） | ✅ 66/66 通过 |
| TSan | ⚠️ 编译链接通过；WSL2 6.6+ 内核的地址布局导致 TSan 运行时启动即报 `unexpected memory mapping`（用空程序可复现，属 WSL 环境限制），需在原生 Linux 主机上运行 |

注：上述 ASan/UBSan 结果包含断线重放（`SUB ... SINCE`）与协议行长度
防护合入后的全部测试。`vcan0` 不可用时，对应 SocketCAN 实时接口测试会跳过；
CTest 会将该跳过条目计为通过，因此 66/66 不等同于 66 个用例都实际执行。

gdb 调试 Sanitizer 构建时，出错现场就是第一现场
（`-fno-sanitize-recover` 与 `halt_on_error` 保证不继续执行）。

## 运行

```bash
./build/stream_gateway demo.log 7100 [speed]
./build/stream_gateway --can vcan0 7100

# speed：回放倍率。0（默认）= 全速，1 = 实时，2 = 2 倍速快进
# vcan 环境准备（真实 Linux 主机）：
#   sudo modprobe vcan
#   sudo ip link add dev vcan0 type vcan
#   sudo ip link set up vcan0
# 发测试帧：cansend vcan0 123#DEADBEEF

# 另开一个终端：
nc 127.0.0.1 7100
SUB vehicle_speed
SUB alert_code
```

两种输入源都实现 `CanSource` 接口（日志回放／SocketCAN 实时），
Ctrl+C 触发优雅退出：源停止 → 队列关闭 → 解码线程退出 → Broker 排空后关闭。

## 订阅协议

客户端 → Broker（每行一条命令）：

| 命令 | 说明 |
|---|---|
| `SUB <signal>` | 订阅；立即收到当前值（若存在） |
| `SUB <signal> SINCE <seq>` | 订阅并重放序列号大于 `<seq>` 的保留更新，然后进入实时流；窗口已被挤出缓冲区时返回 `-ERR history expired for <signal>`，客户端需退回普通 `SUB` 重新同步 |
| `UNSUB <signal>` | 取消订阅 |
| `GET <signal>` | 查询当前值 |
| `PING` | 保活探测 |
| `STATS` | 一行式运行指标（连接数、分发/合并/丢弃/踢出计数、队列深度与丢弃计数） |

Broker → 客户端：

```
+OK / +PONG / -ERR <reason>
UPD <signal> <value> <quality> <age_ms> <seq>
+STATS <key=value ...>
```

`quality`：`good`（有效）/ `invalid`（越界）/ `stale`（超时未更新）。

## 关键取舍（当前版本）

- **慢消费者**：每客户端带容量限制的 outbox。普通更新按信号合并旧值
  （`updates_coalesced`）；告警不可合并/丢弃，outbox 被告警塞满则断连
  （`clients_kicked_slow_consumer`）。所有丢弃与断连都有指标。
- **断线重放（有界）**：`SignalRepository` 为每个信号保留最近 64 条
  更新（可配置），`SUB <signal> SINCE <seq>` 先重放缺失窗口再进入实时
  流；窗口被挤出缓冲区时明确报错而非静默跳过，客户端退回普通
  `SUB` 重新同步。这是内存级重放，覆盖短暂断连，不替代持久化 spool。
- **协议防护**：单条未终止命令的缓冲上限 `max_command_line_bytes`
  （默认 4KB），超限直接断连（`clients_kicked_protocol_violation`），
  杜绝恶意/故障客户端靠不发换行符撑爆内存。
- **超时检测**：Broker 用 timerfd 周期检查仓库，good 信号超过
  `signal_stale_after` 未更新即降级 stale 并推给订阅者。每个超时周期
  只转换一次，恢复更新后自动回到 good。
- **时间戳语义**：`CanFrame.timestamp` 保留日志原始时间（供后续回放
  节流使用，不能直接和 `steady_clock::now()` 比较）；
  `SignalValue.updated_at` 是网关观测时刻，用于 age 与超时判断。

## 已知边界 / 后续方向

- [x] 按日志时间戳节流回放（含倍率参数，`ReplayPacing`；
      `request_stop()` 可中断睡眠；乱序时间差不等待）
- [x] SocketCAN/vcan 实时输入源（`CanSource` 接口 + `SocketCanSource`；
      错误帧/RTR 跳过计数；poll+超时轮询实现停止，最坏退出延迟 100ms，
      换取少一个 fd 与更简单的代码）
- [x] 压测工具（`tools/load_test`，吞吐/时延/慢消费者指标）
- [x] 有界断线重放（`SUB ... SINCE <seq>`，内存级，窗口挤出明确报错）
- [x] 协议行长度防护（`max_command_line_bytes`，超限断连）
- [ ] DBC 文件加载替代硬编码信号表
- [ ] 持久化 spool（磁盘级断线重放，替代有界内存缓冲）
- [ ] 鉴权与 TLS
- [ ] 故障注入框架、指标导出（Prometheus 等，`STATS` 命令已覆盖进程内查询）
