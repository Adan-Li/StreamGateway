# StreamGateway

高可靠实时数据接入与分发服务（C++17 / Linux）。学习用仿真系统，非量产车载软件。

通过日志回放或 SocketCAN/vcan 接收 CAN 帧，解码为信号，维护最新值与数据质量，经 TCP + epoll 向多个客户端提供发布订阅服务。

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
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j "$(nproc)"
ctest --test-dir build --output-on-failure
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

### 历史本机对比

本机实测（WSL2，20 万帧 × 8 客户端，outbox 2048）：

| 构建类型 | 吞吐 | 说明 |
|---|---|---|
| Debug（`-g`，无优化） | 约 107–121 万 frames/s | 基准 |
| Release（`-O2 -DNDEBUG`） | 约 195 万 frames/s | ≈1.7x |
| Release（`-O3 -DNDEBUG`，CMake 默认） | 约 165–192 万 frames/s | 与 -O2 基本持平，波动更大 |

在这组 WSL2 对比中，加速比约为 1.7x 而非数量级：流水线瓶颈在同步原语
（每帧一次队列锁/条件变量、epoll 唤醒），不在计算，优化选项跨不过锁的边界。
`-O2` 与 `-O3` 的结果差异也支持这一判断。

### 云服务器实测

环境：腾讯云 Ubuntu 24.04，4 核 CPU / 4 GB 内存，GCC 13.3.0，
Release 构建（CMake 默认 `-O3 -DNDEBUG`）。以下均为单次实测结果，不作为其他
机器上的性能承诺。

普通数据场景：

```bash
./build-release/load_test 8 200000 2048
```

| 指标 | 实测结果 |
|---|---|
| 流水线 | 200000 帧，0.132767 秒 |
| 吞吐 | 约 150.64 万 frames/s |
| 客户端接收 | 12919 UPD（97305.9 UPD/s） |
| Broker | dispatched=159236，coalesced=1579321 |
| 丢弃 / 踢出 | dropped=0，kicked=0 |
| 队列年龄 avg / p95 / max | 0 / 0 / 0 ms（毫秒显示精度，不表示零耗时） |
| 每客户端接收行数 | 1614–1617，分布接近 |
| 不变量检查 | OK |

普通 `load_tick` 更新在客户端接收速度落后于生产速度时发生大量同名合并，
本场景未发生队列丢弃或慢客户端踢出。

慢消费者复现（5 万告警帧 × 4 客户端，outbox 4）：

```bash
./build-release/load_test 4 50000 4 alert
```

| 指标 | 实测结果 |
|---|---|
| 流水线 | 50000 帧，0.0552924 秒（约 90.43 万 frames/s） |
| Broker | dispatched=145，coalesced=0，dropped=4，kicked=4 |
| 客户端接收 | 0 UPD；每客户端仅收到 4 字节的 `+OK` |
| 不变量检查 | OK |

4 个客户端全部被踢，告警未按普通状态进行同名合并，慢消费者保护按设计生效。
两种场景的帧数、数据语义、客户端数量和运行时长不同，吞吐数值不应直接横向比较。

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
| ASan（含 LSan 泄漏检测） | ✅ 已有本机验证：66/66 通过（含压测冒烟），无泄漏报告 |
| UBSan（`-fno-sanitize-recover=all`，发现即中止） | ✅ 已有本机验证：66/66 通过 |
| TSan | ✅ 云服务器 Ubuntu 24.04 / GCC 13.3.0：66/66 实际执行通过，包含 vcan 集成测试与压测冒烟，未报告数据竞争 |

ASan/UBSan 状态沿用此前本机验证；本轮云服务器补验的是 TSan 和完整 vcan 路径。
上述 ASan/UBSan 结果包含断线重放（`SUB ... SINCE`）与协议行长度防护合入后的
全部测试。Sanitizer 只能检查实际执行到的路径，不能证明程序不存在所有错误。

旧版 TSan 运行时可能因 Linux 高熵 ASLR 在启动时报告
`FATAL: ThreadSanitizer: unexpected memory mapping`。当
`sysctl vm.mmap_rnd_bits` 返回 `32` 并出现该错误时，可只对测试进程树关闭 ASLR：

```bash
setarch "$(uname -m)" -R scripts/sanitize_check.sh tsan
```

本轮云服务器即使用该方式完成验证，无需修改全局 `vm.mmap_rnd_bits`。该启动错误
不等于测试失败，也不等于发现数据竞争；真正的竞争报告包含
`WARNING: ThreadSanitizer: data race` 及冲突访问调用栈。

`vcan0` 不可用时，`SocketCanSourceTest.ReceivesFramesFromVcan` 会跳过；CTest 会将
该跳过条目计为通过，因此未检查跳过列表时，66/66 不一定代表 66 个用例都实际执行。
本轮 TSan 验证已配置 `vcan0`，第 65 项实际执行并通过，没有跳过用例。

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
# 发测试帧（车速 100 km/h、电量 50、车门状态 1，随后发送告警码 7）：
#   cansend vcan0 100#E8033201
#   cansend vcan0 200#07

# 另开一个终端：
nc 127.0.0.1 7100
SUB vehicle_speed
SUB battery_level
SUB door_status
SUB alert_code
```

两种输入源都实现 `CanSource` 接口（日志回放／SocketCAN 实时），
Ctrl+C 触发优雅退出：源停止 → 队列关闭 → 解码线程退出 → Broker 排空后关闭。

本轮云服务器已验证上述手工链路：客户端收到四个信号的 `good` 更新；约 5 秒
没有新帧后转为 `stale`，采样序列号保持不变；Ctrl+C 后正常输出
`Shutdown complete.`，本次实验无合并、丢弃或慢客户端踢出。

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
