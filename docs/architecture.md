# StreamGateway 整体框架

> 学习路径：先读本文件建立全局图景 → 按 `docs/learning_topics.md` 补知识点 →
> 用 `docs/interview_qa.md` 自测。

## 一句话定位

模拟车载 CAN 数据链路的学习型实时分发系统：日志回放 → CAN 帧 → 解码成信号 →
TCP 发布订阅分发给多个客户端。

## 模块地图

```
include/stream_gateway/ + src/
├── can_frame.h            CAN 帧（id、dlc、8 字节数据、观测时间戳）
├── can_log_reader.*       解析 candump -L 风格日志行（同步、跳过坏行并计数）
├── log_replay_source.*    生产者线程：读日志 → 按时间戳节流 → push 到帧队列
├── socket_can_source.*    另一种生产者：SocketCAN/vcan 实时帧（实现同一接口）
├── can_source.h           生产者抽象接口：start/join/request_stop/running
├── bounded_queue.h        有界阻塞队列（满则生产者阻塞，空则消费者阻塞，可关闭）
├── can_decoder.*          信号数据库 + 帧解码（原始字节 → 物理值 + 质量判定）
├── signal.h               三态质量（good/invalid/stale）、SignalValue、SignalUpdate
├── signal_repository.*    线程安全"最新值"仓库 + 每信号有界重放历史（本次新增）
├── eventfd_notifier.*     eventfd 封装：生产者 notify()，broker epoll 等待并 drain
├── broker.*               epoll + timerfd 线程：协议解析、订阅管理、扇出、慢消费者保护
├── main.cpp               装配以上所有组件 + 信号驱动的优雅退出
└── tools/load_test.cpp    进程内压测：完整流水线 + N 个真实 TCP 客户端
```

## 线程模型（4 条线程 + 1 个 epoll 循环）

| 线程 | 位置 | 职责 | 阻塞点 |
|---|---|---|---|
| 回放源线程 | `LogReplaySource::run` | 读日志、节流、推帧 | 队列满 / 节流睡眠 / EOF |
| 解码线程 | `main.cpp` 的 lambda | pop 帧、解码、写仓库、推更新 | 帧队列空 |
| Broker 线程 | `Broker::run` | epoll_wait、收命令、扇出、stale 检查 | epoll_wait（eventfd/timerfd/socket 唤醒） |
| 监控线程 | `main.cpp` 的 lambda | 轮询 SIGINT 标志和源状态 | 100ms 睡眠 |

关键不变量：**仓库只有解码线程写**；**broker 的客户端表只有 broker 线程碰**；
两者之间的同步全部通过 `BoundedQueue<SignalUpdate>` + `eventfd` 完成。

## 一帧数据的完整旅程（面试必考，要能白板画出来）

```
demo.log 一行: (1698661234.250000) vcan0 123#DEADBEEF
  │
  ▼  CanLogReader::read_next          解析失败→跳过并计数，不中断回放
LogReplaySource::run                  按上一帧时间戳差节流（可倍率/可中断）
  │ queue_.push(frame)                帧队列满→生产者阻塞（天然背压）
  ▼
decoder: frame_queue.pop              空→阻塞
  decode_frame(frame, db)             按 frame.id 查 SignalSpec 表
                                      raw = 小端字节序提取
                                      value = raw * scale + offset
                                      越界→invalid，否则 good
  repository.apply(update)            seq+1、存最新值、记入重放历史
  update_queue.push(update)           满了则阻塞（背压第二级）
  notifier.notify()                   eventfd 计数+1（每批帧一次，合并唤醒）
  ▼
Broker::run: epoll_wait 被 eventfd 唤醒
  notifier.drain()                    读掉计数（真正数据在队列里，fd 只是门铃）
  dispatch_updates: try_pop 全部
    对每个订阅了该信号的客户端: enqueue_to_client
      普通更新: outbox 里已有同名信号→替换旧值（合并，coalesced++）
      告警:     不可合并；outbox 满且全是告警→标记 kicked（慢消费者踢出）
  EPOLLOUT 可写时 flush_client: outbox→pending→send（EAGAIN 则等下次 EPOLLOUT）
  ▼
客户端收到: UPD vehicle_speed 12.5 good 3 42
                              值    质量 age  seq
```

旁路：`timerfd` 每 `stale_check_interval`（1s）到期 →
`publish_stale_signals` → 仓库里 good 且超过 `signal_stale_after`（5s）未更新的
信号降级 stale 并推给订阅者。每个"stale 发作期"只转一次，恢复更新自动回 good。

## 优雅关闭序列（Ctrl+C 时会发生什么）

```
SIGINT → g_shutdown_requested = 1（仅置标志，处理器里不做任何事）
监控线程发现 → source.request_stop()      中断节流睡眠
源线程 → queue.close()                    帧队列关闭，push/pop 的等待者全部唤醒
解码线程 → pop 返回 false → 退出循环
        → update_queue.close()            更新队列关闭
main → 轮询等 update_queue 排空（每 5ms 补一次 notify 防丢唤醒）
broker.stop() → eventfd 唤醒 epoll 循环 → running=false → 循环退出
broker.join() → 关闭所有客户端 fd
```

要点：关闭方向永远是"上游先停、队列关闭、下游排空"，
任何线程都不强杀另一条线程。

## 本次新增的两块（改造点）

1. **有界断线重放**：`SignalRepository` 每信号保留最近 64 条更新；
   `SUB <signal> SINCE <seq>` 先重放缺失窗口再进实时流；窗口被挤出返回
   `-ERR history expired` 要求客户端重新同步（拒绝静默丢数据）。
2. **协议行长度防护**：未终止命令超 4KB 直接断连（`clients_kicked_protocol_violation`），
   杜绝慢速 DoS。

## 已知边界（能主动讲这些 = 加分）

- 单解码线程是全局串行点（保序的取舍，实测瓶颈在同步原语不在计算）
- 内存级重放，覆盖短暂断连；持久化 spool 是演进方向
- 无鉴权/TLS（明确定位为学习仿真系统）
- TSan 在 WSL2 上受内核地址布局限制，需原生 Linux
