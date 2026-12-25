# 辅助学习知识点

按"学到什么程度"分级：★ 知道概念即可，★★ 能讲清原理，★★★ 能结合本项目代码讲。

---

## 1. 线程同步基础（贯穿全项目）

### 互斥锁 + 条件变量 ★★★
- **学什么**：`mutex` 保护临界区；`condition_variable` 的 `wait(lock, predicate)`
  形态（防虚假唤醒）、`notify_one` vs `notify_all` 的选择。
- **在哪里**：`bounded_queue.h`（两个 CV：`not_full_`/`not_empty_`）；
  `log_replay_source.cpp` 的 `stop_cv_`。
- **自测**：为什么 `wait` 要放在 `while` 里而不是 `if`？为什么队列关闭要
  `notify_all` 而不是 `notify_one`？

### 原子操作与内存序 ★★
- **学什么**：`std::atomic` 的基本操作；`memory_order_acquire/release/acq_rel`
  成对使用的发布-订阅语义；什么时候用 seq_cst 就够、什么时候要认真选。
- **在哪里**：`broker.cpp` / `log_replay_source.cpp` 里的 `running_.store(true, release)`
  配 `load(acquire)`——保证线程启动后能看到之前初始化的数据。
- **自测**：`stop()` 里 `running_.store(false)` 后为什么要 `notifier_.notify()`？
  不 notify 会怎样（epoll_wait 永久阻塞）？

### 线程生命周期 ★★
- **学什么**：`join` vs `detach`；析构函数里 join 的惯用法；
  跨线程请求停止的标准模式（置标志 + 唤醒阻塞点）。
- **在哪里**：所有源/Broker 的析构；`CanSource` 接口的 `request_stop` 契约。

---

## 2. Linux IO 多路复用（Broker 的核心）

### epoll ★★★
- **学什么**：`epoll_create1` / `epoll_ctl(ADD/MOD/DEL)` / `epoll_wait`；
  LT（水平触发，默认）vs ET（边沿触发）的区别；为什么这里用 LT + 非阻塞 fd；
  `EPOLLOUT` 的语义（"可写"不是"写完了"）。
- **在哪里**：`broker.cpp` 的 `run()` 循环、`update_interest()`（根据
  pending/outbox 动态注册 EPOLLOUT）、`accept4` 循环读到 EAGAIN。
- **自测**：为什么 accept 要用 `for(;;)` 循环？（一次 epoll 事件可能对应多个已完成连接）
  为什么 `EPOLLOUT` 写完后要 `EPOLL_CTL_MOD` 去掉它？（否则 busy-loop）

### eventfd ★★★
- **学什么**：eventfd 是"计数器 + 等待队列"，适合做线程间门铃；
  非阻塞写 EAGAIN 的含义（计数器已满，丢一次加一无妨）。
- **在哪里**：`eventfd_notifier.cpp`（总共 30 行，值得逐行读）；
  生产者解码线程 → broker 的唤醒通道。
- **自测**：为什么数据不从 eventfd 传，只把它当信号量用？（真正的数据在
  `BoundedQueue` 里；fd 只负责唤醒，这正是"不要拿 fd 当数据通道"的经典模式）
  和 pipe 比为什么选 eventfd？（少一个 fd、语义就是个计数器、内核开销小）

### timerfd ★★
- **学什么**：用 fd 表达的定时器，可以一并 epoll_wait——这是"统一事件源"思想。
- **在哪里**：`broker.cpp` 构造 + `start()` 里 `timerfd_settime` 周期到期后
  `publish_stale_signals()`。

### 非阻塞 TCP ★★★
- **学什么**：非阻塞 `send` 返回 EAGAIN 怎么办（等 EPOLLOUT 再续）；
  半包/粘包（本项目协议按 `\n` 分帧，`client.inbound` 累积解析）；
  `MSG_NOSIGNAL` 的作用（对方断连时别让进程吃 SIGPIPE）。
- **在哪里**：`flush_client()`（pending 缓冲 + 续传）、`handle_client_event()`。
- **自测**：为什么不能假定一次 send 把数据发完？recv 返回 0 / -1 / EAGAIN 分别意味着什么？

---

## 3. C++ 语言与工程

### steady_clock vs system_clock ★★
- **学什么**：单调时钟 vs 墙上时钟；为什么超时/间隔判断必须用单调时钟
  （NTP 校时会把 system_clock 拨回去）。
- **在哪里**：`signal.h` 的 `updated_at`、`CanFrame.timestamp`（注意注释：
  日志原始时间戳保留给回放节流，不能和 `now()` 比较）。

### std::from_chars ★
- **学什么**：C++17 无异常、无分配的数值解析；比 `atoi`/`stoul` 严格
  （能区分"解析失败"和"部分解析"）。
- **在哪里**：`broker.cpp` 的 `parse_u64`（协议输入是攻击面，解析必须严格）。

### RAII 与所有权 ★★
- **学什么**：`unique_ptr<istream>` 转移所有权；接口类 + 虚析构；
  拷贝构造/赋值的 `= delete`。
- **在哪里**：`LogReplaySource` 持有输入流、`CanSource` 多态、`Broker` 不可拷贝。

### 有界队列与背压 ★★★
- **学什么**：背压（backpressure）思想——下游慢就让上游阻塞，而不是无限缓冲；
  有界队列如何把"内存爆炸"变成"吞吐下降 + 可观测指标"。
- **在哪里**：`bounded_queue.h`（环形缓冲 + 容量/关闭/丢弃三类指标）；
  它是流水线每一级之间的唯一连接件。
- **自测**：如果用无界 `queue` 会怎样？（慢客户端最终 OOM；背压把压力传回源头）

---

## 4. 质量工程（面试谈"怎么保证质量"的素材）

### Sanitizers ★★
- **学什么**：ASan（内存错误+泄漏）、UBSan（未定义行为）、TSan（数据竞争）
  各抓什么；`-fno-sanitize-recover=all` 的"发现即中止"语义。
- **在哪里**：`scripts/sanitize_check.sh` + `CMakeLists.txt` 的
  `STREAMGATEWAY_SANITIZER` 选项。
- **自测**：TSan 和 ASan 为什么不能同时开？（拦截器冲突）

### 压测与不变量 ★★
- **学什么**：压测不只是测吞吐，更要设"不变量"（如"客户端收到的最后值必须
  是 N"），违反即非零退出，可以直接挂进 ctest 当回归用例。
- **在哪里**：`tools/load_test.cpp`、`load_test_smoke`（ctest）。

### 测试金字塔在这个项目的落地 ★
- 纯逻辑（解码/解析/仓库）→ 无 IO 单元测试；
- 线程组件（队列/回放源）→ 单元 + 少量集成；
- 协议（Broker）→ 真实 TCP socket 的端到端测试。
- **自测**：为什么 Broker 测试用真实 socket 而不是 mock？（协议层最怕 mock
  掉真实时序，EAGAIN/半包只有真 socket 才暴露）

---

## 5. 分布式/系统设计的通用概念（往深聊时升级用）

- **发布订阅 vs 请求响应**：本项目是 push 模型；客户端重连时 push 模型天然
  有"缺口"问题——`SINCE` 重放就是补这个缺口（Kafka consumer offset 的迷你版）。
- **至少一次 vs 至多一次**：重放 + 实时衔接可能产生重复吗？（本项目靠
  "同线程内先重放后订阅注册 + seq 单调"做到不重不漏，见问答清单）
- **背压三选一**：阻塞（本项目队列）、丢弃（普通更新合并）、断连（告警踢出）——
  按数据价值分级处理。
- **慢消费者问题**：任何 fan-out 系统都有；解法谱系：合并 → 采样 → 踢出 →
  持久化 spool。
