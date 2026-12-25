# 面试自测问答清单

使用方法：遮住"答案要点"一栏尝试回答；答不出就回到"出处"读代码，读完把答案
用自己的话复述出来。带 ★ 的是必考级别。

---

## A. 全局与架构

**Q1★ 用三分钟介绍这个项目。**
答案要点：一条流水线（日志回放 → 帧队列 → 单解码线程 → 更新队列+eventfd →
epoll Broker → 多客户端）；三个设计点（有界队列背压、数据质量三态、慢消费者
分级处理）；验证方式（65 个 gtest + ASan/UBSan + 进程内压测挂 ctest）。
出处：`docs/architecture.md`

**Q2 为什么是这个架构？画一下线程模型和每条线程的阻塞点。**
答案要点：4 线程（源/解码/broker epoll/监控）；阻塞点分别是队列满、队列空、
epoll_wait、sleep；仓库只被解码线程写；broker 的客户端表只被 broker 线程碰。
出处：`docs/architecture.md` 线程模型表

**Q3 一帧数据从日志到客户端经过哪些环节？哪些环节会丢数据、怎么防？**
答案要点：解析（坏行跳过+计数）→ 推帧（队列满阻塞，不丢）→ 解码 →
仓库 → 更新队列（满则阻塞）→ 扇出（普通更新可合并丢中间态、告警不可丢、
满了踢客户端）→ socket（EAGAIN 等 EPOLLOUT）。
出处：`docs/architecture.md` "一帧数据的完整旅程"

---

## B. 线程与队列

**Q4★ BoundedQueue 怎么实现的？为什么要"有界"？**
答案要点：环形缓冲 vector + head/tail + 两个条件变量；push 满阻塞、pop 空
阻塞、close 唤醒所有人并拒绝写入；三类丢弃指标（full/timeout/closed）。
有界 = 背压：下游慢→上游阻塞→源头节流，内存可控，且满/丢弃都有指标。
出处：`bounded_queue.h`
追问：wait 为什么用谓词形式？（虚假唤醒）close 为什么 notify_all？（唤醒
所有等待者，让他们看到 closed_）

**Q5 优雅关闭是怎么做的？信号处理器里能做什么？**
答案要点：SIGINT 处理器只置 `volatile sig_atomic_t` 标志（异步信号上下文
里只能做这件事）；监控线程轮询标志→`request_stop()`→源关闭帧队列→解码
线程排空后关闭更新队列→main 等排空→broker stop/join。关闭方向永远上游先停。
出处：`main.cpp`、`log_replay_source.h` 头注释
追问：为什么不直接在线程间抛异常或 detach？（资源状态不可控）

**Q6 eventfd 为什么适合当"门铃"？和 pipe 比呢？**
答案要点：内核计数器语义正好匹配"发生了 N 次事件"；比 pipe 少一个 fd、
语义直白、可并入 epoll；EAGAIN=计数器已满，丢一次加一无妨（唤醒还在）。
出处：`eventfd_notifier.cpp`

**Q7 为什么 decode 后"每批帧 notify 一次"而不是每帧一次？**
答案要点：notify 只是唤醒，真正数据在队列里；解码循环一次 pop 出一个批次，
批量 notify 会把 O(帧) 次系统调用降成 O(批)；多生产几次计数没有正确性问题。
出处：`main.cpp` 解码 lambda

---

## C. Broker 与 epoll

**Q8★ epoll 在这里怎么用？LT 还是 ET？为什么？**
答案要点：LT + 非阻塞 fd；事件循环处理 listen_fd（accept 循环到 EAGAIN）、
eventfd（drain + dispatch）、timerfd（stale 检查）、客户端 fd（读/写）。
LT 编程容错高：一次没读完下次还通知；代价是内核多几次回调，本项目量级无所谓。
出处：`broker.cpp` `run()`
追问：为什么 accept 要用 for 循环？（LT 下多个连接就绪时事件可能合并）

**Q9 EPOLLOUT 什么时候注册、什么时候去掉？**
答案要点：`update_interest()` 按 `pending/outbox 非空或已踢出` 动态 MOD；
写完清空后 MOD 掉 EPOLLOUT，否则可写事件会持续触发造成忙轮询。
出处：`broker.cpp` `update_interest()`、`flush_client()`

**Q10 客户端发数据是同步处理还是异步？**
答案要点：先 enqueue 进 outbox（容量受限），epoll 可写时 flush：outbox→
序列化成 pending→send；EAGAIN 留下次 EPOLLOUT 续传。所以 SUB 立即回 +OK，
UPD 异步推。
出处：`broker.cpp` `enqueue_to_client()`、`flush_client()`

**Q11 timerfd 到期后做什么？为什么用 timerfd 不用 sleep？**
答案要点：读掉到期计数→`mark_stale_older_than(now, 5s)`→把 good 且超时
的信号转 stale 并扇出。timerfd 是个 fd，能和 socket/eventfd 一起 epoll_wait，
统一事件源，不靠另一个线程 sleep。
出处：`broker.cpp` `publish_stale_signals()`、`signal_repository.cpp`

**Q12 为什么 stale 转换不递增 sequence？**
答案要点：seq 是"数据更新的单调计数"，stale 是质量降级不是新数据；每次超时
周期只转一次（episode 语义），恢复更新自动回 good。UPD 的 age 字段在变，
订阅者能区分。
出处：`signal_repository.cpp` `mark_stale_older_than()`

---

## D. 协议、背压与慢消费者（最会被深挖）

**Q13★ 慢消费者问题怎么解决的？为什么分普通更新和告警两种策略？**
答案要点：每客户端有界 outbox。普通更新：合并同信号旧值（最终一致性，丢
中间态可接受）→ 还不够就丢最老的普通更新（计数）。告警：每次出现都有意义，
不可合并不可丢 → outbox 全满且都是告警时断连（计数）。按数据价值分级是
核心思想。
出处：`broker.cpp` `enqueue_to_client()`、`can_decoder.cpp` 信号表
追问：被踢的客户端怎么办？（重连 + SINCE 重放补缺口；这正是重放特性的动机）

**Q14★ SUB SINCE 的重放怎么做到不重不漏？（本次改造的核心，必考）**
答案要点：三条支柱——
1. 仓库互斥锁保证"读历史 + 读最新 seq"是一个一致快照；
2. 重放请求处理和订阅注册都在 broker 线程内串行执行，与 dispatch 互斥，
   新更新的 seq 必然 > 快照里的最大 seq；
3. 请求窗口被环形缓冲挤出时（`since+1 < oldest`）明确返回
   `-ERR history expired`，拒绝静默跳过，客户端退回普通 SUB 全量同步。
出处：`src/broker.cpp` `handle_command()`、`src/signal_repository.cpp`
 `history_since()`
追问：为什么缓冲区是有界的？（内存可控；代价是长断连必须重新同步——
生产上换持久化 spool）为什么报错而不是尽力重放？（静默缺口比明确报错危险，
分布式系统里"诚实"优先）

**Q15 协议输入是不可信边界，做了哪些防护？**
答案要点：① 单条命令 4KB 上限，超限断连（慢速 DoS 防护，不发换行符就
无限吃内存的那种）；② seq 用 `from_chars` 严格解析，空/溢出/尾随垃圾都
拒绝；③ 未知命令计数并回 `-ERR`；④ 所有指标可查询（STATS）。
出处：`src/broker.cpp` `parse_u64`、`handle_client_event()`
追问：4KB 会不会误伤正常客户端？（协议里最长的合法行远小于这个量级；
且检查只针对"无换行的未终止行"，正常流水线命令不受影响）

**Q16 客户端命令累积解析（粘包/半包）怎么处理的？**
答案要点：`inbound` 字符串累积 recv 到的所有字节，循环找 `\n` 逐行处理；
半包留着等下次 EPOLLIN；这是按行协议的标准做法。
出处：`broker.cpp` `handle_client_event()`

---

## E. 解码与仓库

**Q17 CAN 帧怎么解码成物理值的？**
答案要点：按 frame.id 查 `SignalDatabase` 拿到若干 `SignalSpec`（字节偏移/
字节数/scale/offset/合法区间）；小端拼原始整数；`raw*scale+offset`；
越界 → invalid。dlc 不够长的 spec 静默跳过。
出处：`src/can_decoder.cpp` `decode_frame()`
追问：为什么小端？（CAN 网络字节序约定 + 这是仿真；真项目 DBC 文件定义）
真实系统怎么演进？（DBC 加载 + 信号版本管理）

**Q18 时间戳有两套，为什么？**
答案要点：`CanFrame.timestamp` = 日志原始时间（回放节流用，和 steady_clock
不同源不能直接比）；`SignalValue.updated_at` = 网关观测时刻（age/stale
判断用）。混用会得到错误的 age。
出处：`signal.h`、`can_decoder.cpp` 注释

**Q19 SignalRepository 的并发模型？历史缓冲加了之后锁的代价？**
答案要点：一个全局互斥锁，解码线程写、broker 线程读/重放；map<string,
entry> + 每信号 deque；锁内只做 O(log n) 查找和定长 push/pop（64 条），
临界区极短。压测证明瓶颈在队列 CV 不在仓库。
出处：`src/signal_repository.cpp`
追问：怎么演进？（分片锁 / 无锁快照 / 每信号一个槽位数组）

---

## F. 工程质量与压测

**Q20 怎么保证代码质量？（送分题，但要用数字答）**
答案要点：65 个 gtest（纯逻辑单测 + 真 socket 端到端）；ASan/UBSan 全绿
且零泄漏（`-fno-sanitize-recover` 发现即中止，出错现场即第一现场）；TSan
因 WSL2 内核限制需在原生 Linux 跑（能讲清原因不回避）；压测工具把不变量
（最后值必须送达、踢出计数正确）挂进 ctest 当回归。
出处：`CMakeLists.txt`、`scripts/sanitize_check.sh`

**Q21 压测测了什么？瓶颈在哪？怎么定位的？**
答案要点：进程内完整流水线 + N 个真实 TCP 客户端；吞吐 frames/s、UPD/s、
age p95/max、合并/丢弃/踢出。20 万帧×8 客户端：Debug ~110 万/s，Release -O2
~195 万/s（≈1.7x）；-O2/-O3 无差异 → 瓶颈在同步原语（每帧一次锁+CV+
epoll 唤醒），不在计算，优化选项跨不过锁。
出处：`README.md` 压测节、`tools/load_test.cpp`

**Q22 慢消费者压测怎么设计的？**
答案要点：5 万告警帧×4 客户端、outbox 容量压到 4 → 4 个客户端全部被告警
塞满踢出、各自只收到 +OK；不变量（kicked=4、告警零送达）由工具断言、
非零退出、ctest 拦截回归。
出处：`README.md`

---

## G. 开放与演进题（答好=拉开差距）

**Q23 告警"不能丢"却把人踢了，这不是矛盾吗？**
答案要点：承认这是有界内存下的取舍——踢出把"该客户端可能丢告警"变成
"明确可观测的断连 + 客户端重连 SINCE 补缺口"，优于静默积压导致 OOM 全断；
完整解法是分级：内存 outbox → 磁盘 spool（告警落盘，恢复后按 seq 补发）
→ spool 耗尽才升级处理。能画出这条演进路线就是生产思维。
出处：本次改造的动机

**Q24 帧率提高 100 倍怎么演进？**
答案要点：先量化（profile 确认瓶颈级别）→ 解码并行化（按信号分区，保
序性用分区序号或每信号单消费者）→ 队列换无锁（SPSC/MPMC ring）→
扇出热点拆分（按订阅分片 broker 线程）。强调：每步都要靠压测指标驱动，
不是一上来就重写。

**Q25 这个项目和真实车载网关差在哪？**
答案要点：主动讲（见 `README` 已知边界）：无鉴权/TLS、信号表硬编码
（无 DBC 热加载/版本管理）、无 E2E 校验（rolling counter/CRC）、无高可用、
内存级重放非持久化。讲完边界再讲已经补了什么（重放、行长度防护、STATS）。

**Q26 如果加 Prometheus 指标导出，怎么做？**
答案要点：`STATS` 的内容已经就是指标数据；加一个独立线程的 HTTP 端点
（或复用 broker 线程 accept 第二个端口），按 Prometheus 文本格式暴露；
命名规范化（`streamgateway_updates_dispatched_total`），labels 带客户端
维度要慎重（基数爆炸）。

---

## H. 诚实边界（被问倒时）

- **"这块为什么没做？"** → 不要辩解"不需要"，答："这是明确记录的边界
  （README 有），取舍是 X，演进路径是 Y。"
- **"是不是参考/借助了现成实现？"** → 不要硬撑"每一行都是手写的"。
  "项目由我完成和维护，过程中用 AI 辅助过部分编码；每一段我都能讲清
  设计和 trade-off，也可以现场改"——然后真的现场指出一个可改进点。
- **完全不会的** → "这个我没接触过，我的推理是……你能给点提示吗？"比
  沉默和瞎编都强。
