# 分区爬取协议的正确性

[English](correctness.md)

以下论证针对启用精确准入、分区 Frontier、封闭种子和自动恢复的一次运行。Redis 决定逻辑任务和交付的权威状态。PostgreSQL 决定哪些业务结果已经提交。连接这两个系统的关键约束是：父任务从准入开始持续占用一个未完成计数，直到自身结果提交、全部子链接可靠准入且 Outbox 完成标记。

## 共同前提及初态

* 单 Redis 保留唯一权威历史，包括准入集合、任务计数、消费组 PEL、绑定和 token 计数。租约期限使用 Redis 时间。Worker 通过项目接口提交，与其身份相符的会话和原交付上下文可信。
* 在授权期间，Redis 时间不向后跨过已经到期的时间戳。实现比较绝对服务端时间；若记录失效或替换租约之前时钟大幅回拨，旧截止时刻可以重新表现为尚未到期。已被替换的 token 仍由当前 token 校验隔离。关于最终进展的推论还要求时间持续向前推进。
* PostgreSQL 保留已提交事务和现有数据库约束。生产模式使用本机同步提交。实验中启用异步提交的条件还依赖测试期间数据库保留已确认事务。
* 每个节点使用相同的 URL 规范、允许的 Host 和不可变运行配置。假设运行中的稳定任务 ID 无 SHA-256 碰撞，输入消息通过协议验证，业务键仅由合法操作更改。
* 新运行开始时准入集合、状态映射、结果、PEL、租约均为空，计数均为零。初始化程序以深度 0 准入全部外部种子并封闭输入，再启动正常处理。重复初始化核对相同的种子、配置和修订。

Lua 脚本能阻止并发客户端在操作中途插入。脚本若因类型、内存等错误中断，Redis 不会自动撤销之前的写入。准入脚本预检键类型、候选和所有涉及的目标流，状态转换核对集合基数及计数恒等式。下文证明针对正常提交与客户端失去响应后的重放。存储损坏和超出容量而导致的任意部分执行需要另行诊断。[原子转换代码](../src/elasticcrawler/distributed/state.lua) · [初始化](../src/elasticcrawler/distributed/controller.py)

## 1. 同一规范 URL 只生成一个逻辑任务

状态由运行级精确集合、任务状态哈希和 Frontier 流组成，初始均空。入口根据统一规则规范化 URL，再对 UTF-8 编码的“run_id、换行、规范 URL”取 SHA-256。一次准入同时检查批次内集合及 Redis 已准入集合。每个新候选只写入一个流条目、一项集合成员和一个任务状态，随后增加工作计数。并发 Parser 和应答丢失后的重试都会看见此前登记的 URL。后续阶段不删除集合成员。其他源页面仍可写入指向同一 URL 的边。这个结论适用于规范 URL 身份，两个返回相同正文的不同 URL 仍可能是两个合法任务。[准入入口](../src/elasticcrawler/distributed/streams.py) · [身份计算](../src/elasticcrawler/distributed/contracts.py) · [真实 Redis 并发测试](../tests/p3/test_partition_streams.py)

## 2. 同一任务最多形成一个已提交的业务终态

任务起初没有 SQL 决议。提交者在事务内首先插入 Outbox，运行和 task_id 是主键，运行和规范 URL 亦须唯一。插入成功者写入唯一的成功页面或失败记录。两张表的布尔检查相反，并通过包含失败标志的组合外键引用同一决议。并发者等待唯一约束判定；先行事务回滚时它可成为提交者，先行事务提交时它读取既有结果。重放不能覆盖已提交的摘要、出边或失败状态。失权 Parser 仍可能迟到执行 SQL，但各方基于同一个不可变 Pages 消息，先提交者的决议最终被所有人复用。该性质允许重复 SQL、解析和物理 HTTP 工作。[表约束](../src/elasticcrawler/distributed/migrations/001_initial.sql) · [存储事务](../src/elasticcrawler/distributed/storage.py) · [互斥和冲突重放测试](../tests/p2/test_storage.py) · [失权 Parser 的并发测试](../tests/p4/test_parser_recovery.py)

## 3. 页面、完整来源边与 Outbox 共同提交

设 D 是本次解析返回的全部规范化出边目标。成功事务从没有决议开始，写入一个 Outbox 条目、页面和 D 中每一条不同的来源边。派生任务内容可由该页面已提交的来源边重建。任一 SQL 语句导致事务回滚时，其他客户端看不到这些写入。客户端无法确认 COMMIT 时，用独立查询按任务身份检查数据库。只有已提交决议才会驱动子任务发布。重放者读取原决议，逐批重复安全地准入出边，再标记 Outbox、完成父任务。失败决议同时提交失败记录和无子任务的已发布意图。D 的完整性相对于解析输出定义；与 SimWeb 全图的吻合程度通过独立对账验证。[解析与发布顺序](../src/elasticcrawler/distributed/workers.py) · [事务回滚与未知提交测试](../tests/p2/test_storage.py) · [真实交接窗口](../tests/p4/test_parser_recovery.py)

## 4. 发现深度等于从封闭种子出发的最短路长度

取固定图 G，其顶点是规范 URL，边是在稳定 HTTP 表示中解析到的允许链接。要求所有可达页面能成功抓取和完整解析，对 G 没有截断或配额拒绝。在起点，所有种子深度均为 0。对层 d 归纳：假设距离为 d 的页面均已在该层开始前被发现。所有分区只读当前活动层；父任务只能向 d+1 层准入子任务，并且在提交全部派生链接前一直属于未完成工作。推进层级必须排空各分区的本层任务、PEL、派生工作和 Pages 积压。因此距种子 d+1 的每个顶点都将由某条最短路径上的前驱在本层结束前发现。它不可能更早以更小深度准入，因为每次子准入都必须有一条真实父边，可以回溯出相应长度的路径。更长的路径受全局屏障约束。多种子时距离取到任一种子的最小值，Host 分区和层内处理先后不影响推理。页面内容随时间变化时，需要重新定义被测图。[层级状态转换](../src/elasticcrawler/distributed/state.lua) · [快慢长短路径试验](../tests/p2/test_delivery.py) · [分区流水线及屏障](../tests/p3/test_partition_pipeline.py)

## 5. 每个分区至多有一个有效权威租约

分区最初无租约。期望分配图限定谁可申请。Redis 的 acquire 同时检查运行、节点及会话、期限、期望所有者和当前租约。其他有效租约存在时新申请失败；同一持有者重复申请既有租约时返回原 token。新的授权通过独立持久计数器取更大 token，再写入该分区唯一租约记录。续约和释放需匹配会话及 token，过期租约不能续活，释放不清除高水位计数。排空期可继续完成已领取工作。Redis 时间到期即丧失相应授权，Coordinator 的过期事件可以稍后才出现。并发 Coordinator 通过成员版本和 generation 的 CAS 防止旧快照覆盖新分配。论证依赖同一个 Redis 权威历史。[租约和分配](../src/elasticcrawler/distributed/ownership.lua) · [权威时间](../src/elasticcrawler/distributed/authority.lua) · [租约竞争与重启](../tests/p3/test_ownership.py)

## 6. 失效授权不能推进受保护的任务阶段

初次领取同时创建 PEL 和交付绑定。Fetcher 的授权读取和自动认领检查原任务流、活动层、会话、期望所有权和租约。发布时在同一权威转换内核对当前租约、绑定、任务身份、原始 Frontier 条目、PEL 消费者和 Pages 信封；成功时才追加 Pages、更新状态并确认 Frontier。Parser 使用独立的有效会话、Pages PEL 和交付 epoch；派生准入、终态和 ACK 需满足对应授权。原 Fetcher 后来失权不会撤销此前合法发布的 Pages。迟到请求可以被拒绝，也可以获知既有终态，两者均不会再次推进。已经送达 SimWeb 的物理请求无法通过该机制撤回。[受保护的转换](../src/elasticcrawler/distributed/state.lua) · [Frontier 认领](../src/elasticcrawler/distributed/frontier_recovery.lua) · [Parser 授权](../src/elasticcrawler/distributed/parser_authority.lua) · [旧所有者及同名条目测试](../tests/p3/test_partition_streams.py)

## 7. 同一会话重新获得租约不能用新 token 提交旧响应

Redis 在“深度、分区、消息 ID”处保存原 token 和会话。Worker 为每个 HTTP future 保存本次领取的条目、任务及 **原 token**；完成路径将它直接传给发布入口。Worker 发现失权会尝试取消旧 future。即使本地没及时取消，服务器仍会验证授权。

令 A 原来持有 k，后取得 j，且 j > k。持 k 提交旧响应会因当前授权失效而失败。使用 j 在重新认领前提交时，PEL 仍可能属于同名会话，但原绑定仍为 k，服务器会拒绝。合法认领后绑定变为 j，调度器另发新的 HTTP 请求。迟到的旧 future 仍然只携带 k。Redis 无法仅从任意客户端提交的字节识别它们实际来自哪一次 GET，因此认领后的保障依赖可信 Worker 不重新贴标。[每个 future 捕获的 token](../src/elasticcrawler/distributed/partition_worker.py) · [同会话重新认领测试](../tests/p4/test_frontier_recovery.py) · [移除原交付检查所得反例](../formal/lease-fencing/README.md)

## 8. 重复完成不能重复扣减计数

初始时 admitted、outstanding、succeeded、failed 均为零。新准入同时增加前两者。Fetcher 的 F→P 转换保持 outstanding。Parser 完成需匹配 P 阶段、消息 ID、有效授权以及大于零的本层、全局和 Pages 计数。脚本在同一次操作内登记 S 或 E，减少对应计数，增加成功或失败总数并 XACK。再次完成同一个已终态任务会先返回，无计数变动。因此始终有 admitted = outstanding + succeeded + failed，每个终态任务只对应一次扣减。不同流上相同的数值消息 ID 不足以通过完整身份检查。[完成脚本](../src/elasticcrawler/distributed/state.lua) · [重复终态测试](../tests/p2/test_streams.py) · [跨流同名消息测试](../tests/p3/test_partition_streams.py)

## 9. 有未完成任务或未发布派生工作时不能成功关闭

运行初态开放。封闭种子后，只有还处于活动状态的父任务可以继续产生业务任务。父任务的计数涵盖 SQL 持久化、全部派生准入和 Outbox 标记。所以“已封闭且 outstanding 为零”一旦由合法转换达到，就不会再有新任务。这是能先取 SQL 状态、再请求 Redis 原子关闭的理由。

Coordinator 此时验证 SQL 页面数、失败数、Outbox 总数和未发布数。Lua 再验证各层计数、全部已登记 Frontier 的 lag 和 PEL、Pages 的 lag、PEL、backlog、分区计数及所有交付与恢复绑定。截断、终态失败、取消和错误均有独立状态；关闭后拒绝新准入。Redis 已经关闭而 SQL 运行状态尚未更新时，Coordinator 重启可同步终态。未知 lag、无法解释的孤立 Outbox 或未清绑定均不足以取得成功。跨库行数对比只能验证计数关系，逐页和逐边的真实内容另有独立对账。[控制器关闭流程](../src/elasticcrawler/distributed/controller.py) · [末任务关闭竞争测试](../tests/p2/test_controller.py) · [未完成绑定、孤立 Outbox 和损坏消息](../tests/p4/test_completion.py)

## 活性、终止及证据范围

第 1–3、5–9 项讨论 Safety。第 4 项对已准入页面给出深度性质，要覆盖全部可达顶点还需要活性前提。假设图有限，最终有健康的 Fetcher、Parser、Coordinator，存储有足够空间且保留权威状态，通信恢复，破坏进度的故障最终停止，获得授权的工作得到公平调度。Fetcher 在有界批次中轮转分区和待确认消息，Parser 可从已提交的结果继续发布，背压暂停新增领取时已有解析工作仍可推进。在这些前提下，各层有限任务最终进入终态，Coordinator 可以关闭运行。一个角色全部暂时离线时系统可以等待；永久失去共享存储、无限故障或无限饥饿时不具备完成保证。[恢复机制及故障模型](fault-recovery.md)

原 P7 的 E1、E4 逐轮数据记录了实际对账和原交付接管。TLC 对有限租约模型的状态枚举给出了另一类证据，覆盖失效授权、同会话换 token 和原任务认领。数据库、全图 BFS、网络协议和整个实现的形式化精化证明均超出模型范围。[原 P7 实测记录](../experiments/results/trials.csv) · [模型边界、复现与反例](../formal/lease-fencing/README.md)
