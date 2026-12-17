# M2: 复制与 ISR

**状态**：待实施。M1 已交付，本文档是 M2 的实施方案，等对 M1 代码熟悉之后再动手。

## Summary

在 M1 单 broker 基础上引入多 broker 副本复制的**数据平面最小闭环**：follower 通过 Fetch RPC 从 leader 拉数据、HW = min(ISR 里所有 replica 的 LEO)、acks=-1 真等 ISR、purgatory 挂 DelayedProduce / DelayedFetch。多 broker 走多进程装配。

明确推到 M3 与 KRaft 一起做的：controller 角色、leader 选举、broker 上下线感知、leader epoch、元数据持久化、preferred leader election、min.insync.replicas。M2 的边界就是「leader 挂了这个分区就永久不可用」，跟 README「M1 的已知边界」的表达方式一致。

## 关键设计决定

### 集群拓扑靠静态启动参数

每个 broker 独立进程，启动时拿同一份 `-Dbrokers=1@host1:port1,2@host2:port2,3@host3:port3` + `-DreplicationFactor=N`。autoCreate 时按下面的确定性算法从 brokers 列表算 replicas，`replicas[0]` 即 leader（不做选举，也不做 preferred leader election）。同一份配置在任何 broker 上算出的结果一定相同。

```
brokers = 升序排序后的 broker id 列表
shift   = hash(topicName) & 0x7fffffff % brokers.size()
for p in 0..numPartitions-1:
    replicas[p] = [ brokers[(shift + p + i) % brokers.size()] for i in 0..RF-1 ]
```

### ISR 状态只在 leader 内存里

非 leader broker 应答 Metadata 时用静态配置里的 replicas + **乐观 ISR**（ISR = replicas）。leader 应答时给真实 ISR。客户端只依赖 leader 字段路由，ISR 过时不影响正确性 —— acks=-1 的判定在 leader 端做。ISR 变更不下发到 follower，也不持久化，与 M1 元数据内存态一致。

### Follower 复用 kafka-clients 的 NetworkClient

红线允许复用 `kafka-clients`，官方 broker 内部的 `ReplicaFetcherThread` 本来也是走 `NetworkClient` + Fetch 请求。mawan 手撸 Fetch 请求 + `NetworkClient` 发出去，不新写一套 socket 客户端。

### purgatory 简化版

不引入官方的 hierarchical timing wheel。`DelayedOperationPurgatory` 就是 `ConcurrentHashMap<TopicPartition, Queue<DelayedOp>>` + 一个共享的 `ScheduledExecutorService` 做超时兜底。HW 推进时把对应 partition 的所有 op 挨个 tryComplete。M2 只有 DelayedProduce / DelayedFetch 两种，用不上通用框架。

### 不引入 leader epoch

[Log.leaderEpoch()](../mawan-storage/src/main/java/org/hongxi/mawan/storage/Log.java) 继续返回 `NO_PARTITION_LEADER_EPOCH`。leader epoch 是防脑裂用的，M2 不做选举就没有脑裂场景，M3 有 controller 之后再引入。

### 客户端 / follower 请求区分

Fetch 请求的 `replicaId` 字段：`-1` 是普通客户端，`>=0` 是 follower（用自己的 brokerId）。这也是官方的区分方式，不需要新加协议字段。

## 新增模块：mawan-replication

README 已预告。目录 `mawan-replication/src/main/java/org/hongxi/mawan/replication/`：

- `Replica`：单个 replica 的运行时状态（brokerId、LEO、lastFetchTimeMs、inIsr）
- `Partition`：单分区副本状态机。leader 侧持有 ISR + 每个 follower 的 Replica；follower 侧持有 leaderId + 本地 Replica。核心方法：`appendRecordsToLeader` / `appendRecordsToFollower` / `updateFollowerFetchState(brokerId, followerLeo)` / `maybeShrinkIsr()` / `maybeExpandIsr()` / `checkEnoughReplicasReachOffset(offset)`（用于 acks=-1）
- `ReplicaManager`：broker 级门面。持有 `Map<TopicPartition, Partition>`。入口方法：`appendRecords`（produce）/ `fetchMessages`（fetch，同时处理客户端和 follower）/ `becomeLeaderOrFollower`（启动时按静态配置定位自己角色）；后台线程定期扫 `maybeShrinkIsr`
- `ReplicaFetcherThread`：follower 端。对每个「有分区在自己这里当 follower」的 leader broker 起一个线程，循环发 Fetch，把响应里的 records 通过 `ReplicaManager.appendAsFollower` 落到本地
- `DelayedOperation`（抽象基类）+ `DelayedProduce` + `DelayedFetch` + `DelayedOperationPurgatory`

## 关键改动

### mawan-storage

[Log.java](../mawan-storage/src/main/java/org/hongxi/mawan/storage/Log.java)：

- 拆 `highWatermark` 出可变字段，加 `updateHighWatermark(long)`；现在恒等 `logEndOffset` 的写法删掉
- 新增 `appendAsFollower(MemoryRecords, long leaderHighWatermark)`：不给 batch 分配 offset（沿用 leader 分配的），落盘后按 leaderHighWatermark 推进本地 HW
- 新增 `truncateTo(long offset)`：follower 发现自己 LEO > leader HW 时截断脏尾
- 保留 `logStartOffset = 0`（retention 是 M6 的事）

[LogManager.java](../mawan-storage/src/main/java/org/hongxi/mawan/storage/LogManager.java)：`getOrCreate` 保留，副本模块会用它开 follower 侧的分区目录。

### mawan-broker

[BrokerConfig.java](../mawan-broker/src/main/java/org/hongxi/mawan/broker/BrokerConfig.java)：

- 新增 `List<Node> brokers`（集群全体）、`int replicationFactor`
- 加 `parseBrokers(String)` 解析 `id@host:port,...` 格式
- 保留现有 `nodeId / clusterId / host / port / dataDir / autoCreateTopicsEnable / defaultPartitions / logConfig`

[TopicRegistry.java](../mawan-broker/src/main/java/org/hongxi/mawan/broker/TopicRegistry.java)：

- `TopicInfo` 加 `Map<Integer, List<Integer>> partitionReplicas`（partition → replicas brokerId 列表）
- `create()` 里按上面的确定性算法算 replicas 存进去
- 构造参数加 `List<Integer> brokerIds` + `int replicationFactor`

[MetadataHandler.java](../mawan-broker/src/main/java/org/hongxi/mawan/broker/handler/MetadataHandler.java)：

- `knownTopic()` 里从 `ReplicaManager` 拿真实的 leader/ISR（本 broker 是 leader 的分区），其他分区用静态 replicas + 乐观 ISR
- `prepareResponse` 的 broker 列表参数从 `List.of(nodeSupplier.get())` 改成 `BrokerConfig.brokers`
- controllerId 继续 `NO_CONTROLLER_ID`

[ProduceHandler.java](../mawan-broker/src/main/java/org/hongxi/mawan/broker/handler/ProduceHandler.java)：

- acks=-1 且 `RF > 1` 时不立刻回响应，挂 `DelayedProduce(requiredOffset = lastOffset)` 到 purgatory，等 HW 推进到 requiredOffset 再 complete
- acks=0/1 行为不变
- 本 broker 不是 leader 时回 `NOT_LEADER_FOR_PARTITION`（客户端会重刷 metadata）

[FetchHandler.java](../mawan-broker/src/main/java/org/hongxi/mawan/broker/handler/FetchHandler.java)：

- 按 `replicaId` 分流：`>=0` 走 follower 路径（读可以越过 HW 到 LEO，返回时带 leaderHighWatermark 让 follower 推进本地 HW；同时更新 `Replica.lastFetchTimeMs` 与 LEO，触发 leader 侧 `maybeExpandIsr` / HW 推进 / purgatory 唤醒）；`-1` 走客户端路径（读不超过 HW，跟 M1 一致）
- 客户端路径无数据且 `fetchMaxWaitMs > 0` 时挂 `DelayedFetch` 到 purgatory
- 本 broker 不是 leader 时回 `NOT_LEADER_FOR_PARTITION`

[ListOffsetsHandler.java](../mawan-broker/src/main/java/org/hongxi/mawan/broker/handler/ListOffsetsHandler.java)：加 leader 检查，非 leader 回 `NOT_LEADER_FOR_PARTITION`。

[BrokerServer.java](../mawan-broker/src/main/java/org/hongxi/mawan/broker/BrokerServer.java)：装配 `ReplicaManager` + N 个 `ReplicaFetcherThread`（N = 其他 broker 数），startup 里调 `becomeLeaderOrFollower`；`main` 支持 `-Dbrokers=` / `-DreplicationFactor=` / `-DbrokerId=`。

### 根 pom

加 `<module>mawan-replication</module>`，dependencyManagement 加 `mawan-replication` 坐标。依赖方向：`broker → replication → {storage, network, protocol} → kafka-clients`。

## 示例与验收

新增 `mawan-samples/mawan-sample-replication`：

- `ReplicationDemo.md`（或 README 段落）：给出 3 个终端启 3 个 broker 的命令、`kafka-console-producer` / `kafka-console-consumer` 或直接用现有 bench 打过来的验收步骤
- 可选：一个 shell 脚本 `run-cluster.sh` 后台起 3 个 broker + 提供 `stop-cluster.sh`

M2 的验收清单：

1. 3 broker 集群启起来，autoCreate 一个 RF=3 的 topic，Metadata 应答里 leader/replicas/isr 都正确
2. produce 到 leader，官方 consumer 从 leader 读回全部消息（跟 M1 一样）
3. 两个 follower 的数据目录里能看到相同的 segment 文件，LEO 与 leader 一致
4. `acks=-1` 的 produce 延迟明显高于 `acks=1`（等 HW 推进）
5. `kill -9` 一个 follower，`replica.lag.time.max.ms`（默认 30s，可配）之后 leader 的 ISR 里踢掉它；重启 follower，追平后重新加入 ISR
6. `kill -9` leader，客户端 produce 到该分区报 `NOT_LEADER_FOR_PARTITION` 并卡住（M2 不选举，符合边界；这条验收「边界行为符合预期」而不是「能自动恢复」）
7. bench 打 3 broker 集群（`-Dbootstrap=leader:port`），跟单 broker 数字对比，看复制开销

## 明确不做（M3+ 里程碑）

- controller 角色 / leader 选举 / broker 上下线感知（M3）
- leader epoch 防脑裂（M3）
- 元数据持久化（M3 与 KRaft 一起）
- preferred leader election（M3）
- `min.insync.replicas`（M3）
- Retention / logStartOffset 推进（M6）
- 事务 / InitProducerId（M6）
- Consumer group（M4/M5）
- Processor 单线程 pipeline 深度 = 1 的性能优化（跟 M2 功能无关，独立议题）

## 实现顺序建议

分 4 个提交推进，每一步都能编译通过并跑 M1 的 roundtrip 不回归：

1. `mawan-replication` 骨架 + `Log.updateHighWatermark` / `appendAsFollower` / `truncateTo` + `BrokerConfig.brokers/replicationFactor` + `TopicRegistry.partitionReplicas` + Metadata 返回多 broker 列表。此时集群启起来能互相看到，但还没实际复制。
2. `ReplicaFetcherThread` + `Partition.updateFollowerFetchState` + leader 侧 HW 推进。跑通「produce 到 leader，follower 数据目录能看到相同 segment」。
3. purgatory（`DelayedOperationPurgatory` / `DelayedProduce` / `DelayedFetch`）+ ProduceHandler acks=-1 分支 + FetchHandler 挂 DelayedFetch。
4. ISR 收缩/扩张（`maybeShrinkIsr` / `maybeExpandIsr` 后台线程）+ NOT_LEADER_FOR_PARTITION 分支 + `mawan-sample-replication` 验收示例 + README 里程碑表打勾。

## Assumptions

- `replica.lag.time.max.ms` 用官方默认值 30s，通过 `BrokerConfig` 暴露成可配
- follower 侧 `NetworkClient` 的 socket 数 = 其他 broker 数，一个 broker 一个连接，跟官方 `ReplicaFetcherThread` per-broker 的形状一致
- 副本放置算法一旦定下就不再改（重启后如果 broker 列表变化，之前 autoCreate 的 topic 的 replicas 保持不变 —— 但因为 M2 元数据是内存态，重启后所有 topic 都是新的，这个问题实际不会浮现，M3 元数据持久化时再考虑）
- 客户端拿到过时的 metadata（比如 leader 挂了但静态 replicas 还在）时，会靠 `NOT_LEADER_FOR_PARTITION` 触发 metadata 刷新，刷完还是拿到同样的过时数据 —— 这是 M2 边界，客户端最终会重试到超时，符合「不做选举」的取舍
