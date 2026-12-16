# kalaok

纯 Java 手写 Kafka 服务端。

把 Kafka broker 的服务端从零写一遍：**只依赖官方 `kafka-clients` 一个 artifact**，复用它的协议层（消息类、编解码、`Selector`、`FileRecords`/`MemoryRecords`），其余部分——线程模型、请求分发、日志存储、元数据、副本、Raft、消费组——全部手写。

目标不是做一个能替代 Kafka 的东西，而是让每一行代码都知道自己为什么在这儿。

## 两条红线

1. **只认 `org.apache.kafka:kafka-clients` 一个 artifact。** 不引 `kafka_2.13`、`kafka-server`、`kafka-server-common`、`kafka-storage`、`kafka-metadata`、`kafka-raft`、`kafka-group-coordinator`、`kafka-share-coordinator`、`kafka-coordinator-common`、`kafka-transaction-coordinator`、`kafka-shell`、`kafka-tools`、`trogdor`。灰区的 `kafka-storage-api` / `kafka-group-coordinator-api` / `kafka-tools-api` 暂不引入，真需要时再单独讨论。
2. **可以读官方实现理解语义，但不复制源码。** 对齐的是行为契约，不是代码文本。

## 复用了什么，自己写了什么

| 来自 `kafka-clients` | kalaok 自己写 |
| --- | --- |
| `common.message.*RequestData` / `*ResponseData`：由 message spec 生成的消息类，字段级编解码 | **线程模型**：`Acceptor` + `Processor`，形状对齐官方 `SocketServer`，但请求处理内联在 Processor 线程里，不经 `RequestChannel` 队列 |
| `common.protocol.ApiKeys` / `Errors` | **分发与版本校验**：`RequestDispatcher` / `SupportedApis` / `ApiHandler` / `ApiResult` |
| `common.requests.RequestContext` / `AbstractRequest` / `*Request` / `*Response`：请求头解析、响应构造、`buildResponseSend` | **存储**：`Log` / `LogSegment` / `OffsetIndex` / `LogManager`——offset 分配、稀疏索引、segment 滚动、崩溃恢复 |
| `common.record.MemoryRecords` / `FileRecords` / `RecordBatch`：日志格式 v2、CRC、批量遍历 | **元数据**：`TopicRegistry`（M1 是内存态） |
| `common.network.Selector` / `KafkaChannel` / `PlaintextChannelBuilder` / `NetworkSend` / `NetworkReceive`——不自己写 NIO Reactor | **RPC 语义**：5 个 handler，逐个对齐官方 broker 的错误码与边界行为 |
| `common.metrics.Metrics`、`common.utils.Time` | |

## 模块结构

```
kalaok-parent
├── kalaok-network              Acceptor / Processor / Selector 装配
├── kalaok-protocol             ApiVersions 精确宣告 + 请求路由
├── kalaok-storage              Log / LogSegment / OffsetIndex / 恢复
├── kalaok-broker               装配 + 5 个 RPC handler
└── kalaok-samples              pom 聚合：可运行示例，不发 sources jar、不 deploy
    ├── kalaok-sample-roundtrip 官方客户端 produce → consume
    └── kalaok-sample-bench     官方客户端闭环压测（默认同 JVM 内嵌 broker）
```

依赖方向：`samples → broker → {protocol, storage, network} → kafka-clients`。

按里程碑还会加入 `kalaok-replication`（M2）、`kalaok-raft`（M3）、`kalaok-group`（M4/M5）。**benchmark 也收在 `kalaok-samples` 下**（`kalaok-sample-bench`），因为它和示例一样是"可运行的应用而非要发布的库"，共用同一套 skip 配置。

日志分层：四个库模块只继承根 pom 的 `slf4j-api`，不绑任何实现；`logback-classic` 只在 `kalaok-samples` 聚合里声明，`logback.xml` 归各示例自己放——避免库 jar 里的配置覆盖下游应用的日志设置。

## 里程碑

| | 范围 | 状态 |
| --- | --- | --- |
| **M1** | 单 broker：`ApiVersions` / `Metadata` / `Produce` / `Fetch` / `ListOffsets`，官方客户端 `assign()` 跑通 produce → consume | ✅ 已完成 |
| M2 | 复制与 ISR | |
| M3 | KRaft | |
| M4 | classic 消费组 | |
| M5 | KIP-848 消费组 | |
| M6 | 事务 / share group / log compaction | |

## 构建与运行

Java 17 起（`maven-compiler-plugin` 配的是 `<release>17</release>`）。

```bash
mvn clean install
```

> 拉不到 Maven Central 的离线环境加 `-o`；下面所有命令同理。

跑 M1 示例（启 broker → 写 100 条 → 读回来逐条比对，退出码 0/1 表结果）：

```bash
cd kalaok-samples/kalaok-sample-roundtrip
mvn dependency:build-classpath -Dmdep.outputFile=cp.txt
java -cp target/classes:$(cat cp.txt) org.hongxi.kalaok.sample.roundtrip.RoundTripMain
```

IDE 里直接跑 `RoundTripMain#main` 也一样。

跑压测（默认同 JVM 内嵌 broker，free-run 15s，报吞吐 / send 延迟 / 是否丢消息）：

```bash
cd kalaok-samples/kalaok-sample-bench
mvn dependency:build-classpath -Dmdep.outputFile=cp.txt
java -cp target/classes:$(cat cp.txt) org.hongxi.kalaok.sample.bench.KalaokBenchmark
```

参数全部走 `-D`：`partitions` / `producers` / `consumers` / `duration` / `msgSize` / `acks` / `compression` / `lingerMs` / `batchSize`。想压一个外部 broker 就加 `-Dbootstrap=host:port`，此时不再启本地实例。M1 的三条硬边界（producer 关幂等、consumer 只能 `assign`、没有 AdminClient）由 benchmark 自己兜住，参数上不用管。

单独启一个 broker：

```bash
java -cp ... org.hongxi.kalaok.broker.BrokerServer 9092 /tmp/kalaok-data
```

`kalaok-broker` 故意不带日志实现，单独跑时要自己往 classpath 上加一个 slf4j binding，否则 slf4j 退化成 NOP——服务照常工作，只是不打日志。

## 几个刻意的设计决定

- **不支持的 api key / 版本直接断连**，不回 `UNSUPPORTED_VERSION`。错误响应用哪个版本编码取决于请求版本，而请求版本恰恰是我们不接受的东西。唯一例外是 `ApiVersions` 自身：官方 `RequestContext` 对它按 v0 回退解析，所以它能回 `UNSUPPORTED_VERSION`。
- **ApiVersions 精确宣告**。用 `ApiVersionsResponse.collectApis(ListenerType.BROKER, keys, false)` 只宣告真正实现了的 5 个 api（顺带带上官方为 librdkafka 留的 `PRODUCE` minVersion=0 特例）。`RequestDispatcher` 构造期双向校验"宣告集 ↔ handler 集"，加了一个 `ApiKeys` 却忘了注册 handler，启动即失败。
- **acks=0** 成功时一个字节都不回（对齐官方 `NoOpResponse`），失败时断连。
- **offset 就地分配**：`MutableRecordBatch.setLastOffset` 只改 baseOffset，不在 CRC 覆盖范围内，所以压缩批次不必解压重压。
- **索引不落盘**：启动时对每个 segment 做 `recover()`，逐 batch `ensureValid()` 重建稀疏索引，脏尾用 `truncateTo` 截断。
- **元数据是内存态**：M1 重启后 topicId 会变，客户端需要重新拉 metadata。M3 上 KRaft 之后才有持久化。

## 零拷贝路径的启用条件与回退

**启用条件**：`Fetch` 响应里 records 字段挂的是 `FileRecords`（来自 `LogSegment.read` 的 `fileRecords.slice(position, size)`）。它经 `SendBuilder` 交给 `DefaultRecordsSend`，最终由 `FileChannel.transferTo` 从 page cache 直接写进 socket，全程不进 JVM 堆。

**回退到堆内拷贝的情形**：

- 没有数据可读时回 `MemoryRecords.EMPTY`；
- `Produce` 侧收到的本来就是 `MemoryRecords`，必须先从堆写进文件（`FileRecords.append`），这条路无法零拷贝；
- 将来若要支持向老客户端做 record format down-conversion（magic < 2），必须解码重编，零拷贝随之失效——M1 只接受 magic v2，不做降级。

零拷贝省掉的是"内核 → 堆 → 内核"这一次往返和相应的 GC 压力，**不省磁盘 IO**。另外 `minOneMessage=true` 时为了让客户端至少拿到一条记录，返回的字节数可能超过它请求的 `maxBytes`，官方同样如此。

## M1 的已知边界

- **默认 producer 跑不起来**：4.4 的 `enable.idempotence` 默认 `true`，producer 会先发 `InitProducerId`，而 M1 既没实现也没宣告它，客户端拿不到就 fatal。示例里显式设成 `false`，并把 `acks` 设为 `1`。事务与幂等留给 M6。
- **消费组相关一概没有**：示例用 `assign()` + `seekToBeginning()`，不设 `group.id`，因此不会发 `FindCoordinator` / `JoinGroup`。
- **没有 fetch session**：`sessionId` 恒回 0，客户端每次都发全量 fetch 请求。功能正确，少的是增量优化。
- **没有 DelayedFetch**：没数据就立刻回空响应，靠客户端自己的 `fetch.max.wait.ms` 退避。官方会把请求挂在 purgatory 里等 HW 推进，M2 有副本之后才需要。
- **`kafka-clients:4.4.0` 里已经有 KRaft 的 RPC 消息类**（`VoteRequestData`、`BeginQuorumEpochRequestData`、`FetchSnapshotRequestData` 等，在 `common.message` / `common.requests`）。M3 不需要引入任何额外 artifact，红线不受影响。

## 依赖版本

Java 17 · `kafka-clients` 4.4.0 · `slf4j-api` 2.0.20 · `logback-classic` 1.6.6

## License

[Apache License 2.0](LICENSE)
