# Kafka 专项排查指南

## 常见故障速查表

| 症状 | 可能原因 | 快速排查 |
|------|----------|----------|
| Consumer lag 持续增长 | 消费能力不足/处理超时 | `kafka-consumer-groups.sh --describe` |
| Producer 发送超时 | Broker 过载/网络抖动 | 查 `request-latency-avg` 和网络 ping |
| 消息丢失 | acks=0/1 + broker 挂掉 | 检查 producer 配置 + broker 日志 |
| 消息重复 | consumer 提交 offset 失败后重启 | 检查 `enable.auto.commit` + 处理逻辑 |
| topic 创建失败 | broker 不可达/zk 异常 | `kafka-topics.sh --list` + zk 状态 |
| rebalance 频繁 | consumer 频繁加入退出 | 查 `join-group` 频率 + session.timeout |

## Consumer Lag 增长的 6 种原因

### 1. 消费能力不足
```bash
# 确认：consumer 处理速度 < 生产速度
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group my-group

# 观察 LAG 列，持续增长即为消费能力不足
# 修复：增加 consumer 实例 / 增加 partition 数
kafka-topics.sh --alter --topic my-topic --partitions 20 --bootstrap-server localhost:9092
```

### 2. 单条消息处理太慢
```bash
# 确认：消费速率 = 偏移增长速率，但处理延迟高
# 常见：每条消息调用外部 API / 复杂计算

# 修复：
# - 批量处理代替逐条处理
# - 异步化外部调用
# - 增加 max.poll.records 但注意内存
# consumer 配置
max.poll.records=100          # 默认 500，处理慢时降低
max.poll.interval.ms=300000   # 处理一批的超时时间，适当放大
session.timeout.ms=45000      # 心跳超时
```

### 3. Consumer 频繁 Rebalance
```bash
# 确认：查看 consumer 日志出现大量 "JoinGroup" / "Rebalance"
# 原因：session.timeout 内没发心跳、GC 停顿、max.poll.interval.ms 超时

# 修复：
session.timeout.ms=45000      # 加大心跳超时
max.poll.interval.ms=300000   # 加大处理超时
partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor
# 用 CooperativeStickyAssignor 减少 rebalance 时的分区重分配
```

### 4. Broker 负载过高
```bash
# 确认：Broker CPU/IO 高，请求排队
# 查看 broker 级指标
kafka-server-stop.sh  # 不要停！只是看日志
# 查看 logs/server.log 中的 request 处理时间

# 修复：
# - 增加 broker 节点
# - 重新分配 partition（kafka-reassign-partitions.sh）
# - 降低 log.retention.hours 减轻 IO
```

### 5. 网络问题
```bash
# 确认：consumer 到 broker 延迟高
ping broker-host
nc -zv broker-host 9092

# 检查 socket 超时配置
socket.connection.setup.timeout.ms=10000
socket.connection.setup.timeout.max.ms=30000

# 修复：排查网络链路、调整超时
```

### 6. 数据倾斜（热 Partition）
```bash
# 确认：某几个 partition 的 lag 远高于其他
kafka-consumer-groups.sh --describe --group my-group | sort -k5 -rn

# 原因：消息 key 分布不均，热点 key 集中到少数 partition
# 修复：
# - 改进 key 的哈希策略
# - 自定义 Partitioner 打散热点
# - 对热点 key 加后缀分散（牺牲严格有序）
```

## Producer 写入失败排查

```bash
# 1. 确认连接性
kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# 2. 检查 acks 配置 + ISR 状态
kafka-topics.sh --describe --topic my-topic --bootstrap-server localhost:9092
# 看 Isr 列，若 Isr 数 < ReplicationFactor 说明有副本落后

# 3. 查看 producer 端错误日志
# 关键错误码：
# NOT_ENOUGH_REPLICAS (19)    → ISR 不够，min.insync.replicas 未满足
# NOT_ENOUGH_REPLICAS_AFTER_APPEND (20) → 写入后 ISR 缩减
# REQUEST_TIMED_OUT (7)       → broker 超时
# RECORD_TOO_LARGE (10)       → 消息超过 max.message.bytes

# 4. 检查 broker 日志
grep -E "ERROR|WARN" /var/log/kafka/server.log | tail -50

# 5. 常见修复
# ISR 不够：检查 follower broker 状态 + 网络
# 超时：增加 request.timeout.ms（默认 30s）
# 消息过大：调整 max.message.bytes（broker）和 max.request.size（producer）
```

## Broker 不可用排查

```bash
# 1. 确认 broker 进程存活
systemctl status kafka
jps | grep Kafka

# 2. 检查磁盘
df -h /var/kafka-logs
# 磁盘满是常见原因，清理或扩容

# 3. 检查 ZooKeeper 连接
echo ruok | nc localhost 2181    # 应返回 imok
echo stat | nc localhost 2181    # 查看 ZK 集群状态

# 4. 查看 broker 日志
tail -200 /var/log/kafka/server.log
# 常见：
# "No such file or directory" → 数据目录被删或磁盘故障
# "ZooKeeper client has been closed" → ZK 连接断了
# "Disk error" → 磁盘 IO 故障

# 5. 检查 under-replicated partitions
kafka-topics.sh --describe --under-replicated-partitions --bootstrap-server localhost:9092

# 6. 恢复流程
# 如果是临时故障：重启 broker，等 ISR 恢复
# 如果是磁盘故障：换盘，用 kafka-reassign-partitions.sh 迁移分区
# 如果是 ZK 故障：先恢复 ZK 再启动 broker
```

## 性能调优速查

| 端 | 关键参数 | 推荐值 | 作用 |
|----|----------|--------|------|
| Broker | num.network.threads | CPU 核数 | 网络请求处理 |
| Broker | num.io.threads | CPU 核数×2 | 磁盘 IO |
| Broker | log.flush.interval.ms | 1000 | 刷盘间隔 |
| Producer | linger.ms + batch.size | 20ms + 64KB | 攒批提高吞吐 |
| Producer | acks | all（可靠）/ 1（吞吐） | 确认策略 |
| Consumer | max.poll.records | 100~500 | 配合处理速度 |
| Consumer | max.poll.interval.ms | 300000 | 处理超时 |
| Consumer | session.timeout.ms | 45000 | 心跳超时 |

## 踩坑案例

### 案例 1：消费堆积但 CPU 不高
**现象**：lag 持续增长，consumer CPU 仅 20%，看起来没在干活。
**原因**：`max.poll.interval.ms=30s`，但单批处理需要 40s，导致反复 rebalance。
**修复**：`max.poll.interval.ms=300000`（5分钟），降低 `max.poll.records=100`。

### 案例 2：broker 磁盘满导致集群不可用
**现象**：所有 producer 超时，consumer 无数据。
**原因**：单 broker 磁盘 100%，未配 `log.retention.bytes`，历史数据堆积。
**修复**：紧急清理旧 segment → 加 `log.retention.bytes` 上限 → 监控磁盘告警。

### 案例 3：rebalance 风暴
**现象**：consumer 日志刷满 "Rebalance"，消费几乎停滞。
**原因**：consumer 实例多（50+），每次 rebalance 全量重新分配，耗时超过 session.timeout。
**修复**：换 `CooperativeStickyAssignor`（增量 rebalance）+ 加大 `session.timeout.ms=60000`。
