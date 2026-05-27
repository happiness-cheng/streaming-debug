# PromQL 查询模板

## Kafka

### Consumer Lag
```promql
# 各 consumer group 的 lag（按 topic 分组）
sum by (consumergroup, topic) (kafka_consumergroup_lag)

# lag 超过阈值的 group（告警用）
kafka_consumergroup_lag > 10000

# lag 增长速率（过去 5 分钟）
rate(kafka_consumergroup_lag[5m])

kafka_consumergroup_lag < 0  # lag 为负说明 offset 跳变
```

### Topic Offset
```promql
# topic 当前最大 offset（按 partition）
kafka_topic_partition_current_offset

# offset 增长速率 = 吞吐量
rate(kafka_topic_partition_current_offset[5m])

# 对比两个 cluster 同 topic 的 offset 差
kafka_topic_partition_current_offset{cluster="dc1"} - kafka_topic_partition_current_offset{cluster="dc2"}
```

### Producer 成功率
```promql
# 发送成功率
rate(kafka_producer_record_send_total{result="ok"}[5m])
/
rate(kafka_producer_record_send_total[5m])

# 发送失败数
rate(kafka_producer_record_send_total{result="fail"}[5m])

# 请求往返延迟 P99
histogram_quantile(0.99, rate(kafka_producer_request_latency_bucket[5m]))
```

### Broker 健康
```promql
# 各 broker 分区数（不均衡需关注）
kafka_server_replicamanager_partitioncount

# under-replicated 分区（>0 即异常）
sum(kafka_controller_underreplicatedpartitions)

# ISR 收缩速率
rate(kafka_server_replicamanager_isrshrinks_total[5m])

# broker 请求处理时间 P99
histogram_quantile(0.99, rate(kafka_network_requestmetrics_totaltimems_bucket[5m]))
```

## Redis

### 内存使用
```promql
# 当前内存使用量（字节）
redis_memory_used_bytes

# 内存使用率（%）
redis_memory_used_bytes / redis_memory_max_bytes * 100

# 内存碎片率（>1.5 说明碎片多）
redis_mem_fragmentation_ratio

# 达到 maxmemory 后的驱逐数
rate(redis_evicted_keys_total[5m])
```

### 连接数
```promql
# 当前连接数
redis_connected_clients

# 连接使用率（%）
redis_connected_clients / redis_config_maxclients * 100

# 连接拒绝数（客户端已达上限）
rate(redis_rejected_connections_total[5m])

# 阻塞的客户端数（BLPOP/BRPOP 等）
redis_blocked_clients
```

### 命令速率
```promql
# 每秒命令数
rate(redis_commands_processed_total[5m])

# 慢查询数（超过 slowlog-log-slower-than 阈值）
rate(redis_slowlog_length[5m])

# GET 命中率
rate(redis_keyspace_hits_total{cmd="get"}[5m])
/
(rate(redis_keyspace_hits_total{cmd="get"}[5m]) + rate(redis_keyspace_misses_total{cmd="get"}[5m]))
```

## ClickHouse

### 写入行数
```promql
# 每秒写入行数（按表）
rate(clickhouse_events_total{event="InsertedRows"}[5m])

# 写入失败数
rate(clickhouse_errors_total[5m])

# 批量写入大小（行/批）
rate(clickhouse_events_total{event="InsertedRows"}[5m])
/
rate(clickhouse_events_total{event="InsertQuery"}[5m])
```

### Merge 压力
```promql
# 当前正在进行的 merge 数
clickhouse_metrics_MergesInProgress

# merge 速率（每秒）
rate(clickhouse_events_total{event="Merge"}[5m])

# merge 队列长度
clickhouse_metrics_PartsToMerge
```

### Parts 数量
```promql
# 各表的 parts 数量（超过 300 需关注）
clickhouse_metrics_PartsCount

# parts 总大小（字节）
sum by (database, table) (clickhouse_metrics_PartsCompressedBytes)

# 未压缩的数据块
clickhouse_metrics_PartsWide
```

### 磁盘使用
```promql
# ClickHouse 磁盘使用量
clickhouse_metrics_DictionaryFilesBytesTotal

# 磁盘使用率（%）
clickhouse_metrics_FreeSpaceInBytes / clickhouse_metrics_TotalSpaceInBytes * 100

# 磁盘写入速率
rate(clickhouse_events_total{event="WriteBufferFromFileDescriptorWrite"}[5m])
```

## 业务指标

### event_received_total
```promql
# 各类事件接收速率
rate(event_received_total[5m])

# 接收总量（过去 1 小时）
increase(event_received_total[1h])

# 接收量突降（对比 1 小时前，下降 50% 以上告警）
rate(event_received_total[5m]) / rate(event_received_total[1h] offset 1h) < 0.5
```

### kafka_ok / kafka_fail
```promql
# Kafka 发送成功率
kafka_ok / (kafka_ok + kafka_fail)

# 发送失败速率
rate(kafka_fail[5m])

# 成功率低于 99% 告警
kafka_ok / (kafka_ok + kafka_fail) < 0.99
```

### queue_drop / rejected
```promql
# 队列丢弃速率
rate(queue_drop[5m])

# 请求拒绝速率
rate(rejected[5m])

# 丢弃+拒绝总量
rate(queue_drop[5m]) + rate(rejected[5m])
```

### hot_fallback
```promql
# 热备回退次数（说明主路径不可用）
rate(hot_fallback[5m])
```
