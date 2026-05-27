# 推荐配置参考

## Kafka

### Partition 数量
| 场景 | 建议值 | 说明 |
|------|--------|------|
| 普通业务 | topic partition = consumer 数量 × 1.5 | 保证每个 consumer 有足够 partition 可分配 |
| 高吞吐 | partition = 目标 MB/s ÷ 单 partition 写入速率(约10MB/s) | partition 越多并行度越高，但 leader 选举开销也越大 |
| 消息保序 | partition = 1 或按 key 路由 | 同一 key 落同一 partition，全局保序只能用 1 个 |

**经验**：单 topic 不超过 100 partition，需要更多时拆分 topic。

### Replication Factor
| 场景 | 值 | 说明 |
|------|----|------|
| 生产环境 | 3 | 允许 1 个 broker 挂掉不丢数据 |
| 测试/开发 | 1 | 省资源，不考虑容灾 |
| 金融/支付 | 3 + min.insync.replicas=2 | 至少 2 个副本确认才返回成功 |

### Retention
```
# 按时间保留
log.retention.hours=72          # 普通业务 3 天
log.retention.hours=168         # 需回溯的业务 7 天
log.retention.hours=24          # 高吞吐纯实时，1 天即丢

# 按大小保留
log.retention.bytes=1073741824  # 单 partition 1GB 上限
log.segment.bytes=1073741824    # 单 segment 1GB，配合 retention

# 推荐组合：时间 + 大小双上限
```

### Producer 参数
```properties
# 高吞吐场景
acks=1                          # leader 写入即返回，吞吐最高
linger.ms=20                    # 等 20ms 攒批再发
batch.size=65536                # 64KB 批大小
compression.type=lz4            # CPU/压缩比平衡
buffer.memory=67108864          # 64MB 发送缓冲区

# 高可靠场景
acks=all                        # 所有 ISR 确认
linger.ms=5                     # 低延迟
retries=2147483647              # 重试上限拉满
enable.idempotence=true         # 幂等写入防重
max.in.flight.requests.per.connection=5  # 配合幂等，不超过5
```

## Redis

### maxmemory 策略
| 策略 | 场景 | 说明 |
|------|------|------|
| allkeys-lru | 缓存 | 所有 key 按 LRU 淘汰，适合纯缓存 |
| volatile-lru | 缓存+持久化并存 | 只淘汰设了 TTL 的 key，保留持久化 key |
| allkeys-random | 热点均匀分布 | 随机淘汰，配合大量 key 效果好 |
| noeviction | 严格不丢数据 | 达到上限返回 OOM 错误，不淘汰 |

**推荐**：缓存场景用 `allkeys-lru`，Redis 既当缓存又当存储时用 `volatile-lru`。

### AOF vs RDB
```
# 推荐：AOF + RDB 混合持久化
appendonly yes
appendfsync everysec              # 每秒刷盘，平衡性能和安全
aof-use-rdb-preamble yes          # AOF 文件以 RDB 开头，重启恢复快

# 纯缓存场景可关持久化
save ""                           # 关闭 RDB
appendonly no                     # 关闭 AOF
```

### 连接池大小
```
# 公式：连接池大小 = QPS / 单连接处理能力
# 经验值：
# - 读多写少：pool_size = CPU 核数 × 2 + 1
# - 高并发：pool_size = 50~100
# - 阻塞操作多（BLPOP/SUBSCRIBE）：需要更多连接

# Python 示例
pool = redis.ConnectionPool(
    max_connections=50,           # 通常 20~100
    socket_timeout=5,             # 5 秒超时
    socket_connect_timeout=2,     # 2 秒连接超时
    retry_on_timeout=True         # 超时自动重试
)

# 关键：设置 maxclients 与应用池匹配
# config set maxclients 10000
```

## ClickHouse

### Merge 参数
```xml
<merge_tree>
    <!-- 空 merge 阈值，小于这个数不触发 merge -->
    <number_of_free_entries_in_pool_to_execute_mutation>10</number_of_free_entries_in_pool_to_execute_mutation>

    <!-- 最大 merge 线程数（默认 CPU 核数） -->
    <max_bytes_to_merge_at_max_space_in_pool>161061273600</max_bytes_to_merge_at_max_space_in_pool>
</merge_tree>

<!-- 全局并发限制 -->
<background_pool_size>16</background_pool_size>               <!-- merge 线程池，CPU 核数的一半 -->
<background_merges_mutations_concurrency_ratio>2</background_merges_mutations_concurrency_ratio>
```

### TTL 设置
```sql
-- 按时间自动清理历史数据
CREATE TABLE events (
    event_id String,
    event_time DateTime,
    payload String
) ENGINE = MergeTree()
ORDER BY (event_time, event_id)
TTL event_time + INTERVAL 30 DAY     -- 30 天后自动删除
    , event_time + INTERVAL 7 DAY TO VOLUME 'cold'  -- 7 天移到冷存储（需配 tiered storage）
SETTINGS merge_with_ttl_timeout = 3600;  -- 每小时检查一次 TTL
```

### 批量写入大小
```
# 推荐每批 10,000~100,000 行
# 太小：merge 碎片多，性能差
# 太大：内存压力大，写入延迟高

# Python 示例
from clickhouse_driver import Client
client = Client(host='localhost')

# 分批写入
for batch in chunked(data, 50000):    # 每批 5 万行
    client.execute('INSERT INTO events VALUES', batch)

# 配合 Buffer 表引擎自动攒批
CREATE TABLE events_buffer AS events
ENGINE = Buffer(events, 16, 10, 60, 30, 10000000, 100000000)
--                              ↑60秒刷新一次
```

### 索引粒度
```sql
-- 默认 index_granularity = 8192（每 8192 行一个索引标记）
-- 高基数查询（大量 WHERE 过滤）：减小粒度
CREATE TABLE events (
    ...
) ENGINE = MergeTree()
ORDER BY (...)
SETTINGS index_granularity = 4096;   -- 更细粒度，点查更快，但索引更大

-- 稀疏索引跳过：对低选择性列不需要额外索引
-- ClickHouse 默认就是稀疏索引，不要建 B-tree 类型的二级索引
-- bloom_filter 索引适合高基数字符串列
ALTER TABLE events ADD INDEX idx_payload payload TYPE bloom_filter GRANULARITY 4;
```
