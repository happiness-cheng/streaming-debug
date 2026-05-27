# ClickHouse 专项排查指南

## 常见故障

### 1. Parts 过多导致性能下降

**症状**
- 查询变慢、merge 压力大
- `Too many parts` 错误

**排查**
```sql
-- 查看活跃 parts 数量
SELECT count() AS active_parts FROM system.parts WHERE active;

-- 按表统计
SELECT database, table, count() AS parts
FROM system.parts WHERE active
GROUP BY database, table ORDER BY parts DESC;

-- 超过 300 个 parts 就该关注
```

**修复**
```sql
-- 增大批量写入（减少小批次）
-- 应用侧：攒够数据再 INSERT，推荐每批 >= 10000 行

-- 调整 merge 阈值（写入密集场景）
ALTER TABLE your_table MODIFY SETTING
  parts_to_delay_insert = 300,
  parts_to_throw_insert = 600;

-- 紧急：手动触发 merge
OPTIMIZE TABLE your_table FINAL;
```

### 2. 写入失败

**症状**
- INSERT 报错
- 数据类型不匹配、字段数不对

**排查**
```sql
-- 查看最近错误
SELECT * FROM system.errors
ORDER BY last_error_time DESC LIMIT 10;

-- 查看表结构
DESCRIBE your_table;

-- 检查正在运行的查询
SELECT query_id, user, query, elapsed
FROM system.processes
WHERE query LIKE 'INSERT%';
```

**修复**
```bash
# 检查磁盘空间（先排除物理限制）
df -h /var/lib/clickhouse

# 检查表引擎是否支持写入
SELECT name, engine FROM system.tables
WHERE database = 'your_db';
# MaterializedView / Distributed 表不能直接 INSERT
```
```sql
-- 修复数据类型问题
-- 常见坑：UInt64 传负数、DateTime 传非法格式
SELECT toTypeName(column_name) FROM your_table LIMIT 1;
```

### 3. 磁盘空间不足

**症状**
- `No space left on device`
- 写入突然报错

**排查**
```sql
-- 查看各表占用磁盘空间
SELECT database, table,
  formatReadableSize(sum(bytes_on_disk)) AS disk_size,
  count() AS parts_count
FROM system.parts WHERE active
GROUP BY database, table
ORDER BY sum(bytes_on_disk) DESC;

-- 查看压缩率
SELECT formatReadableSize(sum(data_compressed_bytes)) AS compressed,
       formatReadableSize(sum(data_uncompressed_bytes)) AS uncompressed
FROM system.columns
WHERE database = 'your_db';
```

**修复**
```sql
-- 设置 TTL 自动清理旧数据
ALTER TABLE your_table MODIFY TTL event_date + INTERVAL 30 DAY;

-- 手动删除旧分区
ALTER TABLE your_table DROP PARTITION '202401';

-- 检查并清理 detached parts
SELECT database, table, name
FROM system.detached_parts;
-- 确认无用后手动删除文件：rm /var/lib/clickhouse/data/.../detached/*
```

### 4. Merge 卡住

**症状**
- parts 只增不减
- `system.merges` 中有长时间运行的 merge

**排查**
```sql
-- 查看正在运行的 merge
SELECT database, table, elapsed, progress,
  formatReadableSize(total_size_bytes_compressed) AS size
FROM system.merges
ORDER BY elapsed DESC;

-- 查看 merge 历史
SELECT event_time, database, table, duration_ms, rows_read, rows_written
FROM system.part_log
WHERE event_type = 'MergeParts'
ORDER BY event_time DESC LIMIT 20;
```

**修复**
```bash
# kill 卡住的 merge（通过 KILL QUERY）
# 先找到 query_id
SELECT query_id FROM system.processes WHERE query LIKE 'MUTATE%' OR query LIKE 'OPTIMIZE%';
```
```sql
KILL QUERY WHERE query_id = 'xxx';

-- 调整 merge 线程数（默认 16，IO 密集可降为 4-8）
-- /etc/clickhouse-server/config.d/merge.xml
-- <background_pool_size>8</background_pool_size>

-- 降低 merge 压力
ALTER TABLE your_table MODIFY SETTING
  max_bytes_to_merge_at_min_space_in_pool = 107374182400;  -- 100GB
```

### 5. 查询变慢

**症状**
- SELECT 响应时间增加
- 以前很快的查询突然变慢

**排查**
```sql
-- 查看最近慢查询
SELECT query, event_time, query_duration_ms, read_rows, memory_usage
FROM system.query_log
WHERE type = 'QueryFinish' AND query_duration_ms > 1000
ORDER BY event_time DESC LIMIT 20;

-- 检查是否缺少索引
SELECT database, table, name, type
FROM system.data_skipping_indices
WHERE database = 'your_db';

-- 检查分区裁剪是否生效
EXPLAIN PLAN indexes = 1
SELECT * FROM your_table WHERE event_date = '2024-05-27';
```

**修复**
```sql
-- 添加跳数索引（对大表效果明显）
ALTER TABLE your_table ADD INDEX idx_col1 col1 TYPE bloom_filter GRANULARITY 3;
ALTER TABLE your_table MATERIALIZE INDEX idx_col1;

-- 调整查询级参数
SET max_threads = 16;                    -- 并行度
SET max_memory_usage = 10737418240;      -- 单查询 10GB 上限
SET max_block_size = 65536;              -- 默认即可，大表可调大

-- 优化 ORDER BY（利用主键前缀）
-- 查询条件尽量包含主键第一列
```

## 性能调优参数速查

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| `max_insert_block_size` | `1048576` | 每批插入的默认行数（1M） |
| `parts_to_delay_insert` | `300` | parts 达到此值开始降速写入 |
| `parts_to_throw_insert` | `600` | parts 达到此值直接拒绝写入 |
| `background_pool_size` | `8~16` | merge 线程数，根据磁盘 IO 调整 |
| `merge_with_ttl_timeout` | `3600` | TTL merge 最小间隔（秒） |
| `max_partitions_per_insert_block` | `100` | 单次 INSERT 最大分区数 |

### TTL 配置建议

```sql
-- 表级 TTL：数据保留 30 天
CREATE TABLE logs (
  event_time DateTime,
  message String
) ENGINE = MergeTree()
ORDER BY event_time
TTL event_time + INTERVAL 30 DAY
SETTINGS merge_with_ttl_timeout = 3600;

-- 列级 TTL：老数据压缩存档
ALTER TABLE logs MODIFY COLUMN message String
  CODEC(ZSTD(3))
  TTL event_time + INTERVAL 7 DAY TO DISK 'cold';
```

## 快速诊断脚本

```sql
-- 一键查看 ClickHouse 健康状态

-- 磁盘
SELECT formatReadableSize(sum(bytes_on_disk)) AS total_disk
FROM system.parts WHERE active;

-- Parts
SELECT database, table, count() AS parts
FROM system.parts WHERE active
GROUP BY database, table ORDER BY parts DESC LIMIT 10;

-- 正在运行的查询
SELECT query_id, user, elapsed, read_rows, memory_usage
FROM system.processes ORDER BY elapsed DESC;

-- 最近错误
SELECT name, value, last_error_time
FROM system.errors ORDER BY last_error_time DESC LIMIT 5;

-- Merge 状态
SELECT database, table, elapsed, progress
FROM system.merges ORDER BY elapsed DESC;
```
