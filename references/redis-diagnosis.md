# Redis 专项排查指南

## 常见故障

### 1. 内存不足 / OOM

**症状**
- `WRONGTYPE Operation against a key holding the wrong kind of value`
- `OOM command not allowed when used memory > 'maxmemory'`

**排查**
```bash
redis-cli INFO memory
# 关注：used_memory_human / maxmemory_human / mem_fragmentation_ratio

redis-cli MEMORY DOCTOR
redis-cli MEMORY STATS
```

**修复**
```bash
# 设置内存上限（生产必须）
redis-cli CONFIG SET maxmemory 4gb

# 淘汰策略（缓存场景推荐 allkeys-lru）
redis-cli CONFIG SET maxmemory-policy allkeys-lru

# 持久化到配置文件
redis-cli CONFIG REWRITE
```

### 2. 连接数耗尽

**症状**
- `ERR max number of clients reached`
- 应用连接池报连接超时

**排查**
```bash
redis-cli INFO clients
# 关注：connected_clients / maxclients / blocked_clients

redis-cli CLIENT LIST | wc -l
# 找出连接最多的来源 IP
redis-cli CLIENT LIST | awk '{print $2}' | cut -d= -f2 | cut -d: -f1 | sort | uniq -c | sort -rn
```

**修复**
```bash
# 调大连接数上限
redis-cli CONFIG SET maxclients 10000

# 杀掉空闲连接（idle > 300s）
redis-cli CLIENT LIST | awk '/idle=[3-9][0-9][0-9]/{print $2}' | cut -d= -f2 | xargs -I{} redis-cli CLIENT KILL ID {}

# 应用侧：检查连接池泄漏，确保用完归还
```

### 3. 慢查询

**症状**
- 应用 P99 延迟飙高
- Redis 响应变慢

**排查**
```bash
redis-cli SLOWLOG GET 10
# 关注：command、executionTime、timestamp

# 检查慢查询阈值（默认 10ms）
redis-cli CONFIG GET slowlog-log-slower-than
```

**修复**
```bash
# 禁止使用的危险命令（线上务必禁用）
redis-cli CONFIG SET rename-command KEYS ""
redis-cli CONFIG SET rename-command FLUSHALL ""
redis-cli CONFIG SET rename-command FLUSHDB ""

# 替代方案
# KEYS * → SCAN（游标迭代）
# HGETALL → HSCAN（大 HASH 场景）
# 大 SET/ZSET → SSCAN / ZSCAN
```

### 4. 主从同步问题

**症状**
- 从节点数据落后
- `master_link_status:down`

**排查**
```bash
redis-cli INFO replication
# 关注：master_link_status / master_last_io_seconds_ago / master_sync_left_bytes

# 从节点查看同步状态
redis-cli -h <slave_ip> INFO replication
```

**修复**
```bash
# 检查主从网络连通性
ping <master_ip>
telnet <master_ip> 6379

# 调大复制积压缓冲区（默认 1MB 太小）
redis-cli CONFIG SET repl-backlog-size 128mb

# 如果数据差距大，考虑重建从节点
# 从节点执行：SLAVEOF NO ONE → 清空数据 → 重新 SLAVEOF
```

### 5. 持久化导致阻塞

**症状**
- 周期性延迟飙高（RDB 快照或 AOF rewrite 时）
- 写入偶尔卡顿

**排查**
```bash
redis-cli INFO persistence
# 关注：rdb_last_bgsave_status / aof_last_bgrewrite_status
# rdb_last_bgsave_time_sec / aof_last_rewrite_time_sec

# 检查当前是否在做持久化
redis-cli LASTSAVE
```

**修复**
```bash
# RDB：调整 save 参数（减少频率或关闭）
# redis.conf
save 3600 1000    # 1小时内有1000次写入才触发（宽松）
save ""            # 关闭 RDB（纯 AOF 场景）

# AOF：开启异步 rewrite（默认已是 yes）
redis-cli CONFIG SET no-appendfsync-on-rewrite yes

# 混合持久化（Redis 4.0+，兼顾速度和安全）
redis-cli CONFIG SET aof-use-rdb-preamble yes
```

## 性能调优参数速查

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| `maxmemory-policy` | `allkeys-lru` | 缓存场景；需要精确淘汰用 `volatile-lru` |
| `timeout` | `300` | 空闲连接 300s 后断开 |
| `tcp-keepalive` | `60` | 60s 探活，防止死连接堆积 |
| `lazyfree-lazy-eviction` | `yes` | 淘汰时异步释放内存 |
| `lazyfree-lazy-expire` | `yes` | 过期 key 异步删除 |
| `lazyfree-lazy-server-del` | `yes` | DEL 命令异步执行 |
| `hz` | `10~100` | 后台任务频率，高负载可调高 |
| `maxclients` | `>=10000` | 根据实际连接数设置 |

## 快速诊断脚本

```bash
# 一键查看 Redis 健康状态
echo "=== Memory ===" && redis-cli INFO memory | grep -E "used_memory_human|maxmemory_human|mem_fragmentation_ratio"
echo "=== Clients ===" && redis-cli INFO clients | grep -E "connected_clients|maxclients"
echo "=== Replication ===" && redis-cli INFO replication | grep -E "role|master_link_status|connected_slaves"
echo "=== Persistence ===" && redis-cli INFO persistence | grep -E "rdb_last_bgsave_status|aof_last_bgrewrite_status"
echo "=== Slow Log ===" && redis-cli SLOWLOG LEN
```
