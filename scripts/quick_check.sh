#!/bin/bash
# 流处理管道快速检查脚本（不需要 Prometheus）
# 用法: bash quick_check.sh [compose_file]
# 输出: 一份完整的管道状态快照，用户可以贴给 AI 做诊断

COMPOSE_FILE="${1:-docker-compose.yml}"
COMPOSE_CMD="docker compose"

# 自动检测 compose 命令
if command -v docker-compose &>/dev/null && ! docker compose version &>/dev/null 2>&1; then
  COMPOSE_CMD="docker-compose"
fi

# 如果没有 compose，降级到 docker
if ! command -v docker &>/dev/null; then
  echo "错误：未找到 docker 命令"
  exit 1
fi

echo "=========================================="
echo " 流处理管道快速检查"
echo " $(date '+%Y-%m-%d %H:%M:%S')"
echo "=========================================="

echo ""
echo "=== 1. 容器状态 ==="
if [ -f "$COMPOSE_FILE" ]; then
  $COMPOSE_CMD -f "$COMPOSE_FILE" ps 2>/dev/null || docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
else
  docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
fi

echo ""
echo "=== 2. 系统资源 ==="
echo "-- 内存 --"
free -h
echo "-- 磁盘 --"
df -h
echo "-- 负载 --"
uptime

echo ""
echo "=== 3. Kafka Consumer Lag ==="
# 尝试多种方式获取 Kafka 容器名
KAFKA_CONTAINER=$(docker ps --format '{{.Names}}' | grep -iE "kafka|broker" | head -1)
if [ -n "$KAFKA_CONTAINER" ]; then
  docker exec "$KAFKA_CONTAINER" kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --all-groups --describe 2>/dev/null || \
  docker exec "$KAFKA_CONTAINER" /bin/kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --all-groups --describe 2>/dev/null || \
  echo "(kafka-consumer-groups 不可用，尝试: docker exec $KAFKA_CONTAINER kafka-consumer-groups --bootstrap-server localhost:9092 --list)"
else
  echo "(未找到 Kafka 容器)"
fi

echo ""
echo "=== 4. Redis 状态 ==="
REDIS_CONTAINER=$(docker ps --format '{{.Names}}' | grep -iE "redis" | head -1)
if [ -n "$REDIS_CONTAINER" ]; then
  echo "-- 内存 --"
  docker exec "$REDIS_CONTAINER" redis-cli INFO memory 2>/dev/null | grep -E "used_memory_human|maxmemory_human"
  echo "-- 连接数 --"
  docker exec "$REDIS_CONTAINER" redis-cli INFO clients 2>/dev/null | grep "connected_clients"
  echo "-- 命令统计 --"
  docker exec "$REDIS_CONTAINER" redis-cli INFO stats 2>/dev/null | grep -E "instantaneous_ops|keyspace_hits|keyspace_misses|evicted_keys"
else
  echo "(未找到 Redis 容器)"
fi

echo ""
echo "=== 5. ClickHouse 状态 ==="
CH_CONTAINER=$(docker ps --format '{{.Names}}' | grep -iE "clickhouse" | head -1)
if [ -n "$CH_CONTAINER" ]; then
  echo "-- 活跃 parts --"
  docker exec "$CH_CONTAINER" clickhouse-client --query "SELECT count() as parts FROM system.parts WHERE active" 2>/dev/null || echo "(clickhouse-client 不可用)"
  echo "-- 表行数 --"
  docker exec "$CH_CONTAINER" clickhouse-client --query "SELECT database, table, sum(rows) as total_rows, formatReadableSize(sum(bytes_on_disk)) as size FROM system.parts WHERE active GROUP BY database, table ORDER BY total_rows DESC LIMIT 10" 2>/dev/null
  echo "-- Merge 活动 --"
  docker exec "$CH_CONTAINER" clickhouse-client --query "SELECT count() as active_merges FROM system.merges" 2>/dev/null
else
  echo "(未找到 ClickHouse 容器)"
fi

echo ""
echo "=== 6. 最近日志（各容器最后 10 行） ==="
for svc in $(docker ps --format '{{.Names}}' 2>/dev/null); do
  echo "--- $svc ---"
  docker logs --tail=10 "$svc" 2>&1 | grep -iE "error|warn|fail|oom|timeout|refused|reject|drop|full" | tail -5
  # 如果没有匹配的日志，显示最后 3 行
  if [ $? -ne 0 ]; then
    docker logs --tail=3 "$svc" 2>&1
  fi
done

echo ""
echo "=== 7. TCP 连接状态 ==="
echo "-- CLOSE-WAIT 数量: $(ss -tan state close-wait 2>/dev/null | wc -l) --"
echo "-- TIME-WAIT 数量: $(ss -s 2>/dev/null | grep -o 'timewait [0-9]*' | awk '{print $2}') --"
echo "-- ESTABLISHED 数量: $(ss -s 2>/dev/null | grep -o 'estab [0-9]*' | awk '{print $2}') --"

echo ""
echo "=== 8. 文件描述符 ==="
if [ -f /proc/sys/fs/file-nr ]; then
  echo "$(cat /proc/sys/fs/file-nr | awk '{print "已用: "$1" / 已分配: "$2" / 上限: "$3}')"
fi

echo ""
echo "=========================================="
echo " 检查完成。请将以上输出贴给 AI 做诊断。"
echo "=========================================="
