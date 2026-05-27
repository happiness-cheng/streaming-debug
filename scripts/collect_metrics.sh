#!/bin/bash
# 从 Prometheus 抓取流处理管道关键指标
# 用法: ./collect_metrics.sh [prometheus_url]
# 默认: http://localhost:9090

PROMETHEUS=${1:-http://localhost:9090}

echo "=========================================="
echo " Prometheus 指标采集"
echo " $PROMETHEUS"
echo " $(date '+%Y-%m-%d %H:%M:%S')"
echo "=========================================="

# 查询 Prometheus API 的辅助函数
query_prom() {
  local name="$1"
  local expr="$2"
  echo ""
  echo "=== $name ==="
  result=$(curl -s --connect-timeout 5 "$PROMETHEUS/api/v1/query?query=$expr" 2>/dev/null)
  if echo "$result" | jq -e '.data.result' &>/dev/null; then
    echo "$result" | jq -r '.data.result[] | "\(.metric | to_entries | map("\(.key)=\(.value)") | join(" ")) = \(.value[1])"' 2>/dev/null
    if [ -z "$(echo "$result" | jq -r '.data.result[]')" ]; then
      echo "(无数据)"
    fi
  else
    echo "(查询失败或无数据)"
  fi
}

# Kafka 指标
query_prom "Kafka Consumer Lag" "kafka_consumergroup_lag"
query_prom "Kafka Topic Message Rate" "rate(kafka_topic_partition_current_offset[5m])"
query_prom "Kafka Producer Error Rate" "rate(kafka_server_brokertopicmetrics_messagesin_total[5m])"

# Redis 指标
query_prom "Redis 内存使用" "redis_memory_used_bytes"
query_prom "Redis 连接数" "redis_connected_clients"
query_prom "Redis 命令速率" "rate(redis_commands_processed_total[5m])"
query_prom "Redis 驱逐数" "redis_evicted_keys_total"

# ClickHouse 指标
query_prom "ClickHouse 写入行数速率" "rate(ClickHouseProfileEvents_InsertedRows[5m])"
query_prom "ClickHouse Merge 活动" "ClickHouseMetrics_Merges"
query_prom "ClickHouse 活跃 Parts" "ClickHouseMetrics_PartsActive"

# 用户业务指标（需要应用暴露 Prometheus 端点）
query_prom "业务: 接收事件数" "event_received_total"
query_prom "业务: Kafka 写入成功" "event_kafka_ok_total"
query_prom "业务: Kafka 写入失败" "event_kafka_fail_total"
query_prom "业务: 队列丢弃" "event_queue_drop_total"
query_prom "业务: 引擎拒绝" "engine_events_rejected"
query_prom "业务: 热路径降级" "engine_hot_fallback_cold"
query_prom "业务: 引擎队列深度" "engine_queue_size"

echo ""
echo "=========================================="
echo " 采集完成。"
echo "=========================================="
