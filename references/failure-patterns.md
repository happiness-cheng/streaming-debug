# 流处理管道故障模式库

> Kafka + Redis + ClickHouse 流处理管道常见故障模式速查。
> 共 12 个模式：通用模式 8 个 + 项目特定模式 4 个。

---

## 模式 1：Kafka Consumer Lag 持续增长

**症状**：`kafka-consumer-groups --describe` 输出的 LAG 列数字越来越大，长时间不减少甚至归零无望。应用层表现为事件处理延迟越来越高，业务数据和实时数据出现明显时间差。

**根因**：消费者处理速度小于生产者写入速度。常见原因包括：单线程消费无法跟上多分区的写入速率、处理逻辑中包含阻塞 I/O（如同步写 Redis/ClickHouse）、partition 数量不足导致并行度上不去、消费者频繁 GC 或重启。

**验证命令**：
```bash
# 查看 consumer group 的 lag 分布
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group <group_name>

# 持续监控 lag 变化趋势（每 5 秒刷新）
watch -n 5 "kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group <group_name> | awk 'NR>1{sum+=\$6}END{print \"Total lag: \"sum}'"
```

**修复方案**：
1. 增加 consumer 实例数量（实例数 <= partition 数）
2. 增加 topic partition 数以提升并行度上限
3. 优化处理逻辑：将同步操作改为异步/批量
4. 批量消费：一次 poll 多条消息，批量写入下游
5. 检查消费者是否有频繁 rebalance（通过日志确认）

**适用组件**：Kafka

**真实案例**：某流处理项目在生产环境中遇到 consumer lag 持续增长，排查发现是单线程消费者同步写 Redis 导致消费速率跟不上写入速率。

---

## 模式 2：Redis 内存打满导致 OOM

**症状**：应用写入 Redis 时报错 `(error) OOM command not allowed when used memory > 'maxmemory'`，所有写操作（SET、LPUSH、SADD 等）全部失败，读操作正常。

**根因**：Redis 的 `maxmemory` 配置未设置（默认不限制）或设置得比物理内存大，导致数据持续增长直到占满系统内存。或者设置了 `maxmemory` 但淘汰策略（`maxmemory-policy`）为 `noeviction`（默认值），不主动淘汰任何 key。

**验证命令**：
```bash
# 查看内存使用情况
redis-cli INFO memory | grep -E "used_memory_human|maxmemory_human|mem_fragmentation_ratio"

# 查看当前淘汰策略
redis-cli CONFIG GET maxmemory-policy

# 查看占用内存最多的 key（需要 redis-rdb-tools 或 MEMORY USAGE）
redis-cli --bigkeys
```

**修复方案**：
1. 设置合理的 maxmemory：`redis-cli CONFIG SET maxmemory 2gb`
2. 选择淘汰策略：`redis-cli CONFIG SET maxmemory-policy allkeys-lru`
3. 为 key 设置 TTL，避免数据永久堆积
4. 排查哪些 key 占用最多内存，优化数据结构（如用 ziplist 编码小 hash/list）
5. 将配置写入 redis.conf 防止重启后丢失

**适用组件**：Redis

**真实案例**：某流处理项目在生产环境中遇到 Redis OOM，排查发现去重用的 SADD 集合没有设置 TTL，运行数周后集合无限增长。

---

## 模式 3：ClickHouse Merge 压力过大

**症状**：查询响应变慢、写入偶尔超时，`system.parts` 表中 active parts 数量超过 300，服务器 CPU 持续飙高，后台 merge 线程满负荷运行。

**根因**：小批量高频写入 ClickHouse（比如每次写几行、每秒写多次），每次写入生成一个 data part。后台 merge 线程负责将小 part 合并为大 part，但如果写入速率超过 merge 速率，parts 会不断堆积，导致查询时需要扫描大量 part、内存占用增加。

**验证命令**：
```bash
# 查看当前 active parts 数量
clickhouse-client --query "SELECT database, table, count() AS parts, sum(rows) AS total_rows FROM system.parts WHERE active GROUP BY database, table ORDER BY parts DESC"

# 查看 merge 线程状态
clickhouse-client --query "SELECT * FROM system.merges"

# 查看 parts 数量趋势（每 10 秒刷新）
watch -n 10 'clickhouse-client --query "SELECT count() FROM system.parts WHERE active"'
```

**修复方案**：
1. 增大批量写入大小：攒够一批（如 10000 行）再一次性写入
2. 调整 merge 参数：增大 `max_bytes_to_merge_at_max_space_in_pool`
3. 为历史数据添加 TTL 自动清理：`ALTER TABLE ... MODIFY TTL date + INTERVAL 30 DAY`
4. 使用 Buffer 表引擎做写入缓冲，自动批量刷入目标表
5. 检查是否需要调整 `max_partitions_per_insert_block`

**适用组件**：ClickHouse

**真实案例**：某流处理项目在生产环境中遇到 ClickHouse 查询变慢，排查发现 parts 数量超过 500，原因是事件逐条写入而非批量。

---

## 模式 4：磁盘空间不足

**症状**：写入操作失败，日志中出现 `No space left on device`，Kafka producer 报错、ClickHouse 写入拒绝、Docker 容器无法启动。系统日志中可能伴随 I/O error。

**根因**：多个组件的磁盘占用叠加导致磁盘空间耗尽。常见来源包括：Kafka topic 的 retention 未设置导致数据永久保留、ClickHouse 数据持续增长无 TTL、Docker 构建缓存和残留 volume 堆积、应用日志文件无限增长、core dump 文件堆积。

**验证命令**：
```bash
# 查看磁盘使用情况
df -h

# 查看 Docker 占用
docker system df

# 查找大文件（大于 1GB）
find / -type f -size +1G -exec ls -lh {} \; 2>/dev/null

# 查看 Kafka topic 的 retention 配置
kafka-configs --bootstrap-server localhost:9092 --entity-type topics --entity-name <topic_name> --describe | grep retention
```

**修复方案**：
1. 紧急清理：`docker system prune -af --volumes` 释放 Docker 空间
2. 设置 Kafka retention：`kafka-configs --bootstrap-server localhost:9092 --entity-type topics --entity-name <topic> --alter --add-config retention.ms=604800000`（7 天）
3. 设置 ClickHouse TTL：`ALTER TABLE ... MODIFY TTL date + INTERVAL 30 DAY`
4. 清理日志文件：`journalctl --vacuum-time=7d`
5. 长期：配置磁盘监控告警（使用率 > 80% 时告警）

**适用组件**：Kafka / ClickHouse / Docker

**真实案例**：某流处理项目在生产环境中遇到磁盘满，排查发现 Kafka 某 topic 未设置 retention，数据保留了数周。

---

## 模式 5：TCP 连接数耗尽 / CLOSE-WAIT 堆积

**症状**：新连接建立失败，应用报 `Too many open files` 或 `Cannot assign requested address`。用 `ss -tan state close-wait` 查看发现大量 CLOSE-WAIT 状态连接。服务端口可能还在 LISTEN 但无法接受新连接。

**根因**：客户端关闭了连接（进入 FIN-WAIT），但服务端代码没有正确关闭对应的 socket（连接停留在 CLOSE-WAIT）。常见原因包括：代码中连接对象未释放（资源泄漏）、连接池耗尽后没有回收机制、keep-alive 超时设置过长、文件描述符限制（ulimit）过低。

**验证命令**：
```bash
# 查看各状态连接数统计
ss -s

# 统计 CLOSE-WAIT 数量
ss -tan state close-wait | wc -l

# 查看文件描述符限制
ulimit -n

# 查看哪个进程持有最多文件描述符
ls -la /proc/*/fd 2>/dev/null | awk -F'/' '{print $3}' | sort | uniq -c | sort -rn | head -20
```

**修复方案**：
1. 排查 CLOSE-WAIT 来源：`ss -tanp state close-wait` 查看对应进程 PID
2. 增加文件描述符限制：`ulimit -n 65535`（临时）或修改 `/etc/security/limits.conf`（永久）
3. 检查应用代码中的连接释放逻辑，确保 finally 块中关闭连接
4. 设置合理的连接超时：TCP keepalive 时间和连接池最大空闲时间
5. 重启问题服务释放堆积的连接

**适用组件**：应用层

**真实案例**：某流处理项目在生产环境中遇到 CLOSE-WAIT 堆积，排查发现 Redis 连接池耗尽后未回收过期连接。

---

## 模式 6：Kafka DNS 解析失败

**症状**：producer/consumer 启动时报 `Failed to resolve`、`Connection refused` 或长时间卡在 `Connection to node -1 could not be established`。应用无法连接到 Kafka broker，但 Kafka broker 本身运行正常。

**根因**：Docker bridge 网络下容器间 DNS 解析不通，或 `advertised.listeners` 配置错误。具体场景包括：docker-compose.yml 中服务名拼写不一致、使用了 `localhost` 或 `127.0.0.1` 作为 advertised 地址（容器内解析不到宿主机）、Kafka 容器和应用容器不在同一个 Docker network 中。

**验证命令**：
```bash
# 从应用容器内测试 DNS 解析
docker exec <app_container> nslookup kafka
docker exec <app_container> ping -c 2 kafka

# 查看 Docker 网络配置
docker network inspect <network_name>

# 查看 Kafka 的 listeners 配置
docker exec <kafka_container> kafka-configs --bootstrap-server localhost:9092 --entity-type brokers --entity-name 1 --describe
```

**修复方案**：
1. 检查 docker-compose.yml 中 Kafka 和应用是否在同一个 networks 下
2. 确保 `KAFKA_ADVERTISED_LISTENERS` 使用容器名而非 `localhost`：`PLAINTEXT://kafka:9092`
3. 使用 `KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092` 监听所有网卡
4. 确保 `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` 和 `KAFKA_INTER_BROKER_LISTENER_NAME` 配置正确
5. 重启容器使配置生效：`docker-compose down && docker-compose up -d`

**适用组件**：Kafka / Docker

**真实案例**：某流处理项目在生产环境中遇到容器间 Kafka 连接失败，排查发现 advertised.listeners 配置为 localhost。

---

## 模式 7：应用内存泄漏（非 Redis）

**症状**：应用进程的 RSS（Resident Set Size）持续增长不回落，最终被系统 OOM killer 杀掉（dmesg 中出现 `Out of memory: Killed process`）。应用表现为运行一段时间后突然崩溃重启。

**根因**：代码中存在未释放的内存。常见原因包括：无界队列/缓冲区持续增长（如日志缓冲区、待处理消息队列没有大小上限）、连接对象泄漏（创建连接后未关闭，对象无法被 GC）、缓存无淘汰策略（本地 HashMap 缓存只增不减）、C++ 中的内存泄漏（new/delete 不匹配）。

**验证命令**：
```bash
# 查看进程内存使用排行
ps aux --sort=-%mem | head -20

# 实时监控进程内存变化
top -p <pid>

# C++ 项目用 valgrind 检测泄漏
valgrind --leak-check=full --track-origins=yes ./your_binary

# Go/Java 项目用 pprof 或 heap dump
# Go: curl http://localhost:6060/debug/pprof/heap > heap.prof
# Java: jmap -dump:live,format=b,file=heap.hprof <pid>
```

**修复方案**：
1. 给所有缓冲区/队列设置最大容量限制，超过后丢弃或阻塞
2. 使用连接池管理数据库/Redis 连接，设置最大连接数和空闲回收
3. 定期 dump heap（Java: `jmap` / Go: `pprof`）分析内存增长来源
4. C++ 项目使用 AddressSanitizer 或 valgrind 定位泄漏点
5. 添加进程内存监控，超过阈值时自动重启

**适用组件**：应用层

**真实案例**：某流处理项目在生产环境中遇到应用进程 OOM killed，排查发现日志缓冲区无上限导致内存持续增长。

---

## 模式 8：Kafka Broker 不可用

**症状**：producer 报错 `Local: Broker transport failure` 或 `Local: All broker connections are down`，consumer 停止消费且不报错（卡住）。`kafka-broker-api-versions` 命令超时或失败。

**根因**：Kafka broker 进程本身出了问题。常见原因包括：broker 进程崩溃（segfault、OOM）、broker 所在磁盘已满无法写入日志、网络分区导致 broker 与 ZooKeeper/KRaft controller 失联、ZooKeeper 集群不可用（ZK 模式下）、broker 配置错误导致启动失败。

**验证命令**：
```bash
# 检查 broker 是否可达
kafka-broker-api-versions --bootstrap-server localhost:9092

# 查看 broker 日志
docker logs <kafka_container> --tail 100

# 检查 broker 所在磁盘
docker exec <kafka_container> df -h

# 查看 broker 进程状态
docker exec <kafka_container> ps aux | grep kafka
```

**修复方案**：
1. 检查 broker 日志定位崩溃原因：`docker logs <kafka_container> --tail 200`
2. 重启 broker：`docker restart <kafka_container>`
3. 检查磁盘空间是否充足，必要时清理
4. 检查网络连通性，特别是 broker 与 ZooKeeper/KRaft controller 之间的连接
5. 如果是 KRaft 模式，检查 `meta.properties` 中的 `cluster.id` 和 `node.id` 是否正确

**适用组件**：Kafka

**真实案例**：某流处理项目在生产环境中遇到 Kafka broker 不可用，排查发现 broker 所在磁盘分区已满。

---

## 模式 9：Kafka Producer 虚假成功

**症状**：Prometheus metrics 中 `kafka_ok_total` 持续增长，看起来发送正常，但下游 consumer 收到的消息数量远少于 producer 发送数量。消息"丢失"但没有任何错误日志。

**根因**：`rd_kafka_produce()` 返回 0 只表示消息被成功放入本地发送缓冲队列，并不代表消息已经到达 broker。真正的发送结果需要通过 delivery report callback（`dr_msg_cb`）才能获知。如果没有注册回调并调用 `rd_kafka_poll()`，消息可能在本地缓冲区中丢失（如缓冲满、网络失败、broker 拒绝），但应用层完全无感知。

**验证命令**：
```bash
# 对比 producer 发送计数和 consumer 接收计数
# producer 端
curl -s localhost:9090/metrics | grep kafka_ok_total

# consumer 端（如果也有 metrics）
curl -s localhost:9091/metrics | grep kafka_consumed_total

# 差值即为"丢失"的消息数
```

**修复方案**：
1. 添加 delivery report callback：`rd_kafka_conf_set_dr_msg_cb(conf, dr_msg_cb)`
2. 在回调中记录成功/失败计数，失败时重试或写入死信队列
3. 确保有线程定期调用 `rd_kafka_poll()` 触发回调执行
4. 对比 producer 发送量和 consumer 接收量，设置告警当差值超过阈值
5. 考虑使用 `rd_kafka_flush()` 在关键节点确保消息送达

**适用组件**：Kafka / 应用层

**真实案例**：在 event_collector 项目中，kafka_ok_total 持续增长但 event_stream_engine 端接收到的消息量明显偏少。排查发现 producer 使用了 fire-and-forget 模式（无 delivery report callback），消息在本地缓冲区溢出时被静默丢弃，而 metrics 统计的是入队成功而非发送成功。

---

## 模式 10：event_id 碰撞导致高 Reject

**症状**：reject 率异常升高（远超正常水平），但日志显示被拒绝的事件内容本身是合法的，并非格式错误或重复。排查事件字段没有发现问题，看起来像是合法事件被"误杀"。

**根因**：去重组件使用 Redis SADD 对 event_id 做去重，如果 event_id 的生成策略存在缺陷（例如只使用时间戳或时间戳+低精度计数器），高并发下容易产生碰撞。两个不同的事件生成了相同的 event_id，后到的那个会被 SADD 返回 0（已存在），被去重组件判定为重复事件而拒绝。

**验证命令**：
```bash
# 检查 event_id 的生成逻辑
grep -n "event_id" src/*.cpp src/*.py

# 从日志中提取被 reject 的 event_id，检查是否有碰撞
grep "reject" /var/log/app.log | awk '{print $event_id}' | sort | uniq -d

# 对 event_id 生成逻辑做碰撞测试
python3 -c "
from collections import Counter
ids = Counter()
for i in range(1000000):
    # 替换为你的实际生成逻辑
    eid = f'{int(time.time()*1000000)}'
    ids[eid] += 1
print(f'Collisions: {sum(v-1 for v in ids.values())}')
"
```

**修复方案**：
1. 改用 timestamp + counter + random 组合：`{timestamp_us}_{thread_id}_{counter}_{random_4bytes}`
2. 或直接使用 UUID v4（128 位随机，碰撞概率可忽略）
3. 避免使用纯时间戳或时间戳 + 进程 ID 的组合（多实例部署下碰撞风险高）
4. 在高吞吐场景下，推荐使用 Snowflake ID（有序 + 唯一 + 64 位）

**适用组件**：应用层 / Redis

**真实案例**：在 event_collector 项目中，event_id 仅由时间戳和简单的自增计数器组成。在多实例部署且 QPS 较高时（>10000），不同实例在同一微秒内可能生成相同的 event_id，导致去重组件误判合法事件为重复事件，reject 率异常升高。

---

## 模式 11：Prometheus Metrics 端点无响应

**症状**：curl metrics 端口超时（`Connection timed out`），但进程仍在运行（`ps` 能看到 PID）。应用似乎还在工作（如日志仍有输出），但 Prometheus 抓取失败，Grafana 面板显示数据断流。

**根因**：应用进程进入僵死状态（deadlock），主线程或 metrics 线程被某个锁阻塞。TCP 端口仍处于 LISTEN 状态（内核维护的 backlog），但应用不再调用 `accept()` 处理新连接。常见原因包括：metrics 线程和业务线程竞争同一把锁、日志锁被长时间持有、某个阻塞操作没有超时设置。

**验证命令**：
```bash
# 确认端口在 LISTEN 但不响应
ss -tlnp | grep <metrics_port>

# 用 strace 跟踪进程系统调用，看是否卡在 futex/lock
strace -p <pid> -e trace=futex,accept,read,write -t

# 查看进程的所有线程状态
ls -la /proc/<pid>/task/
cat /proc/<pid>/task/*/status | grep -E "^(Name|State|Pid)"

# 检查是否有死锁（gdb）
gdb -p <pid> -batch -ex "thread apply all bt"
```

**修复方案**：
1. 立即恢复：kill 进程让 watchdog（如 systemd、Docker restart policy）自动重启
2. 排查死锁：用 gdb attach 查看所有线程的调用栈，找到阻塞点
3. 检查 metrics 线程是否与业务线程共享了锁，metrics 端点应尽量无锁
4. 为所有阻塞操作添加超时机制
5. 添加 health check 端点和 watchdog 进程监控

**适用组件**：应用层

**真实案例**：在 event_collector 项目中，Prometheus metrics 端点偶尔无响应。strace 跟踪发现 metrics 线程卡在 futex 等待一把被业务线程持有的日志锁，而业务线程正在阻塞等待 Kafka 发送完成，形成链式死锁。

---

## 模式 12：配置缺失导致启动崩溃

**症状**：Docker 容器启动后立即退出（`Exited (1)`），`docker logs` 显示环境变量未设置或为空值。应用在初始化阶段就报错退出，没有任何服务端口在监听。

**根因**：应用依赖的必要环境变量没有在 docker-compose.yml 或 .env 文件中配置。常见缺失的变量包括：`HMAC_KEY`（签名密钥）、`KAFKA_BOOTSTRAP`（Kafka 地址）、`REDIS_HOST`（Redis 地址）、`CLICKHOUSE_HOST`（ClickHouse 地址）。应用在 main 函数中读取环境变量时发现为空直接 abort。

**验证命令**：
```bash
# 查看容器日志
docker logs <container_name> --tail 50

# 查看容器内实际的环境变量
docker exec <container_name> env | sort

# 查看 docker-compose.yml 中定义的环境变量
grep -A 20 "environment:" docker-compose.yml

# 对比应用要求的环境变量和实际设置的
diff <(grep -r "getenv\|os.environ\|std::getenv" src/ | sed 's/.*getenv("\([^"]*\)").*/\1/' | sort -u) \
     <(docker exec <container_name> env | cut -d= -f1 | sort)
```

**修复方案**：
1. 检查日志中具体缺少哪个环境变量
2. 在 docker-compose.yml 或 .env 文件中添加缺失的环境变量
3. 为非关键环境变量设置默认值（在代码中用 `getenv("X") ?: "default"`）
4. 添加启动前配置校验：应用启动时检查所有必要环境变量，给出明确的错误信息而不是 segfault
5. 使用 `.env.example` 文件记录所有需要的环境变量及说明

**适用组件**：应用层 / Docker

**真实案例**：在 event_collector 和 event_stream_engine 项目部署时，新克隆的仓库直接 `docker-compose up` 失败，日志显示 `HMAC_KEY not set`。原因是 HMAC_KEY 只在开发环境的 shell 中 export 过，没有写入 docker-compose.yml 或 .env 文件，导致任何新环境都无法启动。
