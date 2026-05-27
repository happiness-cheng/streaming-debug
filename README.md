# streaming-debug

[![Claude Code Skill](https://img.shields.io/badge/Claude%20Code-Skill-blue)](https://claude.ai/code) [![MIT License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

> Claude Code 的流处理管道故障诊断 Skill。Kafka + Redis + ClickHouse，12 个真实踩坑案例，自动诊断，一键搭监控。

[English](#) | 中文

---

## 凌晨 3 点，你的手机响了

Kafka consumer lag 涨到 1900 万。

你打开终端，`docker compose logs --tail=200 kafka` 输出滚了三屏。`redis-cli INFO memory` 显示 used_memory 已经 98%。ClickHouse 的 `system.parts` 表里 active parts 超过 500。

三个组件，三个终端，三种日志格式。你不知道从哪查起。你知道大概是消费跟不上，但到底是 Kafka 的问题、Redis 的问题、还是 ClickHouse 写入太慢？

你需要一个懂流处理的助手。不是给你背八股文的那种，是真正见过这些故障、知道先查什么、能直接给你验证命令的那种。

**这就是 streaming-debug。**

---

## 为什么流处理管道的调试特别难？

单体应用出 bug，你翻一个日志文件就够了。流处理管道不是这样：

- **多组件耦合**：Kafka 负责消息传递，Redis 做去重/缓存，ClickHouse 做存储。一个组件慢，整个管道堵。但日志分散在三个地方。
- **异步不可见**：消息从 producer 到 consumer 经过 broker、网络、缓冲区，任何一个环节出问题，症状都表现为"数据少了"或"延迟高了"，但原因完全不同。
- **分布式无全局视图**：多实例部署下，你看不到"哪个 consumer 实例 lag 最大"、"哪个分区积压最严重"、"是所有节点都慢还是某一个"。
- **经验门槛高**：`rd_kafka_produce()` 返回 0 不代表发送成功，Redis SADD 去重有碰撞风险，ClickHouse 小批量写入会导致 parts 堆积——这些都是踩过坑才知道的。

**你缺的不是工具，是故障模式库。**

---

## 它怎么帮你？

```
你的症状描述
    │
    ▼
┌──────────────────────────────┐
│  第 1 步：确认信息            │  ← 不会跳过这步直接猜
│  症状 / 时间线 / 环境         │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  第 2 步：采集数据            │  ← 有 Prometheus 走自动采集
│  路径 A: 指标 API             │     没有？给你 quick_check.sh
│  路径 B: 手动命令速查         │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  第 3 步：匹配故障模式        │  ← 12 个真实案例库
│  完全吻合 → 置信度：高        │     每个猜测给置信度
│  部分吻合 → 置信度：中        │     匹配不到就说"新问题"
│  疑似    → 置信度：低         │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  第 4 步：输出诊断报告        │  ← 指标快照表格 + 根因分析
│  指标快照 / 根因 / 修复步骤   │     每个修复命令配验证命令
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  第 5 步：验证修复            │  ← 不假设修复成功
│  执行验证命令 → 确认生效      │     看到数据才说"好了"
└──────────────────────────────┘
```

---

## 和通用 AI 的区别

| | ChatGPT / Claude 无 Skill | streaming-debug |
|---|---|---|
| 建议质量 | "你可以检查 consumer lag" | "lag 集中在 partition 3，说明该分区对应的 consumer 实例有问题，运行这个命令确认：..." |
| 故障覆盖 | 泛泛而谈，靠概率猜 | 12 个真实踩坑案例，每个带症状、根因、验证命令、修复步骤 |
| 置信度 | 不给 | 每个诊断结论标注 高/中/低 置信度 |
| 验证闭环 | 给了修复就结束 | 每个修复命令配验证命令，确认生效才继续 |
| 监控搭建 | "你可以用 Prometheus" | `docker compose up -d` 一键拉起 Prometheus + Grafana，附带预置 dashboard |
| 可重复性 | 每次对话从零开始 | 故障模式库 + 诊断报告模板 + 指标采集脚本，结果可复现 |

**本质区别**：通用 AI 给你教科书，streaming-debug 给你老兵的笔记本。

---

## Quick Start

### 安装（3 步）

```bash
# 1. 拉取 Skill 到本地
git clone https://github.com/你的用户名/streaming-debug.git ~/.claude/skills/streaming-debug

# 2. 确认文件结构
ls ~/.claude/skills/streaming-debug/
# SKILL.md                        ← Skill 定义
# references/failure-patterns.md  ← 12 个故障模式（核心价值）
# references/kafka-diagnosis.md   ← Kafka 专项排查
# references/redis-diagnosis.md   ← Redis 专项排查
# references/clickhouse-diagnosis.md ← ClickHouse 专项排查
# references/prometheus-queries.md   ← PromQL 查询模板
# references/known-good-configs.md   ← 推荐配置参考
# scripts/quick_check.sh          ← 无监控快速检查
# scripts/collect_metrics.sh      ← Prometheus 指标采集
# assets/                         ← 监控配置（docker-compose + Grafana dashboard）
# examples/diagnosis-report.md    ← 诊断报告模板

# 3. 打开 Claude Code，输入触发词
# Claude 会自动加载这个 Skill
```

### 使用示例

```
你：consumer lag 涨到 1900 万，Kafka + Redis + ClickHouse，Docker Compose 部署

Claude：我来帮你排查。先确认几个信息：
1. lag 是突然涨的还是逐渐涨的？最近改过什么配置或上过代码吗？
2. 你有 Prometheus 吗？如果没有，运行这个快速检查脚本：
   bash ~/.claude/skills/streaming-debug/scripts/quick_check.sh

你：逐渐涨的，昨天上线了新版本。没有 Prometheus

Claude：运行 quick_check.sh 后把输出贴给我。
同时，新版本改了什么？特别是消费逻辑、Redis 操作、ClickHouse 写入部分。

...（自动匹配故障模式 → 输出诊断报告 → 给修复命令+验证命令 → 确认修复生效）
```

---

## 12 个故障模式一览

| # | 模式名称 | 症状 | 根因一句话 |
|---|---------|------|-----------|
| 1 | Kafka Consumer Lag 持续增长 | LAG 数字越来越大，处理延迟越来越高 | 消费速度 < 写入速度，常见于单线程同步消费 |
| 2 | Redis 内存打满导致 OOM | 写操作全部报 OOM 错误 | maxmemory 未设或淘汰策略为 noeviction |
| 3 | ClickHouse Merge 压力过大 | 查询变慢，active parts > 300 | 小批量高频写入，parts 堆积超过 merge 速率 |
| 4 | 磁盘空间不足 | `No space left on device` | Kafka retention 未设 + ClickHouse 无 TTL + Docker 残留 |
| 5 | TCP 连接数耗尽 / CLOSE-WAIT 堆积 | `Too many open files` | 连接对象未释放，资源泄漏 |
| 6 | Kafka DNS 解析失败 | `Failed to resolve`，容器间连不通 | advertised.listeners 配了 localhost，容器内解析不到 |
| 7 | 应用内存泄漏 | RSS 持续增长，被 OOM killer 杀掉 | 无界队列/缓冲区、连接泄漏、缓存无淘汰 |
| 8 | Kafka Broker 不可用 | `All broker connections are down` | broker 进程崩溃、磁盘满、ZooKeeper 失联 |
| 9 | Kafka Producer 虚假成功 | metrics 显示发送正常，但下游收不到消息 | `rd_kafka_produce()` 返回 0 只是入队，未注册 delivery report callback |
| 10 | event_id 碰撞导致高 Reject | reject 率异常升高，但被拒事件本身合法 | 时间戳+计数器的 ID 生成策略在高并发下碰撞 |
| 11 | Prometheus Metrics 端点无响应 | curl metrics 端口超时，但进程还在 | 死锁：metrics 线程被业务线程持有的锁阻塞 |
| 12 | 配置缺失导致启动崩溃 | 容器启动后立即 Exited(1) | 环境变量（HMAC_KEY、KAFKA_BOOTSTRAP 等）未配置 |

---

## 一键搭监控

没有 Prometheus？一条命令搞定：

```bash
# 复制监控配置到你的项目
cp ~/.claude/skills/streaming-debug/assets/docker-compose-monitoring.yml ./docker-compose-monitoring.yml
cp ~/.claude/skills/streaming-debug/assets/prometheus.yml ./prometheus.yml
mkdir -p grafana/provisioning grafana/dashboards
cp ~/.claude/skills/streaming-debug/assets/grafana/provisioning/datasources.yml ./grafana/provisioning/
cp ~/.claude/skills/streaming-debug/assets/grafana/provisioning/dashboards.yml ./grafana/provisioning/
cp ~/.claude/skills/streaming-debug/assets/grafana/dashboards/streaming-overview.json ./grafana/dashboards/

# 启动
docker compose -f docker-compose-monitoring.yml up -d

# 等 30 秒后访问
# Prometheus: http://localhost:9090
# Grafana:    http://localhost:3000 (admin/admin)
```

Grafana 预置了 streaming-overview dashboard，开箱即用：consumer lag 趋势、Redis 内存、ClickHouse parts 数、系统资源一目了然。

---

## 诊断原则

1. **先查最可能的原因**：80% 的问题在 20% 的模式里
2. **每个猜测给置信度**：高 / 中 / 低，不模棱两可
3. **验证后才给修复建议**：不猜完就修
4. **承认不知道**：匹配不到已知模式时说"这是新问题"
5. **给数据不给感觉**：用具体数字，不说"可能内存不够"

---

## Sub-Agent 模式：复杂问题并行排查

当问题涉及多个组件时，可以派出并行 Agent：

```
Agent A（Kafka 专项）→ 输出 kafka_status.md
Agent B（Redis 专项）→ 输出 redis_status.md
Agent C（ClickHouse 专项）→ 输出 clickhouse_status.md

汇总 → 统一诊断报告
```

三个 Agent 同时跑，比你一个人切终端快得多。

---

## 覆盖范围

| 覆盖 | 不覆盖 |
|------|--------|
| Kafka producer/consumer 问题 | Flink/Spark 调优 |
| Redis 内存/连接/性能问题 | 云托管方案选择 |
| ClickHouse 写入/merge/查询问题 | 实现语言选择 |
| Docker 容器/网络问题 | Kubernetes 编排 |
| Prometheus 监控搭建 | 商业 APM 工具 |
| 性能压测方案 | 安全审计 |

---

## 文件结构

```
streaming-debug/
├── SKILL.md                             # Skill 定义（工作流程 + 触发词）
├── references/
│   ├── failure-patterns.md              # 12 个故障模式（核心价值）
│   ├── kafka-diagnosis.md               # Kafka 专项排查手册
│   ├── redis-diagnosis.md               # Redis 专项排查手册
│   ├── clickhouse-diagnosis.md          # ClickHouse 专项排查手册
│   ├── prometheus-queries.md            # PromQL 查询模板
│   └── known-good-configs.md            # 推荐配置参考
├── scripts/
│   ├── quick_check.sh                   # 无监控环境快速检查
│   └── collect_metrics.sh               # Prometheus 指标采集
├── assets/
│   ├── docker-compose-monitoring.yml    # 监控栈 docker-compose
│   ├── prometheus.yml                   # Prometheus 配置
│   └── grafana/
│       ├── provisioning/
│       │   ├── datasources.yml          # 数据源自动配置
│       │   └── dashboards.yml           # Dashboard 自动加载
│       └── dashboards/
│           └── streaming-overview.json  # 预置 Dashboard
└── examples/
    └── diagnosis-report.md              # 诊断报告模板
```

---

## 贡献指南

欢迎贡献新的故障模式！

### 添加新模式

在 `references/failure-patterns.md` 中添加，格式：

```markdown
## 模式 X：[名称]

**症状**：[用户看到的现象]
**根因**：[技术原因]
**验证命令**：[用户执行的命令]
**修复方案**：[具体步骤]
**适用组件**：[Kafka / Redis / ClickHouse / 应用层]
**真实案例**：[简述真实遇到的经历]
```

**要求：**
- 必须有真实案例（可以匿名化）
- 验证命令必须可直接执行
- 修复方案按优先级排序

### 改进现有内容

- 修复诊断脚本中的 bug
- 补充新的 Prometheus 查询模板
- 改进 Grafana dashboard 面板
- 翻译英文版本

---

## License

MIT
