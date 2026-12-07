# Kafka 监控插件设计文档

| 项 | 内容 |
| --- | --- |
| 文档版本 | v0.4（口径定稿） |
| 日期 | 2026-12-07 |
| 插件目录 | `plugins/kafka-monitor-plugin` |
| 插件标识 | `kafka-monitor-plugin` |
| 页面入口 | `/{JARBOOT_HOME}/fe/kafka-monitor-plugin/index.html` |
| 接口前缀 | `/api/jarboot/plugin-kafka` |
| 原型 | `docs/prototype/index.html`，截图见 `docs/prototype/shots/` |
| 状态 | 已并入真实快照 JSON、MySQL 8.0、消费者组下拉、Admin 快照边界；剩余待确认项见第 16.1 节 |

---

## 1. 背景与目标

### 1.1 业务背景

Kafka 业务程序以高可用方式部署在两台机器上，两台运行同一套程序、使用同一个消费者组。Kafka 会在实例之间自动分配分区，因此：

- 两台机器可能消费不同的 Topic；
- 也可能消费同一个 Topic 的不同分区；
- rebalance 发生后，同一分区的归属会转移，历史分钟数据不能按“当前归属”回溯重算。

业务程序按分钟输出运行统计（JSON），希望在不改业务代码的前提下，由 Jarboot 插件完成采集、入库、聚合和可视化；同时通过 Kafka Admin API 只读查看多套 Kafka 集群的元数据。

### 1.2 设计目标

1. **分钟级监控**：采集每分钟的生产成功数、消费成功数、失败数，计算速率，支持按时间窗口累计。
2. **Topic 下钻**：从概览点击 Topic 进入明细，页面结构与概览一致，只把统计粒度收敛到单个 Topic。
3. **节点视角**：同一套程序的两台机器分别上报，支持“全部节点 / 单节点”切换，能看出 rebalance 后的消费归属。
4. **SFTP 为主**：跨机器采集默认走 SFTP，不要求共享存储；同时保留本机目录、共享挂载和 Jarboot 节点模式。
5. **Kafka Admin 只读**：支持多集群切换，查看 Broker、Topic、分区副本、消费者组、成员分配、Topic 配置，以及分区消费进度和消费延迟趋势。
6. **工程可落地**：配置可持久化、密码脱敏、采集可恢复、查询有索引、异常可观测；只依赖现有 MySQL，不引入 Redis/ES/消息队列。

### 1.3 非目标

- 不做 Topic 创建/删除、分区扩缩、配置修改、Offset 重置、消息查看与重放。Admin 的“写”只发生在插件本地集群配置，不写 Kafka。
- 不做告警通知、值班排班、SLA 报表。本期只提供页面和查询接口。
- 不做多租户隔离。沿用 Jarboot 登录体系，写操作要求管理员角色。
- 不替代 JMX/Prometheus 指标。生产/消费数据来自业务程序输出的统计文件，Admin 数据来自 Kafka Admin API。
- 不在本期实现“节点模式”的远程采集闭环，节点模式先保留入口和配置结构，落地放到 P4 之后的独立迭代（见第 15 节）。

### 1.4 已确认的产品决策

| 编号 | 决策 |
| --- | --- |
| D1 | KPI 取“所选时间窗口累计”，不做固定“今日累计” |
| D2 | 速率曲线只保留单线，可切换生产/消费，不做双线同屏 |
| D3 | 跨机器采集以 SFTP 为主方案，共享挂载/本机/节点为备选 |
| D4 | Topic 名称可点击，进入与概览同构、粒度收敛到 Topic 的明细页 |
| D5 | Topic 明细支持节点（数据源）切换，适配两台机器同组 rebalance |
| D6 | Kafka Admin 为一级 Tab、页内二级 Tab，左侧集群列表切换多集群 |
| D7 | Admin 对 Kafka 只读；集群配置可新增/编辑/删除，删除只删本地配置 |
| D8 | 进入/切集群拉一次集群摘要快照，页面激活期间 60 秒刷新；Topic/Group 列表按 Tab 分页加载，与文件采集独立 |
| D9 | Topic/消费者组列表全部可查看，不出现“10 / 128”式截断 |
| D10 | Topic/Group 明细用右侧抽屉，按需加载单个实体；组详情支持 Topic 筛选 |
| D11 | “Lag 趋势”命名为“消费延迟趋势”，时间范围可选到秒，分区多时默认 Top N + “显示全部分区” |
| D12 | 分区消费进度由后台按频率抓取入库，频率可在采集配置页修改 |
| D13 | Admin 快照只含集群摘要 + Broker 分布 + counts；Topic/Group 列表按 Tab 分页，不把全量列表塞进快照 |
| D14 | Topic 消费情况增加“消费者组”下拉；Lag 必须绑定组查询 |
| D15 | 监控数据按真实快照 JSON 解析（`produceSuccess`/`consumeSuccess`/`produceFail` map）；业务不上报 partitions，页面不展示“负责分区” |
| D16 | Lag 采集模式支持 `PRIMARY_PER_TOPIC` 与 `ALL_ACTIVE`；ALL_ACTIVE 不截断组数，但要做容量提示和二次确认 |
| D17 | 已确认插件数据库只支持 MySQL 8.0，不使用宿主 Derby |
| D18 | 计数语义已确认：`produceSuccess`、`consumeSuccess`、`produceFail` 三张 map 都是**当天累计值**，统一按 `CUMULATIVE` 做差入库 |
| D19 | `ｆｆ.user.active.summary` 已确认是**脱敏占位**；解析器原样保留并告警，不转半角、不合并 |

---

## 2. 现状与约束

### 2.1 Jarboot 插件运行模型

| 项 | 约束 |
| --- | --- |
| 插件类型 | `server` 插件，jar 放入 `${JARBOOT_HOME}/plugins/server/` |
| 加载方式 | 启动参数 `-Dloader.path=components/lib,plugins/server`，与 Server 共用 Spring 容器 |
| 包名 | 必须在 `io.github.majianzheng.jarboot` 前缀下，建议 `...plugin.kafka` |
| 生命周期 | 与 Server 同生共死；初始化监听 `ApplicationReadyEvent`，停止用 `@PreDestroy`/`DisposableBean` |
| 类加载 | 无独立类加载器，插件间类共享；Bean 名、表名、线程名必须带插件前缀 |
| 页面 | jar 内 `page/index.html`，启动时解包到 `${JARBOOT_HOME}/fe/kafka-monitor-plugin/`，控制台 iframe 打开并带 `?theme=dark|light` |
| 接口 | `/api/**` 默认要求 JWT Cookie；统一返回 `ResponseVo{code,msg,success,data}`；异常抛 `JarbootException` |
| 审计 | 写操作加 `@EnableAuditLog("...")` |
| 数据库 | 宿主默认 Derby 数据源；本插件**不使用宿主数据源**，单独连接 MySQL 8.0，默认库名 `jarboot_kafka_monitor`（可配），驱动与连接池由插件自管 |

### 2.2 技术栈约束

- Java 17，Spring Boot 2.7（`javax.*`，不是 `jakarta.*`）。
- 数据库固定 MySQL 8.0（`utf8mb4` + `utf8mb4_bin`），驱动 `mysql-connector-j 8.0.33`；不提供 Derby 模式。
- 前端不引入 Vue/React 构建链，沿用原型的原生 HTML/CSS/JS，放进 `page/` 即可。
- 主题必须复用控制台 `--jb-*` 变量，亮/暗两套都可读。
- 插件依赖 `jarboot-api`、`jarboot-common`、Spring Web 全部 `provided`，不能把宿主类打进插件。

### 2.3 数据现状

- 业务程序输出的是一份**全量快照 JSON**：`date` + `updateTime` + `updateTs` + `produceSuccess`/`consumeSuccess`/`produceFail` 三张 Topic map。
- 样例中没有 `node` 字段，两台机器必须各自配置一个采集目录并绑定不同 `nodeId`；不能靠文件内容区分节点。
- 样例中没有分区、消费者组、Lag 字段，业务程序也不上报 `partitions`；监控页只能做 Topic/节点级统计，分区归属以 Kafka Admin 的实时数据为准。
- 计数语义已确认：样例中的 `2039` 是**当天累计值**；解析器仍保留 `DELTA` 模式用于旧文件/异常目录兼容，生产默认 `CUMULATIVE`。
- Kafka 集群可能是 PLAINTEXT、SASL/SCRAM、SSL、SASL_SSL 的组合；版本以 2.6+ 为主，也存在 3.x。

### 2.4 关键约束清单

| 编号 | 约束 | 设计响应 |
| --- | --- | --- |
| C1 | 插件与 Server 同 JVM，不能长时间阻塞公共线程池 | 采集、Admin 快照使用插件自建的有界线程池，禁止在请求线程里做全量扫描 |
| C2 | 插件数据库固定 MySQL 8.0，需要独立连接与建表权限 | 插件自管 HikariCP + `JdbcTemplate`，不接管宿主的 Derby 数据源；MySQL 不可用时进入降级态，不拖垮 Server |
| C3 | 两台机器同组消费，分区归属会变化，业务不上报分区 | 数据按“上报节点”存储，节点视角只做消费占比，不做分区归属推断；分区归属由 Admin 实时数据提供 |
| C4 | 密码、私钥口令不能明文落盘或回显 | 使用 `AesUtils` 加密存储，接口只返回 `******` |
| C5 | Admin 只读，不能误触 Kafka 变更 | 后端只调用读 API；Controller 的 Kafka 数据接口全部 GET；集群 CRUD 只改本地配置 |
| C6 | 页面要能承载 128+ Topic、24+ 消费者组、数千分区 | API 分页 + 前端渐进加载/虚拟滚动，禁止“前 10 / 128”截断 |
| C7 | Admin 快照不能拖垮集群 | 60 秒 TTL、单飞刷新、批量元数据、失败保留旧快照 |

---

## 3. 总体架构

### 3.1 逻辑架构

```text
┌──────────────────────┐        ┌──────────────────────┐
│ Kafka App · node-1   │        │ Kafka App · node-2   │
│ 周期写 stats.json     │        │ 周期写 stats.json     │
└──────────┬───────────┘        └──────────┬───────────┘
           │ SFTP（主）/ 本机 / 共享挂载     │
           └──────────────┬─────────────────┘
                          ▼
             ┌─────────────────────────┐
             │ SourceScanner           │  5s 扫描，按游标增量读取
             │  ├─ LocalFileSource     │
             │  ├─ SftpFileSource      │
             │  └─ MountFileSource     │
             └────────────┬────────────┘
                          ▼
             ┌─────────────────────────┐
             │ SnapshotParser          │  快照 → N 条 Topic 记录
             │ 累计差/增量 / 时间归一    │
             └────────────┬────────────┘
                          ▼
             ┌─────────────────────────┐
             │ IngestService           │  批量 upsert + 状态 + 游标同事务
             └────────────┬────────────┘
                          ▼
             ┌─────────────────────────┐
             │ MySQL 8.0               │
             │  kafka_topic_minute     │
             │  kafka_counter_state    │
             │  kafka_partition_lag    │
             │  kafka_file_cursor      │
             └────────────┬────────────┘
                          ▼
             ┌─────────────────────────┐
             │ QueryService / REST     │
             └────────────┬────────────┘
                          ▼
             ┌─────────────────────────┐
             │ 插件页面（iframe）       │
             └─────────────────────────┘

Admin 链路（独立）：

页面 ──GET snapshot──▶ AdminSnapshotService ──▶ AdminClientPool ──▶ Kafka Cluster
                                  │
                                  └─ 60s TTL 内存缓存；抽屉按需单 Topic/单 Group 查询
```

### 3.2 模块职责

| 模块 | 职责 | 关键类（建议） |
| --- | --- | --- |
| 插件入口 | 启动初始化、注册调度、关闭资源 | `KafkaMonitorPlugin` |
| 配置 | 读写 `config.json`、加密/脱敏、校验 | `PluginConfigStore`、`ConfigCrypto` |
| 采集源 | 枚举文件、读取增量、游标恢复 | `FileSource`、`LocalFileSource`、`SftpFileSource`、`MountFileSource` |
| 解析 | 快照识别、map 展开、累计差/增量、时间归一、坏对象统计 | `SnapshotParser`、`CounterNormalizer`、`TopicSample` |
| 入库 | 批量 upsert、计数状态、事务、保留清理 | `IngestService`、`SampleRepository`、`CounterStateRepository` |
| 查询 | 概览、Topic 明细、分钟明细、节点列表 | `StatsQueryService` |
| Admin | 集群连接池、快照、Topic/组/消费查询 | `KafkaAdminService`、`AdminClientPool` |
| Lag 采集 | 按频率抓取分区位点、Lag、速率 | `LagCollector`、`LagRepository` |
| Web | REST、参数校验、统一响应、审计 | `StatsController`、`ConfigController`、`AdminController` |

### 3.3 线程与调度

| 线程/池 | 数量 | 用途 | 说明 |
| --- | --- | --- | --- |
| `kafka-scan-1` | 1 | 扫描所有启用的采集目录 | 单线程避免同一文件被并发读；按 source 串行 |
| `kafka-ingest-1` | 1 | 解析与批量入库 | 与扫描解耦，队列容量 8，满时扫描跳过本轮并告警 |
| `kafka-lag-1` | 1 | 分区 Lag 采集 | 按配置频率执行，默认 60 秒 |
| `kafka-admin-N` | 2–4 | Admin 快照、抽屉查询 | 有界队列，按 clusterId 单飞 |
| `kafka-clean-1` | 1 | 过期数据清理、小时降采样 | 每日低峰执行，失败下次重试 |

约束：

- 所有线程命名为 `kafka-*`，便于 jstack 定位。
- 插件关闭时 `shutdownNow()` 并等待 5 秒；不关闭宿主公共线程池。
- 请求线程只做查询/触发，不执行 SFTP 全量下载或全量 `describeTopics`。

### 3.4 请求链路

1. 页面加载：`GET /status` + `GET /stats/overview`。
2. 切换节点/时间：`GET /stats/overview?node=&from=&to=`。
3. 点击 Topic：`GET /stats/topics/{topic}?node=&from=&to=`，同时取分钟明细。
4. 配置页：`GET /config`、`GET /directories`、`GET /status`。
5. Admin：`GET /admin/clusters` → `GET /admin/clusters/{id}/snapshot`。
6. Admin 抽屉：`GET /admin/clusters/{id}/topics/{topic}` 或 `/groups/{group}?topic=`。
7. 消费页：`GET /admin/clusters/{id}/consumption/{topic}/partitions` + `/trend`。

---

## 4. 数据契约

### 4.1 文件形态

- 默认 **快照 JSON（`SNAPSHOT_JSON`）**：一个对象就是一次全量快照，内部按 Topic 分成三张 map，不是一行一个 Topic。
- 兼容三种落盘方式：
  - 单文件覆盖：`kafka-stats-2026-11-18.json`，每次更新覆盖同一个文件；
  - 单文件追加：同结构对象一行一个，按 JSONL 追加；
  - JSON 数组：整个文件是一个快照对象数组。
- 目录配置 `format`：`AUTO`（默认，按对象特征识别）/ `SNAPSHOT_JSON` / `JSONL`。旧的“一行一个 Topic”JSONL 继续兼容。
- 单个文件建议不超过 64 MB，128 MB 硬上限；单行/单对象上限 1 MB。
- gzip 作为 P1 可选项，默认关闭；首版只走纯文本路径。
- 文件名不参与业务计算，只用于排序和排错；时间以对象里的 `updateTs` 为准。

### 4.2 快照格式 v1

用户提供的真实样例（脱敏）：

```json
{
  "date": "2026-11-18",
  "updateTime": "2026-11-18 09:20:36",
  "updateTs": 1794964836688,
  "consumeSuccess": {
    "yyy.user.active.summary": 2039,
    "ｆｆ.user.active.summary": 2039
  },
  "produceSuccess": {
    "yyy.user.active.summary": 2039,
    "ｆｆ.user.active.summary": 2039
  },
  "produceFail": {}
}
```

一个对象展开为“Topic 数”条分钟记录；上例展开为 2 条。`produceFail` 与两张成功 map 完全同语义：都是当天累计；为空表示所有 Topic 的失败数为 0，不代表没有 Topic。

样例中的 `2039` 已确认是**当天累计值**；`ｆｆ.user.active.summary` 已确认是**脱敏占位**，不是真实 Kafka Topic 名。

### 4.3 字段说明

| 字段 | 必填 | 类型 | 说明 |
| --- | --- | --- | --- |
| `date` | 否 | string | 统计日期 `yyyy-MM-dd`，用于累计计数按天重置；缺失时用 `updateTs` 的本地日期 |
| `updateTime` | 否 | string | 快照时间 `yyyy-MM-dd HH:mm:ss`，无时区，按 `Asia/Shanghai` 解释 |
| `updateTs` | 是（优先） | number | 快照时间 epoch 毫秒；与 `updateTime` 冲突时以它为准，并记录一条不一致告警 |
| `produceSuccess` | 是 | object<string, number> | Topic → 生产成功数；缺失或空对象表示本快照没有生产数据 |
| `consumeSuccess` | 是 | object<string, number> | Topic → 消费成功数；缺失或空对象表示本快照没有消费数据 |
| `produceFail` | 否 | object<string, number> | Topic → 当天累计生产失败数；与成功 map 同格式、同累计语义，空对象表示全部为 0 |
| `node` / `nodeId` | 否 | string | 样例中没有；默认取采集目录配置的 `nodeId`，目录未配置则拒绝该文件 |

Topic 键规则：

- 原样保留，**不做全角转半角、不去空格、不转小写**；`ｆｆ.user.active.summary` 与 `yyy.user.active.summary` 是两个不同键。
- 长度上限 249 字符；含控制字符、空字符串的键丢弃并计数。
- 样例里的全角键已确认是**脱敏占位**；解析器仍原样保留并记录 `INVALID_TOPIC_KEY` 告警，**不做全角转半角、不合并**。生产数据必须替换为合法 ASCII Topic，否则监控页能看到、Admin 页永远匹配不到。

### 4.4 计数语义：当天累计（已确认）

样例同时带 `date` 和 `updateTime`，计数已确认是**当天累计值**，不是“这一分钟新增”。因此目录配置增加：

| `counterMode` | 语义 | 处理 |
| --- | --- | --- |
| `CUMULATIVE`（生产默认，三张 map 统一） | map 里的值是当天 00:00 起的累计值 | 与前一次快照做差，得到区间增量；首次快照只建基线，不写曲线 |
| `DELTA` | map 里的值是上次快照以来的增量 | 直接按 `updateTs` 落到分钟 |

`CUMULATIVE` 的规则：

1. 以 `(nodeId, topic, date)` 为状态键，保存 `lastUpdateTs`、`lastProduced`、`lastConsumed`、`lastFailed`。
2. 当前值 ≥ 上次值：`delta = current - last`；当前值 < 上次值：视为计数器重置，`delta = current`。
3. `date` 变化：视为新一天，`delta = current`；但如果当前快照是当天第一份，仍建议只建基线，避免把 00:00 到 09:00 的累计值塞进 09:00 这一分钟。
4. `updateTs ≤ lastUpdateTs`：重复或乱序快照，跳过并计数。
5. 首次见到某个 `(nodeId, topic, date)`：只写状态，不写分钟行；从下一份快照开始产生增量。插件重启后状态仍在，不会重复计算。
6. `counterMode=DELTA` 时不需要基线，直接把值当增量；适合业务程序已经按分钟/区间汇总的场景。
7. `produceFail` 与两张成功 map 完全同逻辑：当天累计，按同样的 `(nodeId, topic, date)` 做差；缺失 Topic 视为累计 0，不做“稀疏区间值”特殊处理。
8. 插件停机跨多个采集周期时，恢复后的第一份快照差值会集中落在恢复那一分钟，曲线会出现尖峰；要彻底避免，需要业务侧保留多份历史快照供补采，或接受“恢复分钟一次性补量”。

> `2039` 已确认为当天累计，三张 map 统一走 `CUMULATIVE`；`DELTA` 仅作为旧文件/异常目录的兼容模式保留。

### 4.5 展开、聚合与幂等

- 一次快照展开为 N 条 `(node, topic, minute)` 记录；Topic 集合取 `produceSuccess`、`consumeSuccess`、`produceFail` 三张 map 的并集。
- `minute = floor(updateTs 到 Asia/Shanghai 的分钟)`；`intervalSec` 对快照固定 60，对旧 JSONL 取记录里的值或默认 60。
- 同一分钟收到多份快照：增量累加到该分钟行；同一份 `updateTs` 重复到达：由 `kafka_counter_state` 拦掉，不重复累加。
- 概览“全部节点”= 各节点求和；单节点 = 只取该节点。
- 业务程序不上报分区归属，监控页不做 `(topic, partition, minute)` 去重；HA rebalance 重叠窗口内，两台机器的合计可能短暂偏大，这是已知口径限制，Admin 的分区 Lag 不受影响。
- 内部 Topic（`__consumer_offsets` 等）默认不进入监控页；Admin 可通过“显示内部 Topic”开关查看。

### 4.6 兼容与解析策略

1. `AUTO` 识别：对象含 `produceSuccess`/`consumeSuccess` 任一 map → 快照；含 `topic` + `produced`/`consumed` → 旧 JSONL。
2. 逐行或逐对象读取，单行/单对象上限 1 MB；超长跳过并计数。
3. JSON 解析失败：记录 `sourceId`、文件名、行号、异常摘要（截断 200 字），继续下一条。
4. 缺少 `updateTs` 且 `updateTime` 无法解析：丢弃并计数；同一文件连续 50 条失败时，本轮停止解析该文件，保留游标。
5. `updateTs` 比当前时间超前 10 分钟以上：丢弃并告警。
6. 单次快照 Topic 数超过 10,000：拒绝该对象并告警，防止异常文件打爆内存。
7. 旧 JSONL 字段别名（`minute`/`ts`、`produced`/`produceCount`、`consumed`/`consumeCount`、`failed`/`failCount`）继续保留，新增别名必须补单测。
8. 文件被原地覆盖或截断：游标归零重读，靠 `updateTs` 状态去重，不靠文件 offset 保证幂等。

### 4.7 对业务程序的输出建议

- 保留 `date`、`updateTime`、`updateTs`；三者不一致时插件以 `updateTs` 为准，但业务侧最好保持一致。
- 每份快照写全当前所有 Topic 的累计值；缺失 Topic 视为 0，不要只写有变化的 Topic，否则差值会漏。
- 写入采用“临时文件 + rename”，避免插件读到半个 JSON。
- 两台机器各自输出文件，并为每台机器单独配置一个采集目录、绑定不同 `nodeId`；样例没有 `node` 字段，不能靠文件内容区分机器。
- 不需要输出 `partitions`；监控页不再展示“负责分区”，节点视角只展示消费占比和消费条数。

---

## 5. 采集设计

### 5.1 采集方式

| 方式 | 优先级 | 适用场景 | 实现 |
| --- | --- | --- | --- |
| SFTP 拉取 | 默认/主方案 | 跨机器、跨机房，不要求共享存储 | JSch，按文件游标增量读取 |
| 本机目录 | 备用 | 插件与业务程序同机 | `RandomAccessFile` 按 offset 读取 |
| 共享挂载 | 备用 | 同机房，已有 NFS/SMB | 按本地目录读取，逻辑同本机 |
| Jarboot 节点 | P4 之后 | 目标机已部署 Server 与本插件 | 通过 Jarboot 集群接口拉取/上报，首版只保留配置与置灰入口 |

选择原则：**能 SFTP 就 SFTP**。共享挂载依赖运维挂载和权限，跨机房延迟不可控；节点模式依赖对端插件版本，首版不作为主路径。

### 5.2 SFTP 主方案

连接参数：

| 参数 | 说明 |
| --- | --- |
| `host` / `port` | 默认 22 |
| `username` | 登录用户 |
| `authType` | `PASSWORD` / `PRIVATE_KEY` |
| `password` | 密码，AES 加密存储 |
| `privateKeyPath` | 私钥路径（服务器本地路径） |
| `privateKeyPassphrase` | 私钥口令，AES 加密存储 |
| `remoteDir` | 远程目录，绝对路径 |
| `glob` | 默认 `*.json`，支持 `*.jsonl`、`*.json.gz` |
| `recursive` | 是否递归，默认 false，最大深度 3 |
| `hostKeyCheck` | `STRICT`（默认）/ `ACCEPT_NEW` / `OFF` |
| `knownHostsPath` | 严格模式下的 known_hosts 文件 |

实现要点：

- 每次扫描建立一次 `Session`，扫描结束后关闭；不在请求线程里建连。
- 连接超时 10 秒，读取超时 60 秒；连续失败按 30s → 60s → 120s → 300s 退避。
- `STRICT` 模式必须能验证 host key；`ACCEPT_NEW` 首次连接记录指纹并在页面展示，管理员确认后转为 `STRICT`；`OFF` 仅用于内网自签名环境，页面显示红色风险提示。
- 远程文件按 `mtime` 升序处理；同 `mtime` 按路径排序，保证游标稳定。
- 使用 `ChannelSftp.get(path, out, monitor, ChannelSftp.RESUME, skip)` 从游标位置续读；下载到本地 spool 后解析，spool 目录 `${JARBOOT_HOME}/data/kafka-monitor/spool/{sourceId}/`。
- 解析完成后删除 spool 文件；失败保留 24 小时便于排查。
- 递归扫描不跟随符号链接，避免环。

### 5.3 目录配置模型

```json
{
  "id": "src-7f3c",
  "name": "生产集群 A · node-1",
  "type": "SFTP",
  "enabled": true,
  "nodeId": "node-1",
  "host": "10.20.8.31",
  "port": 22,
  "username": "kafka",
  "authType": "PRIVATE_KEY",
  "password": "",
  "privateKeyPath": "/home/jarboot/.ssh/id_ed25519",
  "privateKeyPassphrase": "",
  "remoteDir": "/opt/kafka/stats",
  "glob": "*.json",
  "recursive": false,
  "format": "AUTO",
  "counterMode": "CUMULATIVE",
  "charset": "UTF-8",
  "scanIntervalSec": 5,
  "hostKeyCheck": "STRICT",
  "hostKeyFingerprint": "SHA256:...",
  "knownHostsPath": "/home/jarboot/.ssh/known_hosts"
}
```

约束：

- `name` 唯一；`nodeId` 在同一监控域内唯一且必填（样例没有 node 字段，只能靠目录绑定；建议用主机名/实例名）。
- `format=AUTO` 自动识别快照/旧 JSONL；`counterMode=CUMULATIVE` 对 `produceSuccess`、`consumeSuccess`、`produceFail` 三张 map 统一按当天累计做差，`DELTA` 按区间增量直接入库。
- `authType=PASSWORD` 使用 `password`；`authType=PRIVATE_KEY` 使用 `privateKeyPath`，可选 `privateKeyPassphrase`；两类口令都 AES 加密保存。
- `scanIntervalSec` 3–300，默认继承全局 5 秒；单目录可覆盖。
- 保存前必须通过“测试连接”：能登录、能列目录、能读取最新文件前 3 行并解析出至少 1 条合法记录。
- 密码/口令不回显；编辑时留空表示不修改。

### 5.4 扫描与游标

游标表按 `(sourceId, pathHash)` 记录，`pathHash = SHA-256(filePath)`：

- `byteOffset`：JSONL 已成功入库的字节位置；快照 JSON 成功解析后置为 `fileSize`；
- `fileSize` / `fileMtime`：用于检测截断和轮转；
- `fingerprint`：文件前 4 KB 的 SHA-256，用于识别“同名文件被覆盖”；
- `status`：`ACTIVE` / `DONE` / `ERROR`；
- `lastError`、`updatedAt`。

单轮扫描伪代码：

```text
for source in enabledSources:
    files = list(source).filter(glob).sortBy(mtime, path)
    for file in files:
        cursor = loadCursor(source.id, hash(file.path))
        if file.size < cursor.offset or fingerprintChanged(file, cursor):
            cursor.offset = 0            // 截断或覆盖，从头读
        if file.size == cursor.offset and not fingerprintChanged(file, cursor):
            continue
        if source.format == SNAPSHOT_JSON:
            objects = parseWholeFile(file)    // 一个对象或对象数组
            for obj in objects: ingest(obj)
            cursor.offset = file.size
        else:
            batch = []
            for line in readLinesFrom(file, cursor.offset):
                obj = parse(line)
                if valid: batch.add(obj)
                if batch.size >= 500: flush(batch)
            flush(batch)
```

细节：

- 快照文件可能被**原地覆盖**：大小不变但内容变了，必须靠 `fingerprint` 发现；发现后从头解析，靠 `updateTs` 状态去重，不靠 offset 保证幂等。
- 快照文件也可能是“一行一个对象”的追加文件：按 JSONL 逻辑增量读，只消费完整行。
- 入库事务包含 `batch upsert + counter_state update + cursor update`；任一失败整体回滚，游标不前进。
- 文件读取完成后 `status=DONE`；后续文件继续追加时，`size > offset` 会重新变为 `ACTIVE`。
- 同一文件不会被两个线程同时读取：`sourceId + pathHash` 在扫描线程内串行。
- 文件删除后游标保留 7 天，便于文件短暂不可见后恢复。

### 5.5 幂等与事务

- `kafka_topic_minute` 主键 `(node_id, topic, stat_minute)`；快照增量用 `INSERT ... ON DUPLICATE KEY UPDATE produced = produced + VALUES(produced), ...`，同一分钟多份快照累加。
- `kafka_counter_state` 主键 `(node_id, topic, stat_date)`；读状态、算差值、写分钟行、更新状态必须在同一事务里，防止并发/重试重复累加。
- 同一 `updateTs` 的快照只处理一次：`updateTs <= last_update_ts` 直接跳过；这是比文件 offset 更可靠的幂等键。
- 旧 JSONL 逐 Topic 记录按主键覆盖写（`produced=VALUES(produced)`），不累加；同一批次内如有多行同键，先聚合再写。
- 游标、计数状态、业务数据同库同事务，避免“数据入了、状态没动”导致重复，或“状态动了、数据没入”导致丢失。

### 5.6 失败与退避

| 场景 | 行为 | 页面表现 |
| --- | --- | --- |
| SFTP 连接失败 | 指数退避，保留游标；连续 5 次失败置 `ERROR` | 目录卡片“连接失败”，展示最近错误 |
| 认证失败 | 不重试，置 `AUTH_FAILED` | 红色状态，提示检查账号/私钥 |
| 文件被截断 | offset 归零，记录 warn | 目录详情显示“检测到轮转” |
| 坏行 | 跳过并计数 | 状态卡展示“解析失败 N 行” |
| MySQL 写入失败 | 回滚，游标不前进，30 秒后重试；连接池断开时重建 | 采集状态“入库异常” |
| 磁盘空间不足 | 停止采集，保留游标 | 红色横幅，禁止继续写入 |
| 时间未来 | 丢弃该行并告警 | 解析失败计数 +1 |

### 5.7 抓取频率配置

| 配置 | 默认 | 可选 | 作用 |
| --- | --- | --- | --- |
| 文件扫描间隔 | 5 秒 | 3/5/15/30/60 秒 | 发现新文件、追加内容 |
| 分区 Lag 抓取频率 | 1 分钟 | 30 秒 / 1 分钟 / 2 分钟 / 5 分钟 | 写入 `kafka_partition_lag` |
| Lag 采集模式 | 每 Topic 主组 | `PRIMARY_PER_TOPIC` / `ALL_ACTIVE` | 决定抓取哪些消费者组；ALL_ACTIVE 组数不截断 |
| 文件明细保留 | 30 天 | 7/30/90 天 | `kafka_topic_minute` |
| Lag 明细保留 | 7 天 | 3/7/14 天 | `kafka_partition_lag` |
| Lag 小时聚合保留 | 30 天 | 30/90/180 天 | `kafka_partition_lag_hour` |

“抓取频率”在采集配置页的“分区消费进度采集”卡片中修改，保存后立即重建调度，不需要重启 Server。修改动作写审计日志。

---

## 6. 存储设计

### 6.1 配置存储

- 路径：`${JARBOOT_HOME}/conf/kafka-monitor/config.json`。
- 内容：MySQL 连接、全局采集参数、监控目录、Kafka 集群、Lag 采集组策略。
- 写入：临时文件 + `ATOMIC_MOVE`，保留 `config.json.bak`；POSIX 下权限 600。
- 密码字段以 `AES:` 前缀保存 `AesUtils.encrypt` 结果；接口返回 `******`。

MySQL 配置块：

```json
{
  "database": {
    "host": "127.0.0.1",
    "port": 3306,
    "name": "jarboot_kafka_monitor",
    "username": "kafka_monitor",
    "password": "AES:...",
    "params": "useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true"
  }
}
```

- 库必须由 DBA 预先创建：`CREATE DATABASE jarboot_kafka_monitor DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;`
- 插件只建表/索引，不建库；连接串由上述字段拼装，禁止把明文密码写进 URL 日志。
- 连接池：HikariCP（宿主 Spring Boot JDBC/JPA 已带，插件以 `provided` 依赖使用），`maximumPoolSize=8`、`minimumIdle=1`、`connectionTimeout=10000`、`idleTimeout=600000`、`maxLifetime=1800000`。
- 插件自建 `kafkaMonitorDataSource` / `kafkaMonitorJdbcTemplate`，**不加 `@Primary`**，不覆盖宿主的 Derby 数据源。
- 启动时连不上 MySQL：插件进入 `DB_DOWN` 降级态，页面显示连接错误和重试按钮；后台每 30 秒重试，不阻断 Jarboot 启动。
- 顶层 `schemaVersion` 从 1 开始，旧文件缺省按 1 处理，读取后按版本迁移再写回；未知字段保留。

> 注意：`AesUtils` 的密钥与当前机器绑定。把 `config.json` 拷到另一台机器后，密码需要重新输入；备份/迁移文档必须写明。

### 6.2 数据库表

MySQL 8.0 / InnoDB，统一 `utf8mb4` + `utf8mb4_bin`。Topic、Group、节点 ID 都区分大小写，不能用 `utf8mb4_general_ci`，否则 `Foo` 和 `foo` 会在主键里冲突。所有时间字段用 `BIGINT` 存 epoch 毫秒，避免 `DATETIME` 时区歧义；只有累计状态的 `stat_date` 用 `CHAR(10)` 存 `yyyy-MM-dd`。

#### 6.2.1 `kafka_topic_minute`

```sql
CREATE TABLE IF NOT EXISTS kafka_topic_minute (
    node_id       VARCHAR(64)  NOT NULL,
    topic         VARCHAR(249) NOT NULL,
    stat_minute   BIGINT       NOT NULL,
    produced      BIGINT       NOT NULL DEFAULT 0,
    consumed      BIGINT       NOT NULL DEFAULT 0,
    failed        BIGINT       NOT NULL DEFAULT 0,
    interval_sec  INT          NOT NULL DEFAULT 60,
    updated_at    BIGINT       NOT NULL,
    PRIMARY KEY (node_id, topic, stat_minute),
    KEY idx_ktm_minute (stat_minute),
    KEY idx_ktm_topic_minute (topic, stat_minute),
    KEY idx_ktm_node_minute (node_id, stat_minute)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

不再有 `lag`、`partitions` 列：业务程序不上报分区和 consumer lag，监控页的“消费延迟”由 `produced - consumed` 计算，Admin Lag 单独存 `kafka_partition_lag`。

#### 6.2.2 `kafka_counter_state`

```sql
CREATE TABLE IF NOT EXISTS kafka_counter_state (
    node_id         VARCHAR(64)  NOT NULL,
    topic           VARCHAR(249) NOT NULL,
    stat_date       CHAR(10)     NOT NULL,
    last_update_ts  BIGINT       NOT NULL,
    last_produced   BIGINT       NOT NULL DEFAULT 0,
    last_consumed   BIGINT       NOT NULL DEFAULT 0,
    last_failed     BIGINT       NOT NULL DEFAULT 0,
    updated_at      BIGINT       NOT NULL,
    PRIMARY KEY (node_id, topic, stat_date),
    KEY idx_kcs_date (stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

`CUMULATIVE` 模式的基线/去重表。首次快照只写这里，不写分钟表；后续快照用当前值减 `last_*` 得到增量。清理时删除 7 天前的 `stat_date`。

#### 6.2.3 `kafka_file_cursor`

```sql
CREATE TABLE IF NOT EXISTS kafka_file_cursor (
    source_id    VARCHAR(64)   NOT NULL,
    path_hash    CHAR(64)      NOT NULL,
    file_path    VARCHAR(1024) NOT NULL,
    byte_offset  BIGINT        NOT NULL DEFAULT 0,
    file_size    BIGINT        NOT NULL DEFAULT 0,
    file_mtime   BIGINT        NOT NULL DEFAULT 0,
    fingerprint  VARCHAR(64),
    status       VARCHAR(16)   NOT NULL,
    last_error   VARCHAR(512),
    updated_at   BIGINT        NOT NULL,
    PRIMARY KEY (source_id, path_hash),
    KEY idx_kfc_path (source_id, file_path(255))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

`file_path` 可能是 1024 字符，utf8mb4 下直接做联合主键会超过 MySQL 3072 字节索引上限；因此用 `path_hash = SHA-256(filePath)` 做唯一键，`file_path` 只做前缀索引用于排查。

#### 6.2.4 `kafka_partition_lag`

```sql
CREATE TABLE IF NOT EXISTS kafka_partition_lag (
    cluster_id       VARCHAR(64)  NOT NULL,
    group_id         VARCHAR(255) NOT NULL,
    topic            VARCHAR(249) NOT NULL,
    partition_no     INT          NOT NULL,
    collect_time     BIGINT       NOT NULL,
    log_end_offset   BIGINT       NOT NULL,
    committed_offset BIGINT,
    lag              BIGINT       NOT NULL,
    collected_at     BIGINT       NOT NULL,
    PRIMARY KEY (cluster_id, group_id, topic, partition_no, collect_time),
    KEY idx_kpl_topic_time (cluster_id, topic, collect_time),
    KEY idx_kpl_group_time (cluster_id, group_id, collect_time),
    KEY idx_kpl_time (collect_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

`committed_offset` 允许 NULL：没有提交位点时 `lag = log_end_offset`，页面标记“无提交位点”。

#### 6.2.5 `kafka_partition_lag_hour`

```sql
CREATE TABLE IF NOT EXISTS kafka_partition_lag_hour (
    cluster_id   VARCHAR(64)  NOT NULL,
    group_id     VARCHAR(255) NOT NULL,
    topic        VARCHAR(249) NOT NULL,
    partition_no INT          NOT NULL,
    hour_time    BIGINT       NOT NULL,
    avg_lag      BIGINT       NOT NULL,
    max_lag      BIGINT       NOT NULL,
    sample_count INT          NOT NULL,
    PRIMARY KEY (cluster_id, group_id, topic, partition_no, hour_time),
    KEY idx_kplh_time (hour_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

#### 6.2.6 `kafka_collect_run`

```sql
CREATE TABLE IF NOT EXISTS kafka_collect_run (
    run_id       BIGINT       NOT NULL AUTO_INCREMENT,
    source_id    VARCHAR(64),
    started_at   BIGINT       NOT NULL,
    finished_at  BIGINT,
    files        INT,
    lines        BIGINT,
    inserted     BIGINT,
    failed       BIGINT,
    error        VARCHAR(512),
    PRIMARY KEY (run_id),
    KEY idx_kcr_started (started_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

#### 6.2.7 `kafka_schema_version`

```sql
CREATE TABLE IF NOT EXISTS kafka_schema_version (
    version INT NOT NULL,
    PRIMARY KEY (version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

INSERT IGNORE INTO kafka_schema_version (version) VALUES (1);
```

启动时 `SELECT MAX(version)`，按 `1,2,3...` 顺序执行迁移；MySQL DDL 是隐式提交，不能把多条 DDL 包在一个事务里，必须“执行一条、记一条版本”。新增列前查 `information_schema.columns`，因为 MySQL 8.0 不支持 `ADD COLUMN IF NOT EXISTS`。

### 6.3 容量估算

以 `prod-east` 为例：128 Topic、1,536 分区、24 消费者组、2 个上报节点。

| 表 | 行数公式 | 估算 |
| --- | --- | --- |
| `kafka_topic_minute` | Topic 数 × 节点数 × 1440 | 128 × 2 × 1440 ≈ 36.9 万行/天；30 天约 1,107 万行，约 1.7 GB |
| `kafka_counter_state` | Topic 数 × 节点数 × 1 | 256 行/天，可忽略 |
| `kafka_partition_lag`（单组） | 分区数 × 1440 | 1,536 × 1440 ≈ 221 万行/天；7 天约 1,550 万行，约 1.6 GB |
| `kafka_partition_lag`（8 组） | × 8 | 约 1,770 万行/天；7 天约 1.24 亿行，约 13 GB |
| `kafka_partition_lag`（24 组，ALL_ACTIVE 极端值） | × 24 | 约 5,300 万行/天；7 天约 3.7 亿行，约 38 GB，不建议按 1 分钟采集 |
| `kafka_partition_lag_hour` | 分区数 × 24 | 约 3.7 万行/天；30 天约 111 万行，约 120 MB |
| `kafka_file_cursor` | 文件数 | 每目录数千行，可忽略 |

结论：

- 默认 **一个 Topic 只采集一个主消费者组**，把 Lag 行数控制在“分区数 × 1440”。
- 抓取频率改成 30 秒时行数约 ×2，改成 2 分钟时约 ÷2；容量评估按实际频率折算，不能只看默认值。
- `ALL_ACTIVE` 允许开启，但开启前必须先算“组数 × 分区数 × 每日采样次数”：超过 8 个活跃组时，页面默认把频率降到 5 分钟并要求管理员确认；不静默截断组数，也不偷偷降频。
- MySQL 单库建议总数据量控制在 50 GB 内；接近上限时优先缩短 Lag 保留天数或改 5 分钟采集，不删 Topic 分钟明细。

### 6.4 保留与归档

- 每天 03:10 执行清理：
  - `kafka_topic_minute` 删除早于 `topicRetentionDays` 的数据；
  - `kafka_partition_lag` 删除早于 `lagRetentionDays` 的数据；
  - `kafka_counter_state` 删除 `stat_date` 早于 7 天的行；
  - `kafka_collect_run` 保留 30 天。
- 每小时第 5 分钟把上一小时的 Lag 聚合写入 `kafka_partition_lag_hour`；小时表只做长期趋势，明细仍按 7 天保留，不提前删除。
- 清理用 MySQL 分批：`DELETE FROM t WHERE 条件 LIMIT 5000`，循环到影响行数为 0；每批独立提交，避免长事务锁表。
- 清理失败不阻塞采集，记录状态，下次重试。

### 6.5 升级与迁移

- 插件启动时检查 `kafka_schema_version`；空库先建表再写入版本 1。
- 后续加字段：新增列允许 NULL，旧数据读取时补默认值；不做破坏性改名。
- 配置 `schemaVersion` 字段用于 JSON 迁移；未知字段保留，避免回滚丢配置。
- 插件卸载不自动删表，避免误删历史；提供“清理插件数据”运维脚本说明。

---

## 7. 指标口径

### 7.1 时间与窗口

- 所有查询使用左闭右开 `[from, to)`，参数为 epoch 毫秒。
- 页面默认时区 `Asia/Shanghai`；时间选择器显示本地时间，提交时转毫秒。
- 概览预设：近 1 小时、近 6 小时、今日（00:00 至当前）。
- Topic 明细与概览共享同一个 `from/to`；从概览下钻时带入，返回时保留。
- 时间窗口内的“累计”指对该窗口内所有分钟求和，不是取最后一分钟，也不是对速率求平均。

### 7.2 生产/消费

| 指标 | 口径 |
| --- | --- |
| 生产成功 | `SUM(produced)`，窗口内 |
| 消费成功 | `SUM(consumed)`，窗口内 |
| 失败 | `SUM(failed)`，窗口内 |
| 消费差额 | `生产成功 - 消费成功`。这是窗口内的吞吐差额，**不是 Kafka consumer lag** |
| 消费延迟（窗口） | 同“消费差额”；页面文案标注“窗口生产-消费”，避免与 Admin Lag 混淆 |

### 7.3 KPI

概览 4 张卡：

1. 生产成功（窗口）——累计值 + 较上一窗口百分比；今日窗口显示“00:00 起累计”。
2. 消费成功（窗口）——累计值 + 落后生产条数（或单节点消费占比）。
3. 当前生产速率——最后一分钟 `produced / intervalSec`，副文案给均值、峰值。
4. 采集状态——正常/延迟/异常，展示监听目录数、最新入库时间。

Topic 明细 4 张卡：

1. 该 Topic 生产成功（窗口）。
2. 该 Topic 消费成功（窗口）。
3. 当前生产速率。
4. 全部节点：窗口消费差额 + 失败数；单节点：消费占比 + 消费条数。业务不上报分区，不显示“负责分区”。

### 7.4 速率

- 分钟速率 = 该分钟条数 ÷ `intervalSec`（默认 60）。
- 窗口平均速率 = 窗口累计 ÷ 窗口秒数。
- 当前速率 = 窗口内最后一个有数据分钟的速率；无数据时为 0，不沿用上一窗口。
- 曲线只画一条：生产速率或消费速率，通过分段按钮切换；不做双线同屏。
- 纵轴单位固定“条/秒”，前端按最大值取整刻度。

### 7.5 节点视角

- `node=all`：按分钟汇总所有节点；Topic 表按 Topic 汇总。
- `node=<id>`：只取该节点；Topic 表只显示该节点有数据的 Topic。
- 节点下拉的数据来源：配置中的 `nodeId` + 数据库中窗口内有数据的 `node_id` 并集。
- 节点显示名：`nodeId` + 主机地址（来自目录配置）；没有地址时只显示 `nodeId`。
- rebalance 说明：节点视角展示的是“该分钟由谁上报”，不是“该分区当前归谁”。当前归属以 Admin 实时分区 leader/消费者组分配为准。

### 7.6 Admin Lag

| 指标 | 口径 |
| --- | --- |
| Log End Offset | `ListOffsets` 取分区最新 offset |
| Committed Offset | 指定消费者组在该分区的已提交 offset |
| Lag | `max(0, logEnd - committed)`；没有提交位点时 Lag = `logEnd`，并标记“无提交位点” |
| 总 Lag | 该 Topic 在所选组下所有分区 Lag 之和 |
| 最大分区 Lag | 所有分区 Lag 的最大值及分区号 |
| 消费速率 | `Δcommitted / Δt`，取最近两个采集点；不足两个点显示 `—` |
| 分区状态 | `lag > 5000` 标“落后”，否则“正常”；阈值可配置 |

**Topic 消费情况必须绑定消费者组。** 同一个 Topic 可能被多个组消费，Lag 不同。设计上：

- 页面在 Topic 下拉旁增加“消费者组”下拉（已确认）；
- 默认选“该 Topic 的主组”（见 8.6）；
- 切换组时，趋势和分区进度都按新组查询；
- 若该组没有历史采集，显示“未纳入 Lag 采集”，提供“加入采集”入口（管理员）。

### 7.7 趋势与 Top N

- 时间范围：起止时间可选，支持 `00:00:00`–`23:59:59` 秒级；默认 `00:00:00` 至当前时刻。
- 采样点：按时间跨度自动降密：
  - ≤ 2 小时：1 分钟；
  - 2–6 小时：2 分钟；
  - 6–24 小时：5 分钟；
  - > 24 小时：15 分钟，且单序列最多 2,000 点。
- 多分区同时展示时，总点数上限 2 万；超出按“阶段步长 × 序列数”继续降密，优先保留窗口末端点，避免 48 条曲线把浏览器画卡。
- 分区很多时默认只画 **Lag 最高的前 8 个分区**；排序依据是所选窗口最后一个采集点的 Lag，若该点缺失则取窗口内最大值。
- 提供“显示全部分区”开关；开启后画全部曲线，图例前 8 条 + `+N`。
- 分区数 ≤ 8 时开关置灰并默认全画，避免“开了也没变化”的误解。
- 单分区模式只画一条曲线，带面积填充和末端数值；多分区模式不填充面积，避免遮挡。
- 分区颜色按固定调色板 + 黄金角 HSL 生成，48 个分区也不会只循环 12 种颜色；颜色在同一 Topic 内稳定，切换时间范围不变。

### 7.8 空值与异常

- 窗口内无数据：KPI 显示 `0`，曲线显示空态“该时间范围没有采集数据”，不显示上一窗口数据冒充。
- 部分分钟缺失：曲线断开处不做插值；表格该分钟不出现，避免伪造。
- 采集延迟：最新数据超过 3 分钟，页面顶部显示“数据延迟 N 分钟”黄色提示；超过 15 分钟红色。
- Admin 集群不可达：保留上次快照，标记 `stale=true`，页面显示“快照时间 + 连接错误”，不把列表清空。

---

## 8. Admin 设计

### 8.1 只读边界

- 后端只调用以下读 API：`describeCluster`、`describeTopics`、`describeConfigs`、`listTopics`、`listConsumerGroups`、`describeConsumerGroups`、`listConsumerGroupOffsets`、`listOffsets`、`describeLogDirs`。
- 不调用：`createTopics`、`deleteTopics`、`createPartitions`、`alterConfigs`、`incrementalAlterConfigs`、`deleteGroups`、`resetConsumerGroupOffsets`。
- 页面明确显示“只读”，不提供 Kafka 写按钮。
- 集群的新增/编辑/删除只改插件本地 `config.json`，删除确认文案必须写明“只删除本地连接配置，不影响 Kafka 集群”。

### 8.2 快照模型

`ClusterSnapshot` 是 Admin 头部与“集群概览”的数据源，包含：

```json
{
  "clusterId": "prod-east",
  "generatedAt": 1764900000000,
  "stale": false,
  "error": null,
  "cluster": {
    "kafkaClusterId": "kafka-prod-east",
    "controllerId": 1,
    "brokers": [
      {"id": 1, "host": "10.20.8.11", "port": 9092, "rack": "az-a", "controller": true,
       "leaderCount": 512, "replicaCount": 1536, "status": "UP"}
    ]
  },
  "counts": {
    "topics": 128,
    "partitions": 1536,
    "replicas": 4608,
    "groups": 24,
    "underReplicated": 0,
    "offline": 0,
    "defaultReplicationFactor": 3
  }
}
```

说明：

- 快照只包含**集群级摘要 + Broker 分布**，不包含 Topic 列表、Group 列表和任何分区明细。
- Topics / 消费者组 Tab 使用各自的分页接口，不再依赖快照；这样切集群不会被 128 个 Topic 的摘要拖慢。
- `counts.topics` / `counts.groups` 是真实总数，用于 Tab 角标；前端不能显示“10 / 128”这种截断计数。
- `sizeBytes`、`retentionMs` 等 Topic 级字段在 Topics 列表接口返回，可能为空（没有权限或未开启日志目录扫描），页面显示 `—`。
- 元数据缓存尚未就绪时，`counts.partitions`/`underReplicated`/`offline`/`defaultReplicationFactor` 返回 `null`，页面显示“计算中”；`counts.topics`/`groups` 仍可由 `listTopics`/`listConsumerGroups` 立即返回。

### 8.3 刷新节奏

- 进入 Admin 或切换集群：拉一次集群摘要快照。
- 页面激活期间：前端每 60 秒请求一次 `GET /snapshot`；后端缓存 TTL 60 秒，命中直接返回。
- 当前 Tab 的列表（Topics / 消费者组）按同一 60 秒节奏刷新已加载页；未加载页不主动拉，避免为了“全量”每 60 秒扫全库。
- 手动“刷新”：带 `force=true`，跳过缓存，单飞执行。
- 60 秒刷新与监控页的“每分钟文件解析”完全独立，不共享调度器，不因为 Admin 慢而阻塞采集。
- 页面失焦/隐藏时暂停轮询（`document.visibilityState`），重新可见时立即拉一次。
- 快照构建超过 20 秒仍未完成：返回旧快照 + `stale=true`，后台继续完成并更新缓存，避免请求堆积。

### 8.4 元数据获取策略

为满足“列表分页 + 抽屉懒加载”，把**页面请求**和**后台元数据缓存**分开：页面只按页或单实体取数；全量元数据由后台缓存任务分批维护，不阻塞首屏，也不进快照。

1. **集群摘要**：`describeCluster` 拿 Broker/Controller；Topic 名称用 `listTopics`；分区数、leader、副本、ISR 用 `describeTopics` 按 50 个一批构建元数据缓存（TTL 10 分钟），只用于 Broker leader/replica 统计和 URP 计数，不在快照里返回 Topic 列表。
2. **Topic 列表**：分页接口按当前页 Topic 名称从元数据缓存取分区数/URP；保留策略、清理策略用 `describeConfigs` 按当前页批量获取（每批最多 50 个，缓存 10 分钟）；大小取 `describeLogDirs` 缓存。缓存未命中时只对当前页 Topic 调 API，不拉全量。
3. **Topic 抽屉**：只对单个 Topic 调 `describeTopics` + `describeConfigs`；不读全量。
4. **Group 列表**：`listConsumerGroups` 拿名称/状态；`describeConsumerGroups` 按 50 个一批拿成员与订阅；Lag 按页/按需计算，单组缓存 60 秒。
5. **Group 抽屉**：只对该组调 `describeConsumerGroups` + `listConsumerGroupOffsets`，再对订阅的 Topic 批量 `describeTopics`（只取分区元数据）。
6. **日志目录大小**：`describeLogDirs` 单独任务，5 分钟刷新一次，失败不影响主快照；页面显示 `—`。
7. **配置项**：快照不拉全量配置；Topic 抽屉单次 `describeConfigs`，组抽屉不需要配置。

这样：

- 首屏只做一次集群摘要，不会被 128 个 Topic 的详情拖慢；
- Topic/Group 列表按页取数，抽屉只拉一个实体，符合懒加载；
- Broker leader/replica 和 URP 仍然准确，代价是后台有一份 10 分钟的元数据缓存。

### 8.5 集群 CRUD

| 操作 | 规则 |
| --- | --- |
| 新增 | 名称唯一；bootstrap 必填；协议必选；保存前可“测试连接”；保存后立即构建快照 |
| 编辑 | 名称、bootstrap、环境、协议、认证字段可改；密码留空表示不修改；保存后关闭旧 AdminClient，重建连接 |
| 删除 | 二次确认；只删本地配置；删当前集群后自动切到列表第一个；删除最后一个后显示空态 + “添加集群”入口 |
| 测试连接 | `AdminClient.describeCluster`，8 秒超时；返回 broker 数、controller、clusterId；失败返回可读原因 |
| 切换 | 取消进行中的旧集群请求（前端 AbortController）；关闭旧抽屉；清空旧快照；加载新集群 |

认证字段：

- `PLAINTEXT`：无认证。
- `SASL_PLAINTEXT` / `SASL_SSL`：`saslMechanism` = `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512`；用户名、密码。
- `SSL`：truststore 路径/密码；可选 keystore（双向认证）；默认 `ssl.endpoint.identification.algorithm=https`，如内网证书主机名不匹配，需管理员显式关闭并在页面标风险。
- 所有密码/口令 AES 加密，接口脱敏。

`AdminClientPool` 规则：

- 每个集群一个 `AdminClient`，`client.id=kafka-monitor-{clusterId}`；
- 空闲 10 分钟关闭；编辑/删除集群立即关闭；
- 请求超时 15 秒，`default.api.timeout.ms=15000`，`request.timeout.ms=10000`；
- 插件停止时关闭全部连接，等待 5 秒。

### 8.6 消费者组与 Topic 消费

**主组选择**：一个 Topic 可能被多个组消费，Lag 趋势只能按组计算。默认策略：

1. 如果 Topic 只被一个活跃组订阅，选它；
2. 否则选“分配分区数最多”的组；
3. 再相同则按组名排序；
4. 允许管理员在消费页切换组；切换后若该组未纳入采集，提示并支持加入。
5. 组下拉列出该 Topic 的**全部订阅组**，不按 4/18 截断；组很多时提供搜索。

**Lag 采集范围**：

- 默认 `PRIMARY_PER_TOPIC`：每个 Topic 只采集一个主组，控制行数。
- 可选 `ALL_ACTIVE`：采集所有 `Stable`/`PreparingRebalance` 且有分配分区的组，不按 8 个组截断；开启前按“组数 × 分区数 × 每日采样次数”估算行数并提示容量。
- 活跃组超过 8 个时，页面默认把抓取频率建议为 5 分钟并要求管理员二次确认；允许管理员坚持 1 分钟，但不静默截断组数。
- 采集组列表写入集群配置；修改后下一次采集生效。

**组详情筛选**：

- 组可能订阅很多 Topic；抽屉顶部提供 Topic 筛选下拉（全部 / 单 Topic）。
- 选择单 Topic 后：成员分配只显示该 Topic 的分区；分区 Lag 表只显示该 Topic；顶部“筛选内 Lag”同步更新。
- 不筛选时：成员分配显示“Topic#partition · +N Topic”，Lag 表显示全部订阅 Topic。
- 筛选只影响展示，不改变底层数据。

### 8.7 Kafka ACL 要求

Admin 只读也需要最小权限。部署前确认账号具备：

| 操作 | 需要的 ACL |
| --- | --- |
| 查看集群/Broker | `DESCRIBE` on cluster |
| 查看 Topic 列表与分区 | `DESCRIBE` on topic（或 `DESCRIBE` on cluster 的兼容授权） |
| 查看 Topic 配置 | `DESCRIBE_CONFIGS` on topic |
| 查看消费者组 | `DESCRIBE` on group |
| 读取提交位点 | `READ` on group（部分版本要求 `DESCRIBE` + `READ`） |
| 查看日志目录大小 | `DESCRIBE` on cluster + `DESCRIBE` on topic |

无权限时不要显示空列表，要区分“没有 Topic”和“没有权限”：返回 `FORBIDDEN` 并在页面提示缺失的 ACL。

---

## 9. API 设计

### 9.1 通用约定

- 前缀：`/api/jarboot/plugin-kafka`。
- 认证：JWT Cookie；写接口 `@PreAuthorize("hasRole('ADMIN')")`。
- 响应：`ResponseVo{code,msg,success,data}`；成功 `code=0`。
- 分页：`page` 从 1 开始，`pageSize` 默认 50、最大 500；返回 `{total,page,pageSize,items}`。
- 时间：请求 `from`/`to` 为 epoch 毫秒；返回时间字段为毫秒，前端本地化。
- 列表排序：`sort` 字段白名单，禁止拼接 SQL。
- 所有写操作加 `@EnableAuditLog`。

### 9.2 监控接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/status` | 采集状态：线程、目录数、MySQL 连接、最新入库、队列、错误计数 |
| GET | `/nodes?from=&to=` | 节点列表：nodeId、地址、最新上报、Topic 数、消费占比 |
| GET | `/stats/overview?from=&to=&node=` | 概览 KPI、速率序列、Topic 汇总 |
| GET | `/stats/topics?from=&to=&node=&keyword=&page=&pageSize=&sort=` | Topic 列表分页 |
| GET | `/stats/topics/{topic}?from=&to=&node=` | 单 Topic KPI、速率序列、分钟明细首屏 |
| GET | `/stats/topics/{topic}/minutes?from=&to=&node=&page=&pageSize=` | 分钟明细分页 |
| GET | `/stats/sources` | 目录运行状态（脱敏） |
| POST | `/stats/refresh` | 触发一次采集（管理员），返回任务状态 |

`/stats/overview` 响应示例：

```json
{
  "from": 1764896400000,
  "to": 1764900000000,
  "node": "all",
  "windowSeconds": 3600,
  "kpis": {
    "produced": 1284000,
    "consumed": 1279800,
    "failed": 26,
    "produceRate": 356.7,
    "consumeRate": 355.5,
    "topicCount": 6,
    "lastIngestAt": 1764899996000
  },
  "series": [
    {"time": 1764896400000, "produced": 21000, "consumed": 20900, "produceRate": 350.0, "consumeRate": 348.3}
  ],
  "topics": [
    {"topic": "order-events", "produced": 477000, "consumed": 475000, "failed": 5,
     "produceRate": 132.5, "consumeRate": 131.9, "nodes": ["node-1", "node-2"]}
  ]
}
```

### 9.3 配置接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/config` | 全局配置（密码脱敏） |
| PUT | `/config` | 修改扫描间隔、Lag 频率/模式、保留天数（管理员） |
| GET | `/config/database` | MySQL 连接信息（密码脱敏） |
| PUT | `/config/database` | 修改 MySQL 连接（管理员，密码留空不改） |
| POST | `/config/database/test` | 测试 MySQL 连接与建表权限，不保存 |
| POST | `/config/database/reinit` | 重新执行建表/迁移（管理员，幂等） |
| GET | `/directories` | 目录列表 + 运行状态 |
| POST | `/directories` | 新增目录（管理员） |
| PUT | `/directories/{id}` | 编辑目录（管理员） |
| DELETE | `/directories/{id}` | 删除目录（管理员，需确认） |
| POST | `/directories/{id}/enable` | 启用/暂停 |
| POST | `/directories/{id}/test` | 测试连接并解析样例 |
| POST | `/directories/{id}/sync` | 手动同步 |

`POST /directories/{id}/test` 响应：

```json
{
  "connected": true,
  "elapsedMs": 412,
  "files": 1284,
  "latestFile": "kafka-stats-2026-11-18.json",
  "latestModifiedAt": 1764899514000,
  "sample": {
    "updateTs": 1794964836688,
    "updateTime": "2026-11-18 09:20:36",
    "topics": 2,
    "firstTopic": "yyy.user.active.summary",
    "produced": 2039,
    "consumed": 2039
  },
  "parseErrors": 0,
  "message": "连接成功"
}
```

### 9.4 Admin 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/admin/clusters` | 集群列表（不含密码） |
| POST | `/admin/clusters` | 新增集群 |
| PUT | `/admin/clusters/{id}` | 编辑集群 |
| DELETE | `/admin/clusters/{id}` | 删除集群（只删本地配置） |
| POST | `/admin/clusters/{id}/test` | 测试连接 |
| GET | `/admin/clusters/{id}/snapshot?force=` | 快照（60s 缓存） |
| GET | `/admin/clusters/{id}/topics?keyword=&onlyUnhealthy=&includeInternal=&page=&pageSize=` | Topic 分页；“仅看异常”按 URP/离线过滤 |
| GET | `/admin/clusters/{id}/topics/{topic}` | 单 Topic 分区/副本/配置（抽屉） |
| GET | `/admin/clusters/{id}/groups?keyword=&state=&topic=&page=&pageSize=` | 消费者组分页；`topic` 用于筛出订阅该 Topic 的组 |
| GET | `/admin/clusters/{id}/groups/{group}?topic=` | 单组详情/成员/分区 Lag（抽屉） |
| GET | `/admin/clusters/{id}/consumption/{topic}/partitions?group=` | 分区消费进度（最新快照，读库） |
| GET | `/admin/clusters/{id}/consumption/{topic}/trend?group=&from=&to=&partitions=&topN=&showAll=` | Lag 趋势 |
| POST | `/admin/clusters/{id}/consumption/{topic}/collect-now?group=` | 立即抓取一次（只写插件数据库，不写 Kafka） |

> `collect-now` 属于本地采集动作，不改变 Kafka 状态；仍需管理员权限并记录审计。

`GET /snapshot` 说明：

- 返回集群摘要（Broker、计数、健康），不返回 Topic/Group 列表。
- `force=false` 命中 60 秒缓存；`force=true` 单飞刷新。
- 集群不可达且存在旧快照：HTTP 200，`stale=true`，`error` 给可读原因。
- 没有旧快照且连接失败：HTTP 200，`stale=true`，`cluster=null`，前端显示错误页。

`GET /topics/{topic}` 响应：

```json
{
  "name": "order-events",
  "partitions": 48,
  "rf": 3,
  "urp": 0,
  "configs": {
    "retention.ms": "604800000",
    "cleanup.policy": "delete",
    "min.insync.replicas": "2",
    "max.message.bytes": "1048576"
  },
  "partitionDetails": [
    {"partition": 0, "leader": 1, "replicas": [1,2,3], "isr": [1,2,3], "beginOffset": 0, "endOffset": 1280222}
  ]
}
```

`GET /groups/{group}` 响应要点：

```json
{
  "name": "user-etl",
  "state": "Stable",
  "coordinator": 3,
  "members": [
    {"memberId": "consumer-1-...", "clientId": "etl-1", "host": "/10.20.8.31",
     "assignments": [{"topic": "user-behavior", "partitions": [0,1,2]}]}
  ],
  "subscriptions": ["user-behavior", "clickstream-raw", "order-events"],
  "lag": [
    {"topic": "user-behavior", "partition": 0, "committed": 1278102, "logEnd": 1280222, "lag": 2120}
  ]
}
```

`GET /consumption/{topic}/trend` 说明：

- `group` 必填；不传时用主组。
- `partitions=P0,P2` 可选；不传且 `showAll=false` 时后端按窗口末端 Lag 取前 `topN`（默认 8）。
- 返回 `series:[{partition, points:[{time,lag}]}]`，points 已降采样。
- 单次响应控制在 2 MB 内；超过时降低采样精度并返回 `downsampled=true`。

### 9.5 错误码

沿用 `ResultCodeConst`，插件补充：

| code | 含义 | 前端处理 |
| --- | --- | --- |
| 0 | 成功 | 正常 |
| 400 | 参数错误 | 表单提示 |
| 401 | 未登录 | 交给控制台 |
| 403 | 非管理员/无权限 | 隐藏写按钮，提示 |
| 404 | 资源不存在 | 空态/返回列表 |
| 409 | 名称冲突、资源被占用 | 表单提示 |
| 500 | 内部错误 | 通用错误 + traceId |
| 5101 | Kafka 连接失败 | 集群错误页，保留旧快照 |
| 5102 | Kafka 认证失败 | 提示检查 SASL/SSL |
| 5103 | Kafka 权限不足 | 列出缺失 ACL |
| 5104 | SFTP 连接失败 | 目录卡片红色状态 |
| 5105 | 文件解析失败 | 展示坏行样例 |
| 5106 | 数据库写入失败 | 采集状态异常，停止推进游标 |
| 5107 | MySQL 连接失败 | 配置页错误 + 重试；采集降级 |
| 5108 | MySQL 建表/迁移失败 | 展示缺失权限/版本，不开始采集 |
| 5109 | MySQL 权限不足 | 列出需要的库/表权限 |

### 9.6 分页与全量展示的配合

- API 始终分页，避免一次返回上万行。
- 前端 Topic/Group 列表使用“自动翻页直到 total”策略：`pageSize=200`，串行请求，渲染虚拟列表；计数显示 `total / total`，不出现 `10 / 128`。
- 如果 `total > 5000`，显示“已加载 5000 / N，继续加载”按钮，避免浏览器内存爆掉；这是极端保护，不是默认截断。
- 抽屉一次只 `describeTopics` 单个 Topic；分区表完整渲染，容器内滚动，不固定“前 8 个分区”。

---

## 10. 页面设计

### 10.1 信息架构

一级 Tab（插件页面内）：

1. **概览**：全集群/全节点分钟监控。
2. **Kafka Admin**：多集群只读元数据。
3. **采集配置**：目录、MySQL、频率、跨机器方式。

Admin 二级 Tab：

1. 集群概览
2. Topics
3. 消费者组
4. Topic 消费情况

路由（hash，便于 iframe 内前进/后退）：

```text
#/overview?from=&to=&node=
#/topic/{topic}?from=&to=&node=
#/config
#/admin/{clusterId}/{tab}
```

### 10.2 概览

自上而下：

1. 页头：标题、采集状态、最后更新时间、立即刷新。
2. 工具栏：时间范围（近 1 小时 / 近 6 小时 / 今日）、节点下拉、窗口说明（起止时间 + 采样点数）。
3. KPI 四卡：生产成功、消费成功、当前生产速率、采集状态。
4. 速率曲线：单线，生产/消费切换；右上角当前/均值/峰值；底部数据源与单位。
5. Topic 明细表：Topic、生产成功、消费成功、生产速率、消费速率、失败、趋势、更新时间、合计行；支持搜索、仅看失败、按列排序。
6. 页脚：刷新说明、接口前缀。

交互：

- Topic 名称可点击，进入 `#/topic/{topic}`，带上当前 `from/to/node`。
- 节点切换后 KPI、曲线、表格、合计全部联动。
- 时间范围切换后保留节点；KPI 文案带上范围标签。
- “立即刷新”只触发一次采集并刷新当前查询，不重置时间范围。

### 10.3 Topic 明细

结构与概览一致，差异：

- 面包屑“概览 / Topic 名称”；标题只显示 Topic 名称，不伪造分区数。
- 工具栏时间范围与概览共享；节点下拉只列该 Topic 有数据的节点。
- 节点消费分布条：每个节点显示消费占比（按 `consumed` 计算）；点击切节点，“全部”回到汇总。
- KPI 第四卡：全部节点显示窗口消费差额 + 失败；单节点显示消费占比 + 消费条数。
- 曲线标题“Topic 速率曲线”，同样单线切换。
- 每分钟明细表：时间、生产条数、消费条数、生产速率、消费速率、失败、消费延迟；分页展示，合计行是窗口合计。分钟表的“消费延迟”是该分钟 `produced - consumed`，不是 consumer lag。
- 数据源提示：`stats-*.json · 已按 Topic 过滤`；节点视角追加节点名。

### 10.4 采集配置

布局：左侧目录列表 + 右侧状态卡。

左侧“已配置目录”：

- 每行：名称、类型标签（SFTP/本地/共享/节点）、路径、状态、最新文件时间、今日入库、文件数/大小、编辑、暂停/启用。
- 底部“添加监控目录”。
- 计数显示“4 个目录 · 3 个监听中 · 1 个已暂停”，不截断。

右侧：

1. **采集运行状态**：扫描间隔、文件游标、今日入库、最近写入、解析失败、数据库状态、明细存储条。
2. **MySQL 连接**：`host:port/database`、用户名、连接状态、schema 版本、各表行数；提供“测试连接/编辑连接”，密码留空表示不修改。
3. **分区消费进度采集**：抓取频率下拉（30 秒/1 分钟/2 分钟/5 分钟）、Lag 采集模式（主组/全部活跃组）、覆盖集群/分区数、每次写入行数、保留天数、最近抓取、写入表。
4. **跨机器采集**：SFTP（默认，推荐）、共享挂载、Jarboot 节点，三段说明。

添加/编辑弹窗：

- 名称、采集方式（四选一，SFTP 默认且标“推荐”）、目录路径、主机/端口、用户名、认证方式、私钥路径/密码、扫描间隔、文件匹配、文件格式（AUTO/SNAPSHOT_JSON/JSONL）、计数模式（累计/增量）、高级项（递归、编码、host key 校验）。
- “测试连接”展示：连接耗时、文件数、最新文件、解析样例、坏行数。
- 保存后立即生效；密码留空表示不修改。
- 删除目录需确认，提示“不会删除远程文件，只停止采集并保留历史数据”。

### 10.5 Kafka Admin

#### 10.5.1 布局

- 左侧集群栏：集群名、环境标签、broker 数/bootstrap、健康点、添加集群；底部“只读获取元数据”。
- 右侧头部：集群名、环境、健康状态、bootstrap、最后同步时间、刷新/编辑/删除。
- 二级 Tab + 四个面板。

#### 10.5.2 集群概览

- KPI：Broker 数、Topic 数、分区总数、副本总数/副本不足/离线。
- Broker 表：Broker、Host、Rack、角色（Controller）、Leader 分区、副本数、状态。
- 集群信息卡：Cluster ID、Controller、分区总数、默认副本数、URP、离线分区。
- 数据来源标注 `describeCluster + describeTopics`；刷新说明 60 秒。

#### 10.5.3 Topics

- 搜索、仅看异常、计数 `128 / 128`。
- 表：Topic、分区、副本、保留、大小、清理策略、状态、箭头。
- 全部加载 + 虚拟滚动；不出现固定“前 N”。
- 点击行打开右侧抽屉：分区与副本（完整分区表，容器内滚动）、ISR、Leader、Topic 配置；抽屉内“加载中/失败重试”。
- 副本不足的 Topic 状态红色，分区行中 ISR 少于副本数标红。

#### 10.5.4 消费者组

- 搜索、状态筛选、计数 `24 / 24`。
- 表：组名、状态、成员数、订阅 Topic、总 Lag、Coordinator。
- 点击行打开抽屉：成员与分区分配、Topic 筛选下拉、分区消费进度表、筛选内 Lag。
- Empty 组显示“暂无成员”，不显示 Lag 曲线。

#### 10.5.5 Topic 消费情况

- 顶部：Topic 下拉（可搜索）、消费者组下拉（已确认）、抓取频率提示、刷新。
- KPI：分区数、总 Lag、消费速率、最大分区 Lag（含分区号）。
- 分区消费进度表：分区、当前 Offset、Log End、Lag、消费速率、状态；点击行切换单分区曲线；选中行高亮。
- 消费延迟趋势卡：
  - 标题“消费延迟趋势”；
  - 标题下方第一行：曲线分区下拉、起止时间（秒级）、显示全部分区开关；
  - 图例；
  - 图表；
  - 说明：默认前 8 个分区、采样点数量、数据来自每分钟抓取。
- 时间选择：`00:00:00`–`23:59:59`，提交毫秒；非法起止自动纠正并提示。
- 数据来源：数据库最新快照 + 趋势表；不是实时 Admin 查询，避免每次打开页面压 Kafka。

### 10.6 交互细节

| 场景 | 行为 |
| --- | --- |
| 切换集群 | 取消旧请求、关抽屉、清空面板、加载新快照；URL 记录 clusterId |
| 切换 Admin Tab | 保留当前集群；首次进入 Tab 才请求该 Tab 数据；已加载的 60 秒内不重复拉 |
| 打开抽屉 | 立即显示骨架屏；请求单实体；失败显示重试；不阻塞列表 |
| 关闭抽屉 | 释放请求；保留列表滚动位置 |
| 删除当前集群 | 确认后切到列表第一个；删除最后一个后显示空态 + “添加集群” |
| 集群连接失败 | 头部红色状态 + 错误原因；保留旧快照并标“数据可能过期” |
| Topic 搜索 | 前端 300ms 防抖；后端分页搜索；清空恢复全部 |
| 组 Topic 筛选 | 只影响抽屉内成员分配和 Lag 表；顶部“筛选内 Lag”同步 |
| 显示全部分区 | 分区数 > 8 才可用；切换后重新请求 trend，`showAll=true` |
| 时间范围非法 | 结束 ≤ 开始：开始时间调整时自动把结束设为 +60 秒；结束时间调整时把开始设为 -60 秒；边界 00:00:00/23:59:59 做钳制 |

### 10.7 状态与空态

每个面板必须实现：

- 加载：骨架屏/行占位，不显示 `0` 冒充数据。
- 空：说明“没有数据”的原因（未采集/时间范围无数据/没有权限），给下一步动作。
- 错误：错误码、可读原因、重试按钮；Admin 保留旧快照。
- MySQL 不可用：概览/Topic/消费页显示“数据库未连接”，给“去配置”入口；采集配置页显示连接错误与重试。
- 快照解析失败：目录卡片显示坏对象数、最近错误文件和行号，不把 0 当成功。
- 禁用：无权限时写按钮置灰并提示“需要管理员”。

### 10.8 主题与可访问性

- 复用原型 `--jb-*` 变量；亮色下对比度 ≥ 4.5:1。
- 图表颜色用固定调色板 + 黄金角 HSL 生成，除颜色外同时用图例文字区分；不只靠颜色表达状态。
- 键盘：Tab 可到所有按钮/下拉；抽屉 Esc 关闭；焦点回到触发元素。
- 表格表头 `scope="col"`；图表 `role="img"` + `aria-label`。
- 数字使用等宽字体，右对齐；时间显示本地时区。

---

## 11. 关键流程

### 11.1 首屏加载

```text
页面 init
  → 解析 theme / hash
  → GET /status（采集状态）
  → GET /stats/overview（默认近 1 小时、node=all）
  → 渲染 KPI / 曲线 / Topic 表
  → 启动 60s 页面刷新定时器（仅页面可见时）
```

失败：状态接口失败不影响概览；概览失败显示错误卡，保留筛选条件。

### 11.2 Topic 下钻

```text
点击 Topic
  → pushState #/topic/{topic}?from&to&node
  → GET /stats/topics/{topic} + /minutes?page=1
  → 渲染与概览相同的 KPI/曲线结构
  → 返回概览时恢复原筛选
```

### 11.3 SFTP 目录接入

```text
添加目录
  → 选择 SFTP（默认）
  → 填主机/用户/私钥
  → 测试连接：登录 → 列目录 → 读最新文件 → 解析 1 个快照对象
  → 保存（密码 AES 加密）→ 立即扫描一次
  → 目录卡片变“监听中”，显示最新文件/今日入库
```

失败：保留表单，展示具体错误（认证失败/目录不存在/无权限/解析 0 条），不保存半成品配置。

### 11.4 HA 节点切换

```text
概览 node=all
  → 汇总两台机器
  → 切 node-1
  → 只查 node_id=node-1
  → KPI/曲线/Topic 表联动
  → Topic 明细页 node 下拉只显示该 Topic 有数据的节点
```

注意：节点切换不改变历史数据归属；rebalance 后的归属变化体现在新分钟的数据里。业务不上报分区，节点视角只比较消费占比，不推断“谁负责哪些分区”。

### 11.5 Admin 60 秒刷新

```text
进入 Admin / 切集群
  → GET /snapshot（force=false，集群摘要）
  → 后端无缓存则单飞构建，写缓存
  → 前端渲染头部/集群概览
  → 当前 Tab 拉分页列表（Topics 或 消费者组）
  → setInterval 60s，页面可见时才请求
  → 手动刷新 force=true
  → 失败：返回旧快照 stale=true，页面顶部黄色提示
```

### 11.6 Lag 采集

```text
每 N 秒（默认 60）
  → 遍历启用的 Admin 集群
  → AdminClient.listConsumerGroups
  → 按 lagGroupMode 选组：PRIMARY_PER_TOPIC 每 Topic 一个主组；ALL_ACTIVE 全部活跃组
  → listConsumerGroupOffsets(group)
  → listOffsets(所有分区)
  → 计算 lag，批量写 kafka_partition_lag
  → 更新内存最新快照，供消费页秒开
```

失败：单集群失败不影响其他集群；连续失败 3 次在集群列表标红；不删除历史数据。

### 11.7 集群编辑/删除

```text
编辑
  → 回填（密码为空，占位“已保存”）
  → 修改 bootstrap/认证
  → 测试连接（可选）
  → 保存 → 关闭旧 AdminClient → 清缓存 → 重新拉快照

删除
  → 二次确认（输入集群名或勾选确认）
  → 删除本地配置 + 关闭连接 + 清缓存
  → 若是当前集群，切到第一个
  → 删除最后一个后显示空态 + “添加集群”入口
```

---

## 12. 非功能设计

### 12.1 性能目标

| 场景 | 目标 |
| --- | --- |
| 概览查询（1 小时、128 Topic、2 节点） | P95 < 300 ms |
| 概览查询（24 小时） | P95 < 800 ms |
| Topic 分钟明细（1 页 50 行） | P95 < 150 ms |
| Admin 快照（128 Topic / 1.5k 分区，冷缓存） | < 8 s |
| Admin 快照（命中缓存） | < 50 ms |
| Topic 抽屉（单 Topic，48 分区） | < 1.5 s |
| Group 抽屉（单组，5 Topic） | < 2 s |
| Lag 趋势（48 分区 × 24h，降采样后） | < 1.5 s，响应 < 2 MB |
| 采集入库 | 500 行/批，单批 < 300 ms |

### 12.2 安全

- 认证：沿用 Jarboot JWT Cookie；写接口要求 `ROLE_ADMIN`。
- 授权：Admin 只读接口对所有登录用户开放；目录/集群/频率修改仅管理员。
- 凭据：AES 加密；日志、异常、接口响应全部脱敏；前端不把密码写 localStorage。
- SFTP：默认严格 host key；私钥文件权限校验（POSIX 600）；禁止把私钥内容存 JSON。
- MySQL：独立最小权限账号，密码 AES 加密；连接串不回显密码；禁止 `LOAD DATA LOCAL INFILE`。
- Kafka：优先 TLS；SASL 密码不落日志；`AdminClient` 的 `client.id` 带插件前缀，便于审计。
- Web：所有动态文本 `textContent`/转义，禁止 `innerHTML` 拼接用户输入；抽屉/表格渲染统一转义。
- 审计：新增/编辑/删除目录、修改 MySQL 连接、修改频率、新增/编辑/删除集群、手动同步、加入 Lag 采集，全部记录操作人、时间、对象、结果。
- SSRF：bootstrap 和 SFTP 主机由管理员配置，普通用户不可写；仍校验端口范围 1–65535，禁止空 host。

### 12.3 可观测性

- 日志：`[kafka-monitor]` 前缀；采集日志带 `sourceId`、文件名、行号；Admin 日志带 `clusterId`、耗时。
- 指标（内存计数器，`/status` 暴露）：
  - 扫描轮次、读取文件数、解析行数、入库行数、坏行数；
  - 队列深度、最近成功/失败时间；
  - Admin 快照耗时、缓存命中率、连接失败次数；
  - Lag 采集耗时、写入行数、失败集群数。
- 线程名统一，jstack 可定位。
- 错误日志限流：同一错误 1 分钟最多 5 条，避免刷爆日志。

### 12.4 兼容性

| 项 | 范围 |
| --- | --- |
| Kafka Broker | 2.6+；重点验证 2.8、3.4、3.6 |
| Kafka 协议 | PLAINTEXT、SSL、SASL_PLAINTEXT、SASL_SSL（PLAIN/SCRAM-SHA-256/512） |
| Kafka 模式 | ZooKeeper 与 KRaft 均可（Admin API 不依赖 ZK） |
| 操作系统 | Linux（主）、Windows（Jarboot 本机） |
| 数据库 | MySQL 8.0（InnoDB，`utf8mb4_bin`）；不支持 Derby/其他库 |
| JDK | 17 |
| 浏览器 | Chrome/Edge 最近两个大版本 |

### 12.5 容量保护

- 单次查询最大时间跨度 7 天；超过返回参数错误。
- 单次趋势查询最多 128 个分区；超过要求先筛选，避免 1,000 条曲线。
- 单次响应序列点上限 2,000/分区；超过降采样。
- 入库队列满时丢弃本轮扫描（不是丢已读数据），下一轮从游标继续。
- 数据库连接连续失败 3 次或写入失败率 > 5% 时进入降级态并告警；不尝试清空历史数据自救。
- `ALL_ACTIVE` 开启前估算 Lag 行数，超过 1 亿行/7 天时要求管理员二次确认。

---

## 13. 代码结构

### 13.1 目录

```text
plugins/kafka-monitor-plugin/
├── pom.xml
├── README.md
├── docs/
│   ├── design.md
│   └── prototype/
├── src/main/java/io/github/majianzheng/jarboot/plugin/kafka/
│   ├── KafkaMonitorPlugin.java
│   ├── config/
│   │   ├── PluginConfig.java
│   │   ├── PluginConfigStore.java
│   │   ├── DatabaseConfig.java
│   │   ├── SourceConfig.java
│   │   └── ClusterConfig.java
│   ├── collect/
│   │   ├── SourceScanner.java
│   │   ├── FileSource.java
│   │   ├── LocalFileSource.java
│   │   ├── SftpFileSource.java
│   │   ├── IngestService.java
│   │   └── LagCollector.java
│   ├── parse/
│   │   ├── SnapshotParser.java
│   │   ├── CounterNormalizer.java
│   │   └── TopicSample.java
│   ├── store/
│   │   ├── DataSourceProvider.java
│   │   ├── SampleRepository.java
│   │   ├── CounterStateRepository.java
│   │   ├── CursorRepository.java
│   │   ├── LagRepository.java
│   │   └── SchemaInitializer.java
│   ├── query/
│   │   ├── StatsQueryService.java
│   │   └── model/...
│   ├── admin/
│   │   ├── AdminClientPool.java
│   │   ├── AdminSnapshotService.java
│   │   └── model/...
│   ├── controller/
│   │   ├── StatsController.java
│   │   ├── ConfigController.java
│   │   └── AdminController.java
│   └── web/
│       └── GlobalExceptionHandler.java
└── src/main/resources/
    ├── META-INF/jarboot-plugin.properties
    └── page/
        ├── index.html
        └── assets/
            ├── prototype.css
            └── prototype.js
```

### 13.2 依赖与打包

`pom.xml` 关键点：

```xml
<artifactId>kafka-monitor-plugin</artifactId>
<finalName>kafka-monitor-plugin</finalName>

<dependencies>
  <dependency>
    <groupId>io.github.majianzheng</groupId>
    <artifactId>jarboot-api</artifactId>
    <scope>provided</scope>
  </dependency>
  <dependency>
    <groupId>io.github.majianzheng</groupId>
    <artifactId>jarboot-common</artifactId>
    <scope>provided</scope>
  </dependency>
  <dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
    <scope>provided</scope>
  </dependency>
  <dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
    <version>3.6.1</version>
  </dependency>
  <dependency>
    <groupId>com.github.mwiede</groupId>
    <artifactId>jsch</artifactId>
    <version>0.2.20</version>
  </dependency>
  <dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-jdbc</artifactId>
    <scope>provided</scope>
  </dependency>
  <dependency>
    <groupId>com.mysql</groupId>
    <artifactId>mysql-connector-j</artifactId>
    <version>8.0.33</version>
  </dependency>
  <dependency>
    <groupId>org.slf4j</groupId>
    <artifactId>slf4j-api</artifactId>
    <scope>provided</scope>
  </dependency>
</dependencies>
```

运行参数：

- Kafka 客户端关闭 JMX reporter（`metric.reporters` 设为空），避免与宿主 JMX 命名冲突；
- 所有客户端 `client.id` 带 `kafka-monitor-` 前缀，便于在 broker 侧识别连接；
- MySQL 驱动显式 `Class.forName("com.mysql.cj.jdbc.Driver")`，不依赖 SPI 自动发现；
- 如果宿主已自带 MySQL 驱动，把插件依赖改为 `provided` 并从 shade 排除，避免同名类版本冲突。

打包：

- 使用 `maven-shade-plugin` 把 `kafka-clients`、`jsch`、`mysql-connector-j` 打成普通 uber-jar，排除 `META-INF/*.SF/*.DSA/*.RSA`，`createDependencyReducedPom=false`。
- 不要使用 `spring-boot-maven-plugin` 的 `repackage`；插件必须是普通 jar，不能有 `BOOT-INF/` 嵌套结构。
- `provided` 依赖不进入插件 jar，避免与宿主类冲突。
- 产物 `target/kafka-monitor-plugin.jar`，复制到 `${JARBOOT_HOME}/plugins/server/`。

### 13.3 模块注册与分发

1. 根 `pom.xml` 的 `dev` / `prod` profile 增加：
   ```xml
   <module>plugins/kafka-monitor-plugin</module>
   ```
2. `packaging/src/main/assembly/assembly.xml` 增加插件 jar 与页面分发（按 demo 的格式）。
3. `META-INF/jarboot-plugin.properties`：
   ```properties
   name=Kafka Monitor Plugin
   version=@revision@
   author=majianzheng
   description=Kafka 生产消费监控、Topic 下钻与多集群只读 Admin
   ```
4. 页面入口必须是 `page/index.html`；资源用相对路径 `assets/...`，不要写 `/assets/...`。

---

## 14. 测试与验收

### 14.1 测试矩阵

| 层 | 用例 |
| --- | --- |
| 解析 | 真实快照样例、空 map、只有 `produceFail` 的 Topic、全角 Topic 键、`updateTs`/`updateTime` 冲突、累计/增量两种模式、三张 map 同语义计数、旧 JSONL 别名 |
| 计数 | 首次快照只建基线、连续快照差值、计数器回退、跨天重置、重复 `updateTs`、乱序快照、同分钟多快照累加 |
| 游标 | 新文件、JSONL 追加、快照原地覆盖（大小不变）、截断、同名替换、文件删除后恢复 |
| 入库 | MySQL 事务回滚、计数状态与分钟行同事务、批大小、保留清理、连接断开重连 |
| SFTP | 密码/私钥、目录不存在、认证失败、host key 不匹配、断线重连、续读、整文件快照读取 |
| 查询 | 全部/单节点、时间边界、空窗口、跨天、今日累计、节点消费占比、Top N |
| Admin | 三协议连接、认证失败、无权限、128 Topic、24 组、单 Topic 抽屉、组筛选、消费者组下拉 |
| Lag | 单组/多组、ALL_ACTIVE、无提交位点、Lag=0、分区新增、分区下线、采集失败 |
| 页面 | 亮/暗主题、空态、错误态、抽屉 Esc、时间非法、显示全部分区、计数不截断、MySQL 连接失败 |
| 兼容 | Kafka 2.8/3.4/3.6；MySQL 8.0；Linux/Windows；Chrome/Edge |

集成测试建议：

- MySQL 用 Testcontainers `mysql:8.0` 或本地实例，测试前建库、测试后删库；必须验证 `utf8mb4_bin` 下 `Foo`/`foo` 不冲突。
- SFTP 用 Apache MINA SSHD 起一个内嵌服务器，准备“单对象快照”“覆盖写”“JSONL 追加”三类文件。
- Kafka 用 Testcontainers 或本地 compose；CI 无 Docker 时用 Mock AdminClient 单测快照逻辑。
- 累计计数用固定时钟 + 固定样例做表驱动测试，避免依赖当前时间。

### 14.2 验收清单

- [ ] 概览 KPI 是所选窗口累计，不是固定“今日累计”。
- [ ] 速率曲线单线，可切换生产/消费，不出现双线同屏。
- [ ] 节点下拉真实联动 KPI、曲线、Topic 表和合计。
- [ ] Topic 名称可点击进入明细，明细结构与概览一致，粒度收敛到 Topic。
- [ ] Topic 明细可选节点，单节点显示消费占比/消费条数；不出现“负责分区”。
- [ ] 真实快照样例能解析出 2 个 Topic，`produceFail` 为空时失败数为 0；有失败数据时与成功 map 按同一累计逻辑做差。
- [ ] `CUMULATIVE` 模式首次快照不产生曲线尖峰，第二份快照开始产生增量；`DELTA` 模式直接入库。
- [ ] 采集配置默认 SFTP，支持本机/共享挂载；添加目录可测试连接、选择格式与计数模式。
- [ ] MySQL 连接可配置、可测试；密码脱敏；连不上时插件降级但不拖垮 Server。
- [ ] 分区消费进度抓取频率可配置，落库 MySQL，修改后不重启生效。
- [ ] Admin 只读；集群可新增/编辑/删除；删除只删本地配置；删除最后一个显示空态。
- [ ] Admin 快照只含集群摘要，Topics/Groups 列表分页加载；进入/切集群拉一次，激活期间 60 秒刷新。
- [ ] Topics 128 个全部可滚动查看，计数 128/128，不截断。
- [ ] 消费者组 24 个全部可查看，计数 24/24，不截断。
- [ ] Topic 抽屉按需加载，分区/副本/配置完整；不一次性拉全部 Topic 详情。
- [ ] 组抽屉支持 Topic 筛选，成员分配和 Lag 表联动，“筛选内 Lag”正确。
- [ ] Topic 消费情况支持消费者组选择、分区进度、Lag 趋势、单分区/多分区、Top 8、显示全部。
- [ ] `ALL_ACTIVE` 可开启，组数不被截断；超过 8 组有容量提示和二次确认。
- [ ] 消费延迟趋势时间范围可选到秒，非法起止自动纠正。
- [ ] 空态、错误态、权限不足、集群不可达都有明确提示，不显示假数据。

---

## 15. 实施计划

| 阶段 | 内容 | 交付 |
| --- | --- | --- |
| P0 骨架 | pom、插件入口、MySQL 连接池/建表、配置存储、页面壳、`/status` | 可启动、可打开空页面 |
| P1 采集 | 本机/SFTP/挂载、快照解析、累计差/增量、游标、入库、概览/Topic API 与页面 | 监控主链路可用 |
| P2 Admin 基础 | 集群 CRUD、AdminClientPool、快照、Broker/Topic/Group 列表、Topic/Group 抽屉、消费者组下拉 | Admin 只读可用 |
| P3 消费与 Lag | Lag 采集、ALL_ACTIVE、分区进度、趋势、组选择、Top N、时间范围、保留清理 | 消费页完整 |
| P4 加固 | 权限/审计、容量保护、错误态、测试、打包、README、截图更新 | 可交付 |

依赖关系：P1 不依赖 Admin；P2 不依赖 Lag 明细；P3 依赖 P2 的集群配置和 AdminClientPool。P0 需要先拿到 MySQL 库名、账号和建库权限；没有库时只能做页面壳，不能验收采集。

“Jarboot 节点”采集模式放在 P4 之后，作为独立迭代；首版页面保留入口但标注“需节点安装插件”，避免用户误以为已可用。

---

## 16. 风险与待确认

### 16.1 需要业务方确认

1. **默认 Top N**：暂定 8；是否改成 5 或 10。
2. **保留天数**：Topic 明细 30 天、Lag 明细 7 天、小时聚合 30 天，是否符合运维要求。
3. **节点模式**：首版是否必须支持 Jarboot 节点采集，还是 P4 以后再做。

### 16.2 技术风险

| 风险 | 影响 | 缓解 |
| --- | --- | --- |
| MySQL 数据量增长 | 查询变慢、磁盘满 | 保留策略、小时聚合、容量告警、默认单组采集 |
| MySQL 不可用/权限不足 | 监控与 Admin 消费页不可用 | 独立连接池、降级态、30 秒重试、建表脚本与最小权限清单 |
| ALL_ACTIVE 组数过多 | Lag 采集放大 | 开启前估算、>8 组建议 5 分钟并二次确认、不静默截断 |
| 累计计数回退/跨天 | 曲线尖峰或负数 | `counter_state` 基线、回退按重置处理、跨天首快照只建基线 |
| 业务程序重复写同一快照 | 数据重复/偏大 | `updateTs` 幂等、状态表、同分钟多快照累加 |
| 全角/非法 Topic 键 | 监控页有、Admin 匹配不到 | 样例已确认是脱敏占位；解析器原样保留并记录 `INVALID_TOPIC_KEY` 告警，要求生产数据输出合法 ASCII Topic |
| SFTP 网络抖动 | 采集延迟 | 游标、退避、断点续读、状态可见 |
| Kafka 版本差异 | 部分 API 不支持 | 以 2.6 为基线，启动时探测，降级字段显示 `—` |
| 两台机器 rebalance 重叠 | 集群合计短暂偏大 | 文档说明；不做分区级去重，Admin 分区 Lag 为准 |
| 密码迁移 | 换机后无法解密 | 文档明确重新输入；配置备份不含可用密钥 |

---

## 附录 A 原型与页面映射

| 原型截图 | 页面 | 说明 |
| --- | --- | --- |
| `01-overview-dark.png` | 概览 | 暗色，KPI/曲线/Topic 表 |
| `02-overview-light.png` | 概览 | 亮色 |
| `03-overview-consume-dark.png` | 概览 | 消费速率切换 |
| `04-topic-dark.png` | Topic 明细 | 全部节点 |
| `05-topic-node1-dark.png` | Topic 明细 | 单节点视角 |
| `06-config-dark.png` | 采集配置 | 目录/运行状态/MySQL 连接/抓取频率/跨机器 |
| `07-add-directory-dark.png` | 添加目录 | SFTP 默认 |
| `08-admin-overview-dark.png` | Admin 集群概览 | 暗色 |
| `08b-admin-overview-light.png` | Admin 集群概览 | 亮色 |
| `09-admin-topics-dark.png` | Admin Topics | 128 全量 |
| `10-admin-topic-drawer-dark.png` | Topic 抽屉 | 全部分区（容器内滚动）+ 配置 |
| `11-admin-groups-dark.png` | Admin 消费者组 | 24 全量 |
| `12-admin-group-drawer-dark.png` | 组抽屉 | 全部 Topic |
| `12b-admin-group-drawer-filter-dark.png` | 组抽屉 | 筛选单 Topic |
| `13-admin-add-cluster-dark.png` | 添加集群 | SASL_SSL 表单 |
| `14-admin-edit-cluster-dark.png` | 编辑集群 | 回填 |
| `15-admin-delete-cluster-dark.png` | 删除集群 | 只删本地配置 |
| `16-admin-consumption-all-dark.png` | Topic 消费情况 | 消费者组 + 全部 6 分区 |
| `17-admin-consumption-single-dark.png` | Topic 消费情况 | 单分区 |
| `18-admin-consumption-range-dark.png` | Topic 消费情况 | 自定义时间范围 |
| `19-admin-consumption-topn-dark.png` | Topic 消费情况 | 组切换 + Top 8 |
| `20-admin-consumption-showall-dark.png` | Topic 消费情况 | 显示全部 |

## 附录 B 术语

| 术语 | 含义 |
| --- | --- |
| 上报节点 | 运行业务 Kafka 程序、产出统计文件的机器，如 `node-1` |
| 业务快照 | 业务程序输出的一份 JSON，包含当天各 Topic 的累计 map（已确认）；解析器兼容增量 map |
| 累计模式 | `CUMULATIVE`，map 值是当天累计，插件做差后入库 |
| 增量模式 | `DELTA`，map 值就是区间增量，直接入库 |
| 主组 | 每个 Topic 默认用于 Lag 采集和展示的消费者组 |
| 窗口差额 | 选中时间窗口内“生产成功 - 消费成功”，不是 Kafka Lag |
| Log End Offset | 分区当前最新消息位点 |
| Committed Offset | 消费者组已提交的位点 |
| Lag | `Log End Offset - Committed Offset` |
| URP | Under Replicated Partitions，副本不足分区 |
| Admin 快照 | Admin 一次拉取并缓存的集群摘要数据，不含 Topic/Group 全量列表 |
| 游标 | 每个采集文件已成功入库的字节位置/文件指纹 |
