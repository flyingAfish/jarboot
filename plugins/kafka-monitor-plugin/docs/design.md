# Kafka 监控插件设计文档

| 项 | 内容 |
| --- | --- |
| 文档版本 | v0.4（口径定稿） |
| 日期 | 2026-12-07 |
| 插件目录 | `plugins/kafka-monitor-plugin` |
| 插件标识 | `kafka-monitor-plugin` |
| 页面入口 | `/{JARBOOT_HOME}/fe/kafka-monitor-plugin/index.html` |
| 接口前缀 | `/api/jarboot/plugin-kafka` |
| 原型 | `docs/prototype/index.html`，截图见 `docs/shots/`（原型与实测截图统一放一处） |
| 状态 | 已并入真实快照 JSON、MySQL 8.0、消费者组下拉、Admin 快照边界；剩余待确认项见第 16.1 节 |

> 说明：文档中的 `192.0.2.x` 为 RFC 5737 测试地址，`test.topic.*` 为测试 Topic；`127.0.0.1` 为本地回环，`__consumer_offsets` 为 Kafka 系统 Topic，保留原名。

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
6. **工程可落地**：配置可持久化、密码掩码、采集可恢复、查询有索引、异常可观测；只依赖现有 MySQL，不引入 Redis/ES/消息队列。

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
| D19 | `ｆｆ.user.active.summary` 已确认是**测试占位**；解析器原样保留并告警，不转半角、不合并 |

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
| C4 | 密码、私钥口令不能通过接口回显，且不能依赖外部密钥文件 | 只保存在本机 `config.json`；接口只返回 `******`；配置文件按最小权限保护 |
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
| 配置 | 读写 `config.json`、掩码、校验 | `PluginConfigStore`、`CredentialCodec` |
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

用户提供的业务样例：

```json
{
  "date": "2026-11-18",
  "updateTime": "2026-11-18 09:20:36",
  "updateTs": 1794964836688,
  "consumeSuccess": {
    "fun.user.active.summary": 2039,
    "ｆｆ.user.active.summary": 2039
  },
  "produceSuccess": {
    "fun.user.active.summary": 2039,
    "ｆｆ.user.active.summary": 2039
  },
  "produceFail": {}
}
```

一个对象展开为“Topic 数”条分钟记录；上例展开为 2 条。`produceFail` 与两张成功 map 完全同语义：都是当天累计；为空表示所有 Topic 的失败数为 0，不代表没有 Topic。

样例中的 `2039` 已确认是**当天累计值**；`ｆｆ.user.active.summary` 已确认是**测试占位**，不是真实 Kafka Topic 名。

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

- 原样保留，**不做全角转半角、不去空格、不转小写**；`ｆｆ.user.active.summary` 与 `fun.user.active.summary` 是两个不同键。
- 长度上限 249 字符；含控制字符、空字符串的键丢弃并计数。
- 样例里的全角键已确认是**测试占位**；解析器仍原样保留并记录 `INVALID_TOPIC_KEY` 告警，**不做全角转半角、不合并**。生产数据必须替换为合法 ASCII Topic，否则监控页能看到、Admin 页永远匹配不到。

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
| `password` | 密码，只保存在本机 `config.json` |
| `privateKeyPath` | 私钥路径（服务器本地路径） |
| `privateKeyPassphrase` | 私钥口令，只保存在本机 `config.json` |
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
  "host": "192.0.2.31",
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
- `authType=PASSWORD` 使用 `password`；`authType=PRIVATE_KEY` 使用 `privateKeyPath`，可选 `privateKeyPassphrase`；两类口令只保存在本机 `config.json`。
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
- 写入：临时文件 + `ATOMIC_MOVE`；插件不自动生成备份，需要回滚时由部署方提前备份。
- 数据库密码、目录密码、私钥口令和 Kafka 集群凭据统一以 `AES:` 前缀密文保存；配置文件的 AES 密钥是 `security.aesKey`，首次启动生成后固定，不依赖 `.cache/secretKey16`，也不接受 `KAFKA_MONITOR_DB_PASSWORD` 等环境变量覆盖。
- 后端加载配置后只在内存中解密：连 MySQL、SFTP 和 Kafka AdminClient 时才还原明文；接口只返回 `******`。集群凭据写 `kafka_cluster` 表前同样先 AES 加密。
- 旧密钥体系的 `AES:` 密文无法自动解密，升级后需在配置页重新填写一次凭据。

MySQL 配置块：

```json
{
  "database": {
    "host": "127.0.0.1",
    "port": 3306,
    "name": "jarboot_kafka_monitor",
    "username": "kafka_monitor",
    "password": "",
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

> 注意：凭据只保存在本机 `config.json`，把该文件拷到另一台机器时凭据会一起迁移；请通过文件系统权限限制读取，不要提交到 Git。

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
| Lag | `max(0, logEnd - committed)`；没有提交位点时**不写库、不伪造 0**，页面标“无提交位点” |
| 总 Lag | 该 Topic 在所选组下所有分区 Lag 之和 |
| 最大分区 Lag | 所有分区 Lag 的最大值及分区号 |
| 消费速率 | `Δcommitted / Δt`，与同组同分区上一个采集点比较，取不到上个点时为 0 |
| 分区状态 | `lag > 5000` 标“落后”，否则“正常”；阈值首版固定，后续可配置（P4） |

**Topic 消费情况必须绑定消费者组。** 同一个 Topic 可能被多个组消费，Lag 不同。设计上：

- 页面在 Topic 下拉旁增加“消费者组”下拉（已确认）；
- 默认选“该 Topic 的主组”（见 8.6）；
- 切换组时，趋势和分区进度都按新组查询；
- 若该组没有历史采集，显示“未纳入 Lag 采集”，提供“加入采集”入口（管理员）。

### 7.7 趋势与 Top N

- 时间范围：起止时间可选，支持 `00:00:00`–`23:59:59` 秒级；默认 `00:00:00` 至 `23:59:59`，即当天全天窗口。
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
      {"id": 1, "host": "192.0.2.11", "port": 9092, "rack": "az-a", "controller": true,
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
- 所有密码/口令只保存在本机 `config.json`，接口掩码。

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

**节点（数据源）维度**：

业务程序以高可用方式部署在两台机器上，两机共用同一个消费者组，Kafka 会在 rebalance 时把它们消费的分区互换。因此：

- 同一个 Topic + 同一个组的 Lag 是**组级**的，不会因为某台机器在消费而改变；页面按组查询即可拿到全量分区进度。
- 消费页保留“节点/数据源”维度，用于回答“这个分区当前被哪台机器消费、这台机器消费多少”。节点数据来自业务快照文件里的 `node`（或目录/主机标签），与 Lag 采集分开存储。
- 切节点后：KPI 的“消费速率/消费条数”按节点过滤；分区进度与延迟曲线仍按组展示（曲线不按节点拆分，避免 rebalance 造成断线）。
- 没有节点数据时（业务程序不上报 partitions）节点下拉只显示“全部节点”，不做假拆分。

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
| GET | `/stats/sources` | 目录运行状态（凭据掩码） |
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
| GET | `/config` | 全局配置（密码掩码） |
| PUT | `/config` | 修改扫描间隔（Lag 频率/模式请用 `/config/lag`）（管理员） |
| GET | `/config/lag` | 分区消费进度采集状态：enabled、intervalSeconds、mode、retentionDays、hourRetentionDays、running、nextRunAt、lastRunAt、lastAggregateAt、lastCleanupAt、lastError、lastRun、table{rows,lastPartitions,lastGroups,lastCollectTime,hourRows}、liveClusters、options |
| PUT | `/config/lag` | 修改抓取频率（30/60/120/300）、Lag 模式（PRIMARY_PER_TOPIC/ALL_ACTIVE）、保留天数；保存后立即重排下一轮，不重启 |
| GET | `/lag/status` | 采集器运行状态（与 `/config/lag` 同一状态源，供页面轮询） |
| POST | `/lag/collect` | 立即采集一次，返回 rows/clusters/samples/skipped/durationMs/errors；正在跑时返回 `busy=true` |
| GET | `/config/database` | MySQL 连接信息（密码掩码） |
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
    "firstTopic": "fun.user.active.summary",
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
| GET | `/admin/clusters/{id}/consumption/{topic}/trend?group=&from=&to=&partitions=&topN=&showAll=` | 消费延迟趋势 |
| POST | `/lag/collect` | 全局立即采集一次（只写插件数据库，不写 Kafka）；集群/组按当前配置选择 |

> `POST /lag/collect` 属于本地采集动作，不改变 Kafka 状态；仍需管理员权限并记录审计。它不按单个 Topic 触发，采集完由前端按当前 Topic/组过滤展示。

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
    {"memberId": "consumer-1-...", "clientId": "etl-1", "host": "/192.0.2.31",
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
  → 保存（密码写入本机 config.json）→ 立即扫描一次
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
调度线程 kafka-lag-1（单线程，不占用监控解析线程）
  启动 5s 后首跑 → 每 intervalSeconds（默认 60，可选 30/60/120/300）自调度
  → 只遍历 source_type = LIVE 的集群（DEMO 种子集群不采集）
  → AdminClient.listTopics(listInternal=false)
  → listConsumerGroups（5s 超时）
  → 按 Lag 模式选组：
      PRIMARY_PER_TOPIC 每个 Topic 取订阅它、且 SUM(lag) 最大的组
      ALL_ACTIVE        全部活跃组，按业务 Topic 过滤位点
  → 每个组 describeConsumerGroups（5s）推导订阅 Topic（3.6.1 无 subscribedTopics()）
  → listConsumerGroupOffsets（5s）
  → 逐分区取 log end offset：ListOffsetsResult.partitionResult(tp).get(1s × 分区数)
      不用 all()，避免单个离线分区把整批拖到 12s 超时
  → lag = max(0, logEnd - committed)，collect_time 按 interval 对齐
  → 批量写 kafka_partition_lag（500 行一批 INSERT IGNORE）
  组接口失败 / 无组 / 组无提交位点：只记 warning，不写 0 行
  → 每小时第 5 分钟把上一小时明细聚合进 kafka_partition_lag_hour
  → 每天 03:10 清理超过 retentionDays 的明细与超过 hourRetentionDays 的小时表
```

失败与降级：单集群失败不影响其他集群，错误记入 `kafka_plugin_meta.lag_last_run` 与配置接口 `lastError`；历史数据不删除。手动“立即采集”走同一采集器，重复触发返回 `busy=true`。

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
- 凭据：只保存在本机 `config.json`；日志、异常、接口响应全部掩码；前端不把密码写 localStorage。
- SFTP：默认严格 host key；私钥文件权限校验（POSIX 600）；禁止把私钥内容存 JSON。
- MySQL：独立最小权限账号，密码只保存在本机 `config.json`；连接串不回显密码；禁止 `LOAD DATA LOCAL INFILE`。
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
- [ ] MySQL 连接可配置、可测试；密码掩码；连不上时插件降级但不拖垮 Server。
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

> P0–P3 的实际验收结果与遗留限制见 §17「实施记录」。

---

## 15. 实施计划

| 阶段 | 内容 | 交付 |
| --- | --- | --- |
| P0 骨架 | pom、插件入口、MySQL 连接池/建表、配置存储、页面壳、`/status` | 可启动、可打开空页面 |
| P1 采集 | 本机/SFTP/挂载、快照解析、累计差/增量、游标、入库、概览/Topic API 与页面 | 监控主链路可用 |
| P2 Admin 基础 | 集群 CRUD、AdminClientPool、快照、Broker/Topic/Group 列表、Topic/Group 抽屉、消费者组下拉 | Admin 只读可用 |
| P3 消费与 Lag | Lag 采集、ALL_ACTIVE、分区进度、趋势、组选择、Top N、时间范围、保留清理 | 消费页完整 |
| P4 加固 | 权限/审计、容量保护、错误态、测试、打包、README、截图更新 | 可交付 |
| P5 文件采集 | 本机/SFTP 源、游标、快照解析、累计差入库、目录 CRUD/测试/同步接口 | 监控数据改为真实来源 |
| P6 配置页接线 | 目录卡/运行状态卡/添加弹窗接真实接口，启停/测试/同步/编辑/删除可用，概览采集 KPI 读真实汇总 | 采集配置可在页面上完成 |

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
| 全角/非法 Topic 键 | 监控页有、Admin 匹配不到 | 样例已确认是测试占位；解析器原样保留并记录 `INVALID_TOPIC_KEY` 告警，要求生产数据输出合法 ASCII Topic |
| SFTP 网络抖动 | 采集延迟 | 游标、退避、断点续读、状态可见 |
| Kafka 版本差异 | 部分 API 不支持 | 以 2.6 为基线，启动时探测，降级字段显示 `—` |
| 两台机器 rebalance 重叠 | 集群合计短暂偏大 | 文档说明；不做分区级去重，Admin 分区 Lag 为准 |
| 密码迁移 | 换机后无法解密 | 文档明确重新输入；配置备份不含可用密钥 |

---

## 17. 实施记录（P0–P10）

### 17.1 已落地能力

| 阶段 | 状态 | 实测结论 |
| --- | --- | --- |
| P0 骨架 | 完成 | Jarboot 3.4.0 插件可加载，9899 正常；MySQL 5.5.49 建表 v4 通过 |
| P1 采集 | 页面与查询完成、文件采集待做（2026-12-08 更正） | 当时只有监控页/查询与 mock 种子，`SourceScanner`/`SftpFileSource`/`SnapshotParser` 与游标表均未实现；真实文件采集在 P5 补齐 |
| P2 Admin | 完成 | hadoop02 实测 3 brokers / 14 topics / 107 partitions；Topic 抽屉懒加载；集群增删改、测试连接可用 |
| P3 消费与 Lag | 完成 | 采集器按 60 秒真实抓取并写 `kafka_partition_lag`；消费页分区进度/趋势/组选择/节点/Top N/显示全部/时间范围均可用；配置页采集卡片可编辑并立即重排 |
| P4 加固 | 完成 | 写接口挂权限+审计（实测审计记录落库）；`/status` 与 `/config/lag` 返回容量水位；ALL_ACTIVE 超阈值 4005 二次确认；趋势查询 7 天/128 分区护栏；MySQL 降级 30 秒自愈；9 个单测通过 |
| P5 文件采集 | 完成（2026-12-08） | 本机目录与 SFTP（JSch）读文件、游标续读、快照解析、累计差入库、目录 CRUD/测试连接/手动同步/立即刷新接口全部实现；hadoop01 SFTP 实测通过，15 个单测通过。详见 §17.7 |
| P6 配置页接线 | 完成（2026-12-08） | 目录卡、运行状态卡、添加/编辑弹窗全部改为真实接口；测试连接/立即同步/编辑/启停/删除可用；概览第 4 张 KPI 读 `/stats/sources` 汇总。详见 §17.8 |
| P7 业务目录与列表 | 完成（2026-12-09） | 六目录 54 文件、15.2 万分钟行入库；Admin 列表全量翻页、轻字段、抽屉缓存与 60 秒刷新不打扰。详见 §17.9、§17.10 |
| P8 指标口径 | 完成（2026-12-09） | 窗口累计/均速/真实环比、逐分钟失败与延迟、缺口断线、延迟横幅、批量 LEO、游标 7 天清理。详见 §17.11 |
| P9 真实数据 | 完成（2026-12-09） | 六目录 54 文件补到 20:57；清理演示节点/Topic/集群；页面锚点、最后更新、默认 Topic 全部切真实数据。详见 §17.12 |
| P10 Topic 明细与曲线交互 | 完成（2026-12-09） | 分钟明细显示窗口内全部 60 分钟并可滚动；新增累计生产/累计消费两列；曲线圆点与提示框跟随鼠标；资源版本号避免旧缓存。详见 §17.13 |

### 17.2 验证方法与结果

- 采集链路：`Lag 采集完成 mode=PRIMARY_PER_TOPIC clusters=1 groups=0 partitions=0 rows=0 cost=485ms`，`hadoop02` 的消费者组接口已不再超时（早期 broker-1 `advertised.listeners=localhost` 的问题已消失）。
- 有数据链路：临时向 `kafka_partition_lag` 写入 4 分区 × 6 分钟点后，`/partitions` 返回 4 行进度，`/trend` 返回 4 条 series，页面 KPI 与曲线正常；验证后临时行已删除（当前该集群 0 行，页面显示“无提交位点”空态）。
- 单分区：`?cpartition=2` 只画 P2 一条曲线，标题提示“仅看 P2”。
- 全部分区：`?showAll=1` 画全部曲线；DEMO 集群 48 分区实测 48 条曲线、图例 `P0…P7 +40`。
- 配置接口：`PUT /config/lag`（120 秒 + ALL_ACTIVE → 60 秒 + PRIMARY_PER_TOPIC）立即改 `nextRunAt`；`POST /lag/collect` 单次返回 `durationMs/rows/errors`，重复触发有 `busy` 保护。
- 空态：删除数据后消费页显示“该 Topic 还没有 Lag 采集数据”，说明“没有提交位点时采集会跳过，而不是写入 0”，并给“立即采集一次”入口。

### 17.2.1 真实 Kafka 数据联调（2026-12-08）

- 测试 Topic：`it-lag-topic`（4 分区、RF 1，由联调脚本创建，`retention.ms=1h`）。
- 负载脚本：生产 20 条/秒；`test_group_live` 组内 2 个消费者（模拟双机 HA 部署），每条 150ms、手动提交位点。
- 结果：采集器每 60 秒写入 4 个分区，单次 4 行；消费页 KPI 总 Lag 13,605 条、消费速率 9 条/秒、最大分区 Lag 4,326（P1），分区进度 4 行，趋势 4 条曲线、22 个采样点（P0 从 19:59 起、P1 从 20:03 起，缺失点断线不插值）。
- 修复的缺陷：各分区采样点数量不一致时，原实现按第一条序列长度取末点导致 `undefined`，整张图渲染中断；改为按时间戳并集对齐、缺失点画断点，单分区面积填充与末端数值保持不变。
- 修复的缺陷：消费者组列表/详情的 Lag 全为 0。批次 2 的快照为避开离线分区阻塞，只按 Topic 预置 `logEnds` 的分区键、值留空；`buildGroups` 原来只判断“键不存在”，所以永远不触发补取，计算时 `logEnd` 取 0。改为按“值为空”判定，并只对该组位点涉及的分区逐个（单分区超时 1 秒起）调用 `listOffsets(latest)` 补取，既补齐数据又不会被单个离线分区拖住整张快照。实测组列表“总 LAG”与消费页“总 Lag”一致（19,171 条量级）。
- 修复的缺陷：组详情抽屉里 Member ID / Client ID 两列长文本互相覆盖（`white-space: nowrap` + 定宽列）。为这两个单元格加 `break` 样式（`word-break: break-all`），并把成员 Host 的前导 `/`（消费端上报格式 `/192.0.2.1`）去掉。
- 集群侧问题：见 17.3 第 5 条（`__consumer_offsets` 17 个分区副本在已下线 broker 3）。该问题已于同日修复，修复后改用用户指定的 `test_group` 复测：2 成员、协调器 broker-1、4 个分区 Lag 均在 2 万条量级、单次采集写入 4 行，消费者组列表与消费页数字一致（总 Lag 8 万+）。

### 17.3 当前限制

1. **hadoop02 原本 0 个消费者组**，联调期间由负载脚本创建了 `test_group_live`（2 个消费者）用于验证；脚本停止后该组会变为 Empty，Lag 采集随之产出 0 行并显示空态。真实环境下业务程序启动后自然会产生组，无需改代码。
2. `ALL_ACTIVE` 仅在 0 组环境验证了“无组时降级”，多组场景需在有多个活跃组的集群上复测。
3. 本机 MySQL 5.5.49 与目标 8.0 有差异，SQL 全部按 5.5 兼容写法，8.0 上同样可执行。
4. 分区“落后/正常”阈值仍固定 5000，配置化放到 P4。
5. ~~**hadoop02 的 `__consumer_offsets` 有 17 个分区（0/3/6/…/48）的唯一副本挂在已下线的 broker 3 上**，这些分区 leader=-1。Kafka 按 `abs(groupId.hashCode()) % 50` 选协调器分区，命中这 17 个分区的组名会收到 `COORDINATOR_NOT_AVAILABLE(15)`，表现为“组永远建不起来”。`test_group` 正好哈希到 P12，所以在本集群暂不可用；`test_group_live` 哈希到 P35（健康），用它完成了真实数据验证。~~
   **已修复（2026-12-08）**，现状：`__consumer_offsets` 50 个分区全部有 leader（P12 → broker 1，P24 → broker 2，P0/P36/P45/P18/P27/P9 → broker 0 等），`test_group` 已能正常创建并被采集覆盖。
   - 修复过程与踩坑（复盘价值高，老版本集群同类问题可照此处理）：
     1. `kafka-reassign-partitions.sh --execute` 能启动（`Successfully started reassignment`），但**永远停在 `still in progress`**。原因：控制器内存里还留着 broker 3 的分区状态（`leader=3, isr=[3]`），新副本要“从 leader 追平”，而 leader 已不存在 → 永不完成。日志特征：`0/1 replicas have caught up with the leader for partition [__consumer_offsets,42] being reassigned. Replica(s) 2 still need to catch up`。
     2. 中止卡住的重分配：删除 ZooKeeper 节点 `/admin/reassign_partitions`。
     3. 改元数据：把 `/brokers/topics/__consumer_offsets` 里这 17 个分区的 `replicas` 改成只含存活 broker（轮转 0/1/2），并删除它们过期的 `/partitions/<n>/state` 节点；随后 `kafka-preferred-replica-election.sh` 仍无法选出 leader（控制器用的是内存里的旧 ISR）。
     4. 最终生效动作：**重启当时的控制器所在 broker（broker 2 / hadoop03）**，触发控制器重新选举并从 ZK 重建状态，`triggerOnlinePartitionStateChange` 才为这些分区选出 leader。重启后 `kafka-topics.sh --describe` 中 `Leader: none` 由 17 个降为 0。
   - 数据影响：这 17 个分区原本就无可读数据，重建空副本后其上的历史消费位点丢失（这些组本来就建不起来，无实际损失）。
   - 长期建议：把这 17 个分区补到 RF=3（`offsets.topic.replication.factor` 需要重建该 Topic 才能生效），避免单副本单点；或恢复 broker id=3。
   - 插件侧无需改动：协调器恢复后，`test_group` 自然出现在消费者组列表并被 Lag 采集覆盖（实测 2 成员、总 Lag 8 万+、单次采集 4 行）。

### 17.4 消费页数据来源

- 分区进度：`kafka_partition_lag` 中该集群 + 该组 + 该 Topic 的**最近一次采集**。
- 趋势：同一表按时间窗口与分区过滤，`topN=8` + `showAll` 由后端限制条数，前端只负责画。
- 不用 Admin 实时接口喂曲线，避免每次开页面压 Kafka；Admin 只负责元数据（分区数、RF）与快照。

### 17.5 P4 加固实施记录（2026-12-08）

**权限与审计**

- 7 个写接口（新增/编辑/删除集群、测试集群连接、修改 Lag 配置、手动采集、修改 MySQL 连接、重建表）加 `@PrivilegeCheck("KAFKA_MONITOR_ADMIN")`，并加 `@EnableAuditLog`（涉及密码/连接串的两个接口用 `show_param = false` 不记录参数）。
- 实测：登录后 `POST /lag/collect` → `GET /api/jarboot/auditLog?page=0&limit=3` 返回 `operation=手动执行Lag采集`、`username=jarboot`、`remoteIp=127.0.0.1`；`PUT /config/lag` 同样落库为 `修改Lag采集配置`。说明插件 Controller 在宿主切面代理范围内，无需插件侧另做审计。
- 权限校验的实际拦截效果**未能证伪**：当前唯一账号 `jarboot` 是 `ROLE_SYS`，`CustomAspect` 对 `AuthConst.SYS_ROLE` 直接放行。非 SYS 账号需先在 Jarboot 角色里配置 `KAFKA_MONITOR_ADMIN` 权限码（见 17.6 待确认项）。

**容量保护**

- 新增 `collect/CapacityEstimator`（纯函数）：`rowsPerDay(partitions, interval)`、`rowsInWindow(partitions, interval, days)`、`level(rows)`（1e7 警告 / 5e7 危险）、`allActiveNeedsConfirm(partitions, interval)`（7 天 ≥ 1e8 行）。
- 容量基数改为「**最近一轮实际写入的分区数**」（`WHERE collect_time = (SELECT MAX(collect_time) ...)`），不用历史累计的 `COUNT(DISTINCT ...)`：后者会随采集轮数无限增长，把估算顶高（实测两种口径 854 vs 4 分区，7 天估算 860 万 vs 4 万行）。
- `GET /status` 与 `GET /config/lag` 都返回 `capacity` 块：`partitions / intervalSeconds / retentionDays / lagRows / lagHourRows / rowsPerDay / rowsInWindow / level / warnRows / dangerRows / allActiveConfirmRows`。页面「采集配置 → 分区消费进度采集」新增「容量预估」一行，显示 `OK · 5,768 行/天 · 7 天 40,320 行`，危险级别标红。
- `PUT /config/lag` 在切 `ALL_ACTIVE` 且未带 `confirm=true` 时先估算，超阈值抛 `JarbootException(4005)`；前端 `apiSend` 把 `errorCode` 挂到 Error 上，`saveLagConfig` 捕获 4005 → `confirm()` 弹窗 → 带 `confirm: true` 重发，用户取消则回退下拉框。
- 实测：当前 4 分区、60 秒的估算为 5,760 行/天、7 天 40,320 行，远低于 1 亿阈值，所以 `ALL_ACTIVE` 切换不做拦截直接生效（`PUT` 两次往返验证 `mode` 生效与回切）。**4005 分支未在真实流量下触发**（需约 9,921 个采集分区），由单测 `allActiveNeedsConfirm(9_000)=false / (9_921)=true` 覆盖阈值边界。

**查询护栏**

- 新增 `query/LagQueryGuards`：`MAX_SPAN_MS = 7 天`、`MAX_PARTITIONS = 128`；`normalizeSpan` 排序后校验跨度，`checkPartitionCount` 校验曲线条数，超限抛 `IllegalArgumentException`，`AdminQueryService.trend` 分别转成 `JarbootException(4002/4003)`。

**降级与自愈**

- `KafkaDataSourceProvider` 在 `onReady()` 里注册 `kafka-monitor-db-retry` 守护线程，每 30 秒检查一次，`isReady()` 为假时重连并打印 `lastError`；`destroy()` 里 `shutdownNow()`。
- 实测：运行时 `jcmd Thread.print` 可见 `"kafka-monitor-db-retry" daemon ... waiting on condition`，调度确实挂上；真实断库未做停机演练。
- `PUT /config/database` 本身是「连不上就回滚旧配置并重连」的实现，连接失败返回 `5108` 且不会把坏配置留在文件里。

**单测**

- `CapacityEstimatorTest`（4 例）：`rowsPerDay/rowsInWindow` 口径、`level` 三档边界、`allActiveNeedsConfirm` 阈值两侧。
- `LagQueryGuardsTest`（5 例）：排序、恰好 7 天通过、7 天 +1ms 拒绝、128 分区通过、129 分区拒绝。
- `mvn -pl plugins/kafka-monitor-plugin -am test -Dtest=CapacityEstimatorTest,LagQueryGuardsTest -Dsurefire.failIfNoSpecifiedTests=false`：`Tests run: 9, Failures: 0, Errors: 0`。

**同步修复的编译问题**

- `KafkaDataSourceProvider` 的 `retryExecutor` 字段、`TimeUnit` 引用、`destroy()` 关闭、重试日志文案齐备；`AdminQueryService.capacity()` 由 `private` 改为 `public` 供 `/config/lag` 复用，避免两处口径。

**截图归档**

- `docs/shots/p4-config.png`：采集配置页，含「容量预估」`OK · 5,768 行/天 · 7 天 40,320 行`。
- `docs/shots/p4-monitor-overview.png`：监控概览（真实 MySQL 数据）。
- `docs/shots/lag-consumption-real.png` / `lag-group-detail-real.png`：`test_group` 真实流量下的消费页与组详情抽屉。
- `docs/shots/admin-overview-real.png` / `admin-topic-drawer-real.png`：hadoop02 真实集群快照与 Topic 抽屉。
- `docs/shots/` 统一存放两套截图：原型阶段 `01-overview-dark.png` … `20-admin-consumption-showall-dark.png`、`dev-*.png`，实测阶段 `p4-*.png`、`admin-*-real.png`、`lag-*-real.png`。原 `docs/prototype/shots/` 已合并进来并删除，避免同一件事两个目录。

### 17.6 待确认与未覆盖

1. **权限码归属**：写接口用的是新权限码 `KAFKA_MONITOR_ADMIN`。非 `ROLE_SYS` 用户要在 Jarboot 角色里显式配置该权限码才能看到写操作；也可以改成复用既有权限码（如 `SERVICES_MGR`）以免多一个码要维护——需要你拍板。
2. **4005 未在真实流量下触发**：按阈值需约 9,921 个采集分区才会命中，当前测试集群只有 4 个分区。分支逻辑由单测覆盖，如需真实验证要临时灌入约 1 万行 `kafka_partition_lag`。
3. **断库自愈未停机演练**：只验证了重试线程已注册（`jcmd` 可见守护线程）。真实演练需停 MySQL 观察 30 秒重连与页面降级提示。
4. 分区「落后/正常」阈值仍固定 5000，未配置化（原 P4 计划项，优先级低，未做）。

### 17.7 P5 文件采集实施记录（2026-12-08）

**新增代码**

| 文件 | 作用 |
| --- | --- |
| `collect/FileEntry`、`collect/FileSource` | 采集源抽象：只暴露 `list()` / `open()`，源本身不存状态 |
| `collect/LocalFileSource` | 本机目录与共享挂载，`Files.walk` 深度 1 或 3，跳过 `.` 开头与 `.tmp/.part`，按 `mtime`、`path` 排序 |
| `collect/SftpFileSource` | JSch（`com.github.mwiede:jsch:0.2.20`）实现，每次操作独立 Session，读流关闭时连带释放 channel/session；支持密码与私钥、`STRICT/ACCEPT_NEW/OFF` 主机校验 |
| `parse/SnapshotParser`、`parse/Snapshot`、`parse/TopicSample` | AUTO/SNAPSHOT_JSON/JSONL 三种格式；单对象、数组、追加行；消费完整行、尾部半行留给下一轮 |
| `collect/IngestRepository` | 分钟行、`counter_state`、`file_cursor` 同一事务提交；`INSERT … ON DUPLICATE KEY UPDATE produced=produced+VALUES(produced)` 支持同分钟多快照累加 |
| `collect/SourceScanner` | 扫描线程 `kafka-scan-1`，tick 2 秒、按目录 `effectiveInterval` 节流；游标续读、指纹（前 4KB SHA-256）发现覆盖、连续失败 5 次置 ERROR、认证失败置 AUTH_FAILED 不再自动重试 |
| `collect/DirectoryService` | 目录 CRUD、启停、连接测试、手动同步、状态汇总；密码保存到本机 config.json、返回页面统一 `******` |
| `store/PluginTransactions`、`KafkaDataSourceProvider.dataSource()` | 因连接池会被整体替换，事务模板按当前 HikariDataSource 临时构造，不缓存 |

**新增接口**

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/directories` | 目录列表（含运行态）+ 扫描间隔 + 汇总 |
| POST | `/directories` | 新增，默认 `enabled=false`，测试通过后再启用 |
| PUT | `/directories/{id}` | 部分更新，`password=******` 表示沿用旧密码 |
| DELETE | `/directories/{id}` | 只删配置，历史数据与游标保留 |
| POST | `/directories/{id}/enable` | `{enabled:true/false}` |
| POST | `/directories/{id}/test` | 三步校验：列目录 → 读最近一个文件 → 至少解析出 1 条合法记录 |
| POST | `/directories/{id}/sync` | 忽略间隔立即扫一次，返回 files/inserted/failed/error |
| GET | `/stats/sources` | 目录汇总 + 明细，供配置页顶栏 |
| POST | `/stats/refresh` | 重扫全部启用目录（页面“立即刷新”） |
| PUT | `/config` | 全局扫描间隔 3/5/15/30/60 秒、`seedMockOnEmpty` |

写接口统一 `@PrivilegeCheck("KAFKA_MONITOR_ADMIN")` + `@EnableAuditLog`（目录类接口 `show_param=false`，不把密码写进审计）。`GET /status` 增加 `sources` 汇总块。

**实测（hadoop01 SFTP，真实链路）**

1. 在 `/root/kafka-monitor-test/2026-12-08.json` 写一份快照（`updateTs=09:20`，`yyy` 生产 2000、消费 1800；`ff` 生产 1500、消费 1400）。
2. `POST /directories` 建 SFTP 目录（`nodeId=node-hadoop01`、`192.0.2.50:22`、`root`、`/root/kafka-monitor-test`、`*.json`、`CUMULATIVE`、15 秒），`POST /test` 返回 `ok=true`、`snapshots=1`。
3. 首次 `sync`：`inserted=0` —— 首次见到 `(node,topic,date)` 只建基线，符合设计。
4. 把文件覆盖成两条快照（09:20 原值 + 09:22 生产 2500/1800、消费 2100/1650、`yyy` 失败 3）。15 秒内扫描线程自动发现指纹变化、`offset` 归零重读，`updateTs` 去重后写入 09:22 一分钟行。
5. 查库：`kafka_topic_minute` 中 `node-hadoop01` 两行 —— `yyy` 500/300/3、`ff` 300/250/0，与累计差一致；`/stats/topics/{topic}/minutes?node=node-hadoop01`、`/stats/overview?node=node-hadoop01` 都能读到这批数据（KPI 800/550、1 个分钟点、2 个 Topic），节点下拉自动出现 `node-hadoop01`。
6. 本地目录同链路也跑通（`src-a7c178d8`，`LOCAL` 类型），验证后两个联调目录与其测试数据已删除。

**过程中修掉的两个真实缺陷**

- **JSch 没被打进插件 jar**：`pom.xml` 的 shade `artifactSet` 只包含 `mysql-connector-j` 与 `kafka-clients`，首次调用 `/test` 直接 `NoClassDefFoundError: com/jcraft/jsch/JSch`。已把 `com.github.mwiede:jsch` 加入 includes。
- **配置重启后丢光**：`PluginConfig.Source.isLocal()` 会被 Jackson 当属性序列化成 `"local"`，而 `PluginConfigStore` 用的裸 `ObjectMapper` 默认 `FAIL_ON_UNKNOWN_PROPERTIES=true`，重启读取时解析失败 → 静默退回默认值，目录列表变空、数据库用户名回到默认值。已给 `isLocal()` 加 `@JsonIgnore`，并把 store 的 mapper 设为忽略未知字段（兼容旧文件里已写入的 `local`）。

**单测**

- 新增 `parse/SnapshotParserTest` 6 例：数组两快照、追加行 + 坏行 + 尾部半行不消费、内部/空 Topic 丢弃、旧格式单行、`updateTs` 超前丢弃、全角键原样保留。
- 命令 `mvn -pl plugins/kafka-monitor-plugin -am test -Dtest=SnapshotParserTest,CapacityEstimatorTest,LagQueryGuardsTest -Dsurefire.failIfNoSpecifiedTests=false`：`Tests run: 15, Failures: 0, Errors: 0`。

**取舍与限制**

- `kafka_collect_run` 只在「有写入或出错」时记录，避免每 5 秒扫描都落一行（联调时 2 个目录 2 分钟产生 83 行空记录）。扫描状态仍以 `/stats/sources` 的内存运行态为主。
- 游标按 `SHA-256(filePath)` 保存完整路径（最长 1024），文件删除后保留 7 天的清理任务尚未实现，属 P8 范围。
- 单文件上限、单快照 10000 Topic、超前 10 分钟丢弃均已实现；坏行与非法键计数只进运行态与 `last_error`，没有单独的告警表。
- SFTP 主机指纹目前只支持 `STRICT`（读 known_hosts）与 `ACCEPT_NEW`（不校验），`ACCEPT_NEW` 不会把新指纹写回 known_hosts，生产建议配置 `knownHostsPath`。
- 采集配置页已从原型硬编码改为真实接口（P6），见 §17.8。

### 17.8 P6 采集配置页接线实施记录（2026-12-08）

**改动文件**

| 文件 | 改动 |
| --- | --- |
| `page/index.html` | 采集配置页左侧改为 `#dir-list` 动态容器 + 汇总头 `#dir-summary`/`#dir-state`；右侧“采集运行状态”卡改为扫描间隔下拉（3/5/15/30/60 秒）与真实指标；添加目录弹窗补齐名称、nodeId、三种采集方式、SFTP 凭据、扫描间隔、格式/计数语义，footer 增加“测试连接”（仅编辑态显示） |
| `page/assets/app.js` | 新增目录模块：`loadDirectories`、`renderDirectories`、`dirCard`、`renderSourceSummary`、`openDirModal`、`saveDirectory`、`runDirTest`、启停/同步/删除事件；`showView('config')` 进入时加载并启动 15 秒刷新，离开时停止；`?dialog=add` 走 `openDirModal('create')`；概览第 4 张 KPI 改为读汇总（异常数/监听数/延迟），无目录显示“未配置” |
| `page/assets/app.css` | `.dir-meta` 允许换行、`.dir-ops` 按钮行、`.btn[hidden]` 强制隐藏、采集模式三列布局 |

**页面行为**

- 目录卡数据来自 `GET /stats/sources`（汇总 + items），页面可见期间每 15 秒刷新一次；离开采集配置页即停止轮询。
- 卡片内操作：`测试连接`→`POST /directories/{id}/test`（结果写卡片下方反馈）；`立即同步`→`POST /directories/{id}/sync`（显示“N 个文件、写入 M 行”并刷新卡片）；启停→`POST /directories/{id}/enable`；删除→`DELETE`（二次确认，提示保留历史数据与游标）；编辑→回填弹窗后 `PUT /directories/{id}`。
- 新增目录默认暂停；密码/私钥口令留空表示沿用旧值（新建时必须填），SFTP 与 LOCAL/MOUNT 的字段按类型自动隐藏。
- 全局扫描间隔下拉直接 `PUT /config`，改完提示“下一轮扫描生效”；“立即刷新”走 `POST /stats/refresh` 并显示重扫结果。

**实测（本机 LOCAL 目录，真实链路）**

1. 建 `p6-files/2026-12-08.json`（09:20 快照），`POST /directories` 建 LOCAL 目录（`nodeId=node-local-p6`、5 秒、CUMULATIVE）。
2. `POST /test` → `ok=true`，步骤为“列目录 1 个文件 → 读取成功 → 解析快照 1 个”；`POST /enable` 启用。
3. 首次 `sync` `inserted=0`（只建基线）；把文件写成 09:20 + 09:22 两条快照后再同步 → `inserted=2`，`/stats/topics/fun.user.active.summary/minutes?node=node-local-p6` 读到 09:22 的 400/300。
4. 页面点“立即同步”出现绿色反馈并刷新卡片；右卡“本轮入库 2 行、最近成功 23:21”与卡片“入库 2 条、文件 1、失败 0”一致。
5. 点编辑图标，弹窗标题变“编辑监控目录”，名称/nodeId/路径/扫描间隔回填，LOCAL 下主机与密码字段隐藏，footer 出现“测试连接”。
6. 删除目录后页面回到空态：汇总“还没有配置监控目录”，右卡“未配置”，概览采集 KPI 显示“未配置”。联调目录、分钟行、游标与运行记录已清理。

**过程中修掉的缺陷**

- **整文件 JSON 数组增长后新快照被静默丢弃**：游标按字节偏移续读，文件从 2 条快照整体重写成 3 条时，尾巴从 `,` 开始不是合法 JSON，解析 0 条却仍把游标推到文件末尾，后续 09:24 数据丢失。修复：`offset>0` 且本轮 `snapshots/samples` 均为空时回退整文件解析（重复数据靠 `updateTs` 去重）。实测 09:24、09:26、09:28 三个快照在自动扫描下全部补入，分钟行与累计差一致。
- **`hidden` 被按钮样式覆盖**：`.btn { display:inline-flex }` 优先级高于 `[hidden]`，新建弹窗误显示“测试连接”。已加 `.btn[hidden] { display:none !important }`；同时修正切换采集方式后密码字段复现的问题（`syncDirAuth` 叠加类型判断）。

**截图**

`docs/shots/p6-config.png`（真实目录卡 + 运行状态）、`docs/shots/p6-dialog.png`（新增弹窗）、`docs/shots/p6-edit.png`（编辑回填）、`docs/shots/p6-config-empty.png`（空态）。

**限制**

- 页面 15 秒轮询只刷新展示，不改变扫描线程节奏；目录运行态存内存，重启后 `files/inserted` 归零，已入库数据不受影响。
- 采集运行状态卡的“解析失败”为运行态累计值，重启清零；历史失败以 `kafka_collect_run.last_error` 为准。

---

### 17.9 P7 真实业务目录接入验收（2026-12-09）

**目标**：按生产侧真实产物形态（每台机器、每类业务目录、每天一个 JSONL）验证“配置目录 → 生成数据 → 自动采集 → 页面按节点验收”完整链路，不新增接口。

**接入拓扑**

| 主机 | nodeId | 监控目录 | Topic 前缀 |
| --- | --- | --- | --- |
| hadoop02 `192.0.2.51` | `node-hadoop02` | `/opt/jarboot/workspace/syncho_ydf_stat`、`syncho_gtt_stat`、`syncho_hhy_stat` | `ydf` / `gtt` / `hhy` |
| hadoop03 `192.0.2.52` | `node-hadoop03` | 同上 | 同上 |

六个目录均为 `SFTP`、`root`、`glob=*.jsonl`、`format=JSONL`、`counterMode=CUMULATIVE`、`scanIntervalSec=15`；两台机器同名目录内容不同，模拟同一消费者组在两台机器上被再均衡后各消费不同分区。

**数据形态**

- 文件名 `2026-12-01.jsonl` … `2026-12-09.jsonl`，一行一个快照，字段与业务上报一致：`date`、`updateTime`、`updateTs`、`consumeSuccess`、`produceSuccess`、`produceFail`。
- 每天 00:00 起每分钟一条；12-01～12-08 各 1440 条，12-09 生成到当天当前分钟。六个目录共 54 个文件、约 23 MB、15.2 万分钟行。
- 累计语义：每天 00:00 全部归零作为基线；`consumeSuccess` 每分钟取 `produced × 86%–95%`（小数进位累加），保证低流量 Topic 也有约 10% 稳定滞后，不会因取整出现 50% 假滞后；`produceFail` 稀疏累加。
- 三个前缀的流量系数不同（ydf 1.0 / gtt 0.78 / hhy 0.55），hadoop03 整体约为 hadoop02 的 1.18 倍，便于在页面上区分节点与 Topic。

**实测结果**

1. 六个目录 `POST /test` 均 `ok=true`、识别 9 个文件；启用后由扫描线程自动全量入库，无需手工 `sync`。
2. 入库核对：`node-hadoop02` 与 `node-hadoop03` 各 6 个 Topic、76,206 行；累计生产 961,531 / 1,198,122，累计消费 869,966 / 1,084,109（滞后约 9.5%）。
3. `/stats/overview?node=node-hadoop02` 与 `node-hadoop03` 返回各自的 KPI 与 60 点曲线；`all` 为两台汇总；页面“近 1 小时”分别显示 4,677 与 5,638 条生产，量级关系与生成系数一致。
4. Topic 明细页按节点下钻正常：`test.topic.ydf.maul` 单节点窗口生产 1,885、消费 1,694、滞后 191，分钟表逐分钟消费与“消费延迟”列同步递增。
5. 采集配置页 6 张目录卡全部“监听中”、54 个文件、失败 0；概览第 4 张 KPI 显示“6 个目录监听中”。

**过程中修掉的缺陷（页面侧）**

- **节点下拉写死 node-1/node-2**：`bootstrap` 新增的节点无法选择。改为进入页面与每次 `reloadBootstrap` 后按 `DATA.nodes` 重建 `[data-node-select]` 的选项，并让 `reloadBootstrap` 同步刷新 `NODES/TOPICS/NODE_SPLIT` 引用（此前只换 `DATA`，引用仍是旧对象）。
- **无节点拆分数据的 Topic 触发整页异常**：`consumeShare` 直接取 `NODE_SPLIT[topic]` 后索引 `[0]`，遇到只来自文件源、未上报分区归属的 Topic 抛 `undefined`，导致选中真实节点后 KPI 与曲线整块空白。改为缺失或全零时返回 0，且非内置节点直接返回 0。
- **真实节点的 KPI 副标题显示“占全部节点 0.0%”**：节点级真实数据没有分区拆分，改为显示“落后生产 N 条”；Topic 分钟表最后一列在真实节点下由“消费占比”切换为“消费延迟”。
- **Topic 头部分区数显示“0 分区”**：业务不上报 partitions，改为“分区未上报”。
- **节点分布条对真实节点无意义**：选中 hadoop02/03 时隐藏该条，避免出现 node-1/node-2 的示例占比。

**采集侧注意点**

- 目录启用后扫描线程会立即开始解析，若同时对同一目录手工 `POST /sync`，两条链路会并发写同一批分钟行，出现消费增量忽大忽小甚至为 0（本次调试中实际出现）。验收时按“先停用 → 清空 `kafka_topic_minute`/`kafka_counter_state`/`kafka_file_cursor` → 上传文件 → 只启用不手工同步”的顺序执行，数据即一致。
- 目录卡“本轮入库 0 条”是运行态计数，文件无新增字节时为 0，不代表历史入库量；历史以 `/stats/sources.inserted` 为准。

**截图**

`docs/shots/p7-overview-node.png`（概览 · hadoop02 节点视角）、`docs/shots/p7-topic-node.png`（Topic 明细 · 单节点逐分钟）、`docs/shots/p7-config.png`（六个业务目录）。

**限制**

- 目录卡“入库 0 条 / 文件 9”不区分“本轮新增”与“历史累计”，后续可在卡片上同时展示累计入库。
- 节点分布条仍只服务内置示例节点；真实多机分布需按节点逐个请求 `overview` 汇总，未在 P7 展开。

### 17.10 P7 Admin 列表轻字段与抽屉缓存（2026-12-09）

**目标**：快照边界不动（仍是一次性全模型 + 60 秒 TTL + 单飞），只把列表侧做到“全量、轻字段、刷新不打扰”。方案与成本模型见 `docs/p7-admin-snapshot-and-list-performance.md`。

**改动（仅前端 `page/assets/app.js`）**

- **全量下拉不再截断**：新增 `fetchAdminAll()`，按 `total` 以 `pageSize=500` 翻页累加（上限 8 页），替代原来固定 `page=1` 的单次请求；Topic 与消费者组都走该函数。
- **列表去掉“大小”列**：快照不取 LEO，`size` 恒为 “—”，Topic 表由 8 列减为 7 列（Topic/分区/副本/保留/清理策略/状态/箭头）；抽屉第三张 KPI 由“占用空间”改为“状态”，头部只留“保留”。
- **60 秒刷新不打扰操作**：重绘前保存搜索词、仅看异常开关、表格滚动位置，重绘后还原；刷新改为 `refresh=false`（走 60 秒缓存），强制重建只留给进入页面/切集群。
- **输入防抖**：Topic / 消费者组搜索均 120 ms 防抖；消费者组搜索此前只有输入框没有过滤逻辑，本次补 `filterGroupRows()` 并加 `id=admin-group-shown` 计数。
- **抽屉缓存与防串**：Topic / Group 详情按 `cluster|kind|name` 缓存 60 秒，快照生效时整体失效；`adminDrawerSeq` 递增序号 + 关闭时自增，丢弃过期回调，避免快速切行时旧响应覆盖新内容。

**实测（本机 9899，hadoop02 15 Topic / 2 组）**

| 场景 | 结果 |
| --- | --- |
| Topics 表头 | `Topic/分区/副本/保留/清理策略/状态` 共 7 列，15 行，计数 `15 / 15` |
| 搜索后等一轮 60 秒刷新 | 搜索词 `user` 保留，过滤结果 `0 / 15` 保留，表头未重置 |
| Topic 抽屉首次打开 | 27 行（3 分区 + 配置），正常 |
| 关闭后 200 ms 内重开同一 Topic | 27 行已渲染（命中缓存，无网络等待） |
| 消费者组抽屉 | `test_group`：Empty / 0 成员 / 1 订阅 Topic / Coordinator broker-1，Topic 筛选下拉存在 |

**边界与后续**

- `KafkaAdminService.build()` 的取数范围、顺序、缓存策略均未改动；DEMO 集群逻辑未改动。
- 已知风险 R1（快照内 O(G×P) 单分区 `listOffsets`）本轮按评审结论**不修**，排入 P8：改为每组一次批量 `listOffsets`，失败再按分区回退。
- 用户已确认 Topic 数不会超过 1,000，因此暂不提高后端 `MAX_PAGE_SIZE`，前端翻页足以覆盖。

**截图**

`docs/shots/p7-admin-topics.png`（Topics 7 列、15/15）、`docs/shots/p7-admin-topic-drawer.png`（抽屉“状态”KPI、分区副本与配置）。

### 17.11 P8 监控明细与指标口径补齐（2026-12-09）

**背景**：真实业务目录接入后，页面出现 7 处口径不一致（假环比、速率同名不同口径、失败列恒空、消费延迟是窗口累计、缺失分钟连线、缺延迟提示、P7 遗留批量 LEO 与游标清理）。用户确认范围＝全部修正，并拍板四条口径：上一窗口由后端返回、分钟延迟逐分钟、速率统一窗口平均、487 采集状态保持原样。

**口径定义（本轮生效）**

| 指标 | 口径 |
| --- | --- |
| KPI 生产/消费成功 | 所选窗口内累计（`SUM(produced/consumed)`），不按节点占比推算 |
| KPI 生产速率（窗口均速） | `窗口生产总量 ÷ 窗口秒数`；副文案“当前/峰值”取窗口内最后一条有效记录与最大值 |
| 上一窗口环比 | 后端以同长度前移窗口查询真实汇总；无数据时显示“上一窗口无数据”，不再用 mock 推算 |
| 分钟表“消费延迟（分钟）” | 该分钟 `produced - consumed`，逐分钟计算；窗口合计行不再显示累计差额 |
| 分钟表“失败” | 该分钟 `SUM(failed)`，无失败显示 `—`；概览“仅看失败”按行 `data-fail > 0` 过滤 |
| 每分钟速率 | `该分钟条数 ÷ interval_sec`，不再固定 ÷60 |
| 缺数据分钟 | 时间轴按 `from..to` 每分钟铺满，缺失点写 `null`；曲线分段绘制，缺口不直连 |
| 数据延迟横幅 | 以窗口内 `MAX(updated_at)` 为最新入库时间：≥3 分钟黄色，≥15 分钟红色，<3 分钟隐藏 |

**后端改动**

- `MonitorQueryService.overview`：series 增 `SUM(failed)`、`MAX(interval_sec)`；kpis 增 `produceRateAvg/consumeRateAvg/produceRateNow/consumeRateNow/prevProduced/prevConsumed/prevFailed/prevHasData/prevFrom/prevTo`；`lastIngestAt` 统一转毫秒；新增 `previousTotals()` 查询上一等长窗口的 `produced/consumed/failed/row_count`。
- `MonitorQueryService.topic`：SQL 补 `interval_sec`；`byMinute` 扩为 `[produced, consumed, failed]`；kpis 与概览同口径，另补该窗口 `lastIngestAt`。
- `KafkaAdminService.buildGroups`：缺失 LEO 先对全部缺失分区做一次批量 `listOffsets`（timeout ≥2s），异常再逐分区回退，解决 P7 R1 的 O(G×P) 首屏耗时。
- 游标 7 天清理：`kafka_file_cursor` 增 `missing_since`；`IngestRepository.markPresence()` 每轮扫描把目录中不再出现的文件标记缺失时间，`deleteMissingCursorsBefore()` 在调度器日清理时删除超 7 天的缺失游标。

**前端改动**

- `windowFromApi()` 改为按接口 `from..to` 每分钟铺满数组，缺失为 `null`，并带 `failed`、`interval`；`pointCount()` 只统计有效点。
- `renderChart()` 支持 `null`：连续段分别画线，仅单段填充面积；全空时输出“该时间范围没有采集数据”；坐标轴 `niceScale()` 改为自适应，低流量 Topic 不再固定 0–4，0.0x 条/秒也能看清。
- `renderKpis()` 主值改用窗口均速，环比改用 `prevProduced`，无数据时显示“上一窗口无数据”。
- 概览 Topic 表与分钟表：失败列读真实 `failed`；分钟表逐分钟差额、速率除以 `interval_sec`；分页文案“最近 N / 共 M 分钟”。
- 新增顶部延迟横幅 `renderDelayBanner()`，概览与 Topic 明细共用；`renderTopicRow()` 写入 `data-fail`，`#topic-fail-filter` 接线并记忆开关状态。
- 小流量速率显示：数值 <1 条/秒时保留两位小数，避免 0.04 显示为 0.0。

**实测（本机 9899，hadoop02，2026-12-07 13:34–14:34 窗口）**

| 场景 | 结果 |
| --- | --- |
| 概览 KPI | 生产 4,677 / 消费 4,217 / 失败 6；环比 `+5.1% 较上一窗口（4,450 条）` |
| 概览速率 | 窗口均速 1.3 条/秒，副文案当前 1.4、峰值 1.5；曲线坐标 0–2 |
| 仅看失败 | 6 行中筛出 4 行（失败 1/3/1/1），合计行不变 |
| Topic 明细 | `test.topic.ydf.active`：生产 133 / 消费 121 / 失败 0；均速 0.04 条/秒，环比 `-1.5%（上一窗口 135 条）` |
| Topic 分钟表 | 最近 12 / 共 60 分钟；14:22 行 3/2/0.05/0.03/—/1，末行合计 133/121/0.04/0.03/0 |
| 延迟横幅 | 最新入库 19:50、当前 20:47 → 红色“数据延迟 57 分钟”，概览与 Topic 页一致 |
| 游标清理列 | `kafka_file_cursor` 54 行，`missing_since` 列存在，当前缺失标记 0 |
| 单测 | `SnapshotParserTest,CapacityEstimatorTest,LagQueryGuardsTest` 通过 |

**已知边界**

- `failed` 来自快报 `produceFail`，与成功同结构；业务程序未上报的 Topic，分钟表显示 `—`。
- 延迟横幅按“入库时间”而非“文件最后一条统计时间”判断，文件停止追加即会转黄/红，这是预期行为。
- Admin 批量 `listOffsets` 依赖 broker 可达；离线分区仍会被 timeout 截断，超时后逐分区回退。
- 消费者组与 Lag 采集仍按原设计运行，本轮未改动。

**截图**

`docs/shots/p8-overview.png`（KPI 均速 + 真实环比 + 自适应坐标轴 + 延迟横幅）、`p8-overview-fail.png`（仅看失败 4/6）、`p8-topic.png`（Topic 均速、逐分钟失败/延迟、0.1 坐标轴）。

### 17.12 切换为纯真实业务数据（2026-12-09）

**背景**：P7 用 hadoop02/03 六目录验证过真实链路，但库里仍保留原型期的 `node-1`/`node-2`、6 个演示 Topic 和 3 个演示集群；页面时间锚点仍取种子元数据（`seed_date=2026-12-07`、`day_end=874`），底部“最后更新/入库时间”是硬编码 14:34。用户要求页面不再出现任何假数据。

**数据核对**

| 项目 | 结果 |
| --- | --- |
| 目录 | hadoop02/03 各 3 个 `syncho_{ydf,gtt,hhy}_stat`，每个目录 9 个文件（2026-12-01 ~ 2026-12-09） |
| 今日文件 | 原有数据到 19:49，本次补写 19:50–20:57 共 68 行/目录，6 个目录共追加 408 行；累计值与 `produceFail` 连续 |
| 入库 | `node-hadoop02` / `node-hadoop03` 各 76,614 行，最新 `stat_minute` = 2026-12-09 20:57 |

**清理（只删库里的演示数据，不动远端目录与文件）**

- `kafka_topic_minute`：删除 `node-1`/`node-2` 下 10,488 行；
- `kafka_monitor_topic`：删除 `order-events`、`payment-callback`、`user-behavior`、`inventory-sync`、`log-collect`、`risk-alert` 及占位 `ff/yyy` 共 8 条；
- `kafka_monitor_node`：删除 `node-1`、`node-2`，保留 `all`、`node-hadoop02`、`node-hadoop03`；
- `kafka_monitor_topic_node`：删除 12 条演示拆分；
- `kafka_cluster`：删除 `prod-east`、`prod-west`、`test`，只保留真实可连的 `hadoop02`。

**代码改动**

- `MonitorQueryService.bootstrap()`：`seedDate`/`dayEnd` 改为取 `MAX(stat_minute)` 的日期与分钟（+1 分钟为窗口右界），无数据时才回退元数据；页面窗口不再固定 14:34。
- `app.js`：默认 Topic 改为 `TOPICS[0]`（原写死 `order-events`，清理后会空）；节点分布条只在存在内置 `node-1/node-2` 时渲染，真实文件源仅用节点下拉；顶部“最后更新”与概览合计行时间改为 `lastIngestAt` 的 `HH:mm:ss`；无接口时显示 `—`。
- `index.html`：移除静态 `14:34:02`、`14:31:54`、`stats-2026-12-04.json` 等占位文案。

**实测**

| 场景 | 结果 |
| --- | --- |
| bootstrap | `seedDate=2026-12-09`、`dayEnd=1258`（20:58）、6 个真实 Topic、3 个节点（all/hadoop02/hadoop03）、1 个集群 |
| 概览 | 窗口 19:58–20:58；生产 13,808 / 消费 12,158 / 失败 80；均速 3.8 条/秒；表内 6 行全是 `{ydf,gtt,hhy}.user.*`，合计时间 20:58:28 |
| Topic | `test.topic.gtt.maul`：生产 4,097 / 消费 3,655；分钟表 20:46–20:57，失败与逐分钟延迟正常 |
| 采集配置 | 6 个真实目录、54 个文件、0 个暂停；SFTP 凭据与目录路径来自配置表 |
| Admin | 集群列表只有 `Hadoop02 测试集群`；3 brokers / 15 topics / 111 partitions / 2 consumer groups，全部来自 AdminClient |

**截图**

`docs/shots/p9-real-overview.png`、`p9-real-admin.png`、`p9-real-topic.png`、`p9-real-config.png`。

**边界**

- 文件是模拟业务产出，链路、解析、游标、入库全部走真实 SFTP 流程；不再有前端 mock 分支参与展示。
- 今日文件停在本次补写的 20:57，之后不追加时延迟横幅会转黄/红，这是真实延迟判定，不是假数据。
- 业务快照不含分区，页面仍显示“分区未上报”。

### 17.13 P10 Topic 明细修复与曲线悬停（2026-12-09）

**背景**：验收时 Topic 页「每分钟明细」只有表头与合计行，且仍提示“展示最近 12 分钟”；用户要求明细必须显示、新增累计生产/累计消费两列、曲线圆点跟随鼠标显示对应分钟速率、明细可滚动查看全部时间线。同时页面仍可能命中旧 `app.js` 缓存，出现与实现不一致的旧文案。

**改动**

| 位置 | 内容 |
| --- | --- |
| `MonitorQueryService.topic` | 查询起点前移到自然日 00:00，按分钟累计 `producedTotal`/`consumedTotal` 返回；窗口 KPI 仍只统计 `from..to`，两者口径分开 |
| `page/index.html` | 明细表新增「累计生产条数」「累计消费条数」两列（共 9 列）；表头提示改为“滚动查看窗口内全部时间线”；去掉无意义翻页按钮；明细容器加 `scroll-y minute-scroll`；`app.css`/`app.js` 加版本参数 `v=20261209a` |
| `page/assets/app.js` `renderTopic` | 不再只取最后 12 条；按窗口内全部有效分钟渲染（最新在前），累计列为自然日 00:00 到该分钟的累计生产/消费（由后端按 `producedTotal/consumedTotal` 返回）；空态显示“窗口内暂无分钟明细数据”，不再出现空白表 |
| `page/assets/app.js` `renderChart/bindChartHover` | 去掉固定在峰值上的提示框；新增透明命中层与悬停层，鼠标移动到任意分钟时显示虚线、圆点、时间与速率，移出隐藏 |
| `page/assets/app.css` | 明细区最大高度 440px、纵向滚动、表头吸顶、空态样式 |

**实测（`test.topic.gtt.maul`，近 1 小时，全部节点）**

| 项目 | 结果 |
| --- | --- |
| 明细行数 | 60 行（19:58–20:57 全部分钟），`共 60 分钟 · 全部`；20:57 累计生产 67,463 / 累计消费 60,998，窗口内生产 4,097 / 消费 3,655 |
| 滚动 | 容器 `clientHeight=439`、`scrollHeight=2716`；滚到底可见 19:58 行（生产 77 / 消费 71 / 当日累计 63,443 / 57,414），合计行固定在底部 |
| 悬停 | 鼠标 55% 位置命中 `20:30`，提示 `1.0 条/秒`，虚线与圆点随鼠标移动 |
| 数据源 | `MySQL · kafka_topic_minute`，非 mock |

**截图**

`docs/shots/p10-topic.png`（首屏 + 悬停提示）、`p10-topic-scrolled.png`（滚动到窗口起点 + 吸顶合计行）。

**边界**

- 累计列为“自然日 00:00 起累计”，与窗口 KPI（所选窗口累计）口径不同；切「近 1 小时 / 近 6 小时 / 今日」不改变累计列起点。
- 明细一次性渲染窗口内全部分钟（最多 1,440 行），未做虚拟滚动；当前单 Topic 单日规模可接受。
- 若浏览器仍显示旧文案，刷新时资源已带版本号，可直接强刷一次。


---

## 17.14 P11 消费者组、Topic 偏移量与刷新（2026-12-09）

**问题**

1. Admin 消费者组页显示 0，用户截图与页面均无 `test_group`。
2. Topics 页缺少「最早偏移量 / 最新偏移量」两列。
3. 概览「立即刷新」点击后无变化，「N 秒后刷新」倒计时不动。

**原因与修复**

| 项 | 原因 | 修复 |
| --- | --- | --- |
| 消费者组 | Kafka Broker 上确实没有组，`kafka-consumer-groups.sh --list` 只输出 Java API 提示；不是前端漏渲染 | 在 hadoop02 对 `test.topic` 生产 5 条真实消息，用 `--new-consumer --consumer-property group.id=test_group` 消费；Admin 接口返回 `test_group / Empty / test.topic / lag 0` |
| 偏移量 | Topic 快照只写元数据，`logEnds` 全为 null；离线分区会让整批 `listOffsets` 失败 | `KafkaAdminService.fillTopicOffsets` 只对 `leader >= 0` 的分区批量读取 earliest/latest，按 Topic 求和；离线分区不进入请求，页面带 `*` 标识“部分分区离线，仅统计可用分区” |
| 刷新 | `API_CACHE` 永久缓存，按钮只重渲染缓存；概览没有 60 秒定时器 | `loadOverviewApi/loadTopicApi` 增加 `force`；刷新按钮强制重拉并重置倒计时；概览/Topic 增加 60 秒定时器，Admin/配置页切换时停用；工具条新增“更新于 HH:MM:SS” |

**接口与字段**

- `GET /admin/clusters/{id}/topics` 的 Topic 项新增 `earliestOffset`、`latestOffset`、`offsetPartial`、`offsetPartitions`；
- `GET /admin/clusters/{id}/groups` 返回真实组：`name/state/members/topics/lag/coordinator`；
- 概览与 Topic 数据仍在 `GET /stats/overview`、`GET /stats/topics/{topic}`，刷新时带同一时间窗口重新请求。

**实测**

| 项 | 结果 |
| --- | --- |
| 消费者组 | 组页 1/1，`test_group`，`Empty`，订阅 `test.topic`，Lag 0 |
| Topics 偏移量 | 表头 9 列，`__consumer_offsets` earliest 0 / latest 77,050；`it-lag-topic` 115,050 / 115,050；离线 Topic 显示 `0 *` |
| 倒计时 | 59 → 56（3 秒），点击“立即刷新”后回到 59 |
| 更新时间 | 点击前 `22:27:40`，点击后 `22:27:51` |
| 截图 | `docs/shots/p11-admin-groups.png`、`p11-admin-topics.png`、`p11-overview-refresh.png` |

**边界**

- `test_group` 是真实消费产生的组，当前无活跃成员，状态 `Empty` 属正常；Lag 为 0 表示已提交到最新位点。
- 偏移量按 Topic 所有可用分区求和；含离线分区的 Topic 数值带 `*`，仅代表在线分区，不是全量。
- Kafka 0.11 的 console consumer 不支持 `--group`，需 `--consumer-property group.id=...`，否则会打印 usage 并退出。

---

## 17.15 P9 安全与界面健壮性（2026-12-09）

**目标**

补齐前端 XSS 防护、CSP、接口失败态、无障碍基础与配置输入校验，确保页面在接口异常时不回退演示数据、不递归请求、不把旧数据当新数据。

**实现**

| 项 | 落地 |
| --- | --- |
| 动态文本转义 | `app.js` 增加 `esc()`，统一转义 `& < > " '`；Topic / 消费者组 / 集群 / Broker / 抽屉 / 消费页的关键动态字段全部经 `esc()` 后进入 `innerHTML` |
| CSP | `index.html` 增加 `Content-Security-Policy` meta：`default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; font-src 'self' data:; object-src 'none'; base-uri 'self'`；主题初始化从内联脚本外移为 `assets/theme-init.js` |
| 安全响应头 | `SecurityHeadersFilter` 对 `/kafka-monitor-plugin/` 与 `/api/jarboot/plugin-kafka` 下发 `X-Content-Type-Options=nosniff`、`X-Frame-Options=SAMEORIGIN`、`Referrer-Policy=no-referrer`、`Permissions-Policy=geolocation=(), camera=(), microphone=()`，不改宿主其它接口 |
| 接口失败态 | `API_ERROR` 记录错误；概览 / Topic 在 `API_MODE && !api` 时显示加载/失败占位和“重试”，清空 KPI、曲线、表格与合计，不回退 `buildWindow` 演示数据 |
| 防递归 | 失败后未 `force` 时直接返回 `null`，错误回调不再触发下一次请求；60 秒定时刷新和“重试”按钮走 `force=true` 重试 |
| 抽屉失败态 | Topic / Group 详情接口失败显示“明细加载失败 + 重试”，不合成假分区、假成员、假 Lag |
| 无障碍 | 所有 `th` 补 `scope="col"`；曲线容器 `role="img"` + `aria-label`；图标按钮从 `title` 补 `aria-label`，并用 `MutationObserver` 覆盖异步渲染的目录按钮；抽屉 `role="dialog"`、`aria-modal="true"`、`aria-labelledby="drawer-title"`；Esc 关闭并把焦点还给触发元素 |
| 提示 | 全部 `window.alert` 替换为 `notify()` 页面 toast，`aria-live="polite"`，4.5 秒自动消失 |
| 配置校验 | `ClusterAdminService.validateBootstrap()` 校验 `host:port` 列表，拒绝空 host、非数字端口、端口越界和换行注入；新增单测 `ClusterAdminServiceValidationTest` |

**验收**

| 项 | 结果 |
| --- | --- |
| 单测 | `mvn -pl plugins/kafka-monitor-plugin -am test`，19 个测试全部通过 |
| 正常概览 | 错误态隐藏，6 行 Topic，速率曲线 SVG 正常，CSP meta 存在，`th` 缺 scope 0，图表 `role=img`，图标按钮缺 aria 0 |
| 接口失败 | CDP 阻断 `*stats/overview*` 后，仅 1 次失败请求；页面显示“数据加载失败 | Failed to fetch | 重试”，KPI/表格/曲线清空，合计归 `—`，右下角 toast 同步提示 |
| 重试恢复 | 解除阻断点击“重试”，错误态隐藏，KPI、6 行 Topic、曲线全部恢复 |
| Topic 页 | 60 行分钟明细、曲线 SVG 正常，表头 scope 齐全 |
| 抽屉 | 阻断 `*groups/test_group*` 显示“明细加载失败 | Failed to fetch | 重试”；恢复后重试显示真实成员/分区表；关闭后焦点回到“消费者组”子 Tab |
| XSS 注入 | 通过 CDP 在 `/bootstrap` 响应注入 `<img src=x onerror=...>` 到集群名、bootstrap、Broker host；页面 0 个注入 `<img>`，三个 `window.__xss*` 均未触发，列表显示转义文本 |
| 截图 | `docs/shots/p9-sec-overview.png`、`p9-sec-error.png`、`p9-sec-recovered.png`、`p9-sec-topic.png`、`p9-sec-drawer-error.png`、`p9-sec-xss.png` |

**边界**

- CSP 由页面 meta 下发并配合 `SecurityHeadersFilter` 的 `X-Frame-Options=SAMEORIGIN`；`frame-ancestors` 指令未重复写入，若宿主已有统一 CSP 头需避免与页面 meta 冲突。
- 表格行点击打开抽屉仍以鼠标为主；键盘用户可通过 Tab 到子 Tab/按钮，行级键盘打开未做单独实现。
- XSS 验收采用运行时注入接口响应，未改数据库，也未新增浏览器自动化测试框架；回归脚本保留在会话工作区 `p9-check.mjs` / `p9-xss.mjs` / `p9-drawer.mjs`。

---

## 17.16 P10 兼容与验收（2026-12-09）

**目标**

在真实环境上完成一轮兼容性与功能验收，覆盖 Kafka 0.11/3.6 客户端协议、JDK 17/21、MySQL 5.5、Windows 服务端 + Linux 采集端、Chrome/Edge，以及设计 §14.2 的关键页面链路。发现的问题直接修复并回归，不用“设计目标”替代实测结论。

**兼容矩阵**

| 维度 | 设计目标 | 本轮实测 | 结论 |
| --- | --- | --- | --- |
| Kafka Broker | 2.8 / 3.4 / 3.6 | hadoop02 `192.0.2.52:9092`，`kafka_2.11-0.11.0.2`，3 Broker | 通过（0.11 旧协议） |
| Kafka Client | 3.6.1 | `kafka-clients 3.6.1` AdminClient 对接 0.11 Broker，Brokers/Topics/Groups/Offsets 均正常 | 通过 |
| Kafka 2.8 / 3.4 / 3.6 Broker | 兼容 | 本机无对应 Broker，临时下载受网络限速未完成，未做真实连接 | **未实测**，不能宣称已验证 |
| JDK | 17 | `jdk17` 启动 Jarboot，登录、页面、全部查询接口正常；JDK 21 亦通过 | 通过 |
| MySQL | 8.0 | 实际 `5.5.49`，schema v4 / 22 表，连接、读写、分页正常；SQL 保持 5.5/8.0 兼容写法 | 5.5 通过；8.0 未实测 |
| 操作系统 | Linux / Windows | 服务端 Windows；采集端 hadoop02/hadoop03 Linux（SFTP） | 通过（混合部署） |
| 浏览器 | Chrome / Edge | Chrome、Edge 无头模式分别跑完整脚本，结果一致 | 通过 |
| 安全协议 | PLAINTEXT | 当前集群无密码 PLAINTEXT | 通过；SASL_SSL / Kerberos 未实测 |

**功能验收**

| 验收项 | 结果 |
| --- | --- |
| 概览 KPI / 单曲线 / Topic 表 | 6 行真实 Topic，KPI、曲线、合计均有值，错误态隐藏 |
| 节点联动 | 切换到 `node-hadoop02` 后 KPI 与 Topic 行随节点变化，非全 0 |
| 时间范围 | 近 1 小时/6 小时/今日均可切换，窗口锚定最后入库分钟 |
| 消费速率切换 | 消费曲线与当前值正常切换 |
| Topic 明细 | 60 行分钟明细，累计生产/累计消费列存在，容器可滚动、表头吸顶 |
| 曲线悬停 | 悬停显示时间点、速率与垂直参考线，Chrome/Edge 一致 |
| Admin 快照 | 3 Broker、15 Topic、111 分区、URP/离线分区真实展示 |
| Admin Topics | 9 列，含最早/最新偏移量；15 行分页 |
| Admin Groups | `test_group` 1 行，状态 Empty、0 成员、订阅 `test.topic`、Lag 0 |
| 组抽屉 Topic 筛选 | 选择 `test.topic` 后返回 3 个分区，Lag 0；修复前此操作 500 |
| Admin 消费情况 | 分区表与趋势接口可返回真实位点 |
| 采集配置 | 6 个目录全部启用，2 节点各 3 目录，文件 54，失败 0，入库 76,614 行/节点 |
| MySQL 状态 | 5.5.49 连接正常，schema v4 / 22 表 |
| 主题 | 深色/浅色均正常，无布局错位 |
| 控制台异常 | Chrome/Edge 全流程 `Runtime.exceptionThrown = []` |

**本轮修复**

| 问题 | 修复 |
| --- | --- |
| Group 详情带 `topic` 过滤时 500：`subscriptions` 实际是字符串列表，被当成 `List<Map>` 取 `get("topic")` | `KafkaAdminService` 增加 `stringList()`，筛选直接按字符串比较 |
| 同一问题在本地快照分支重复存在 | `AdminQueryService` 改为直接返回订阅字符串列表 |
| 概览/Topic 查询未限制 7 天，8 天窗口仍返回 200 | `MonitorQueryService.normalize()` 增加 `LagQueryGuards.MAX_SPAN_MS` 校验，返回 400“查询跨度超过 7 天” |

**回归**

- `mvn -pl plugins/kafka-monitor-plugin -am test`：19 个测试通过。
- 接口：1 小时窗口 200；8 天、7 天+1 秒 400；反向区间 400；Group 过滤 200 且返回 3 个分区。
- 浏览器：Chrome/Edge 各跑一遍概览、节点、6 小时、消费曲线、Topic 60 行、悬停、Admin Topics/Groups/消费、配置、浅色主题，均无 JS 异常。
- 截图：`docs/shots/p10-compat-overview.png`、`p10-compat-topic.png`、`p10-compat-admin-topics.png`、`p10-compat-group-filter.png`、`p10-compat-config.png`、`p10-compat-edge-overview.png`。

**边界**

- 真实 Broker 只有 0.11.0.2，2.8/3.4/3.6 没有可连接实例；3.6 仅验证了客户端协议，不等于 Broker 全矩阵通过。验收报告必须保留这一缺口。
- 安全协议只覆盖 PLAINTEXT；SASL_SSL、Kerberos、SSL 双向认证需要独立集群与证书，未纳入本轮。
- 浏览器为无头 Chrome/Edge（同 Chromium 内核），未覆盖 Firefox/Safari 与移动端。
- Admin 路径参数使用本地配置键 `cluster_key`（如 `hadoop02`），不是 Kafka 返回的 `clusterId`；列表同时返回 `key` 和 `clusterId`，调用方应使用 `key` 作为路径参数。
- §17.13 早先把“Topic 明细与曲线悬停”记作 P10，本节 P10 指整体兼容与验收；两者编号复用，按内容区分。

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

