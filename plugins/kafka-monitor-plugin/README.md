# Kafka 生产消费监控插件

Jarboot server 类型插件，提供 Kafka 生产/消费监控、Topic 明细、只读集群管理与消费延迟趋势。当前版本已接入插件 MySQL 与 Kafka Admin API；Admin 页对 `LIVE` 集群读取真实集群、Topic、分区副本和消费者组元数据，监控页与列表只展示真实采集/集群数据。

> 文档示例中的 `192.0.2.x` 为测试地址，`test.topic.*` 为测试 Topic。

## 目录

```
plugins/kafka-monitor-plugin/
├── pom.xml
├── docs/
│   ├── design.md                 # 设计文档（v0.4 口径）
│   ├── prototype/                # 验收原型（index.html）
│   └── shots/                    # 原型与实测截图统一目录（P0–P10）
└── src/
    ├── main/
    │   ├── java/io/github/majianzheng/jarboot/plugin/kafka/
    │   │   ├── KafkaMonitorPlugin.java
    │   │   ├── admin/        # AdminClient 池、快照、Topic/Group 查询
    │   │   ├── collect/      # 文件采集（SFTP/本机）、Lag 采集、目录管理与容量估算
    │   │   ├── config/       # 插件配置与 MySQL 配置存储
    │   │   ├── parse/        # 业务快照解析（AUTO/JSON/JSONL）
    │   │   ├── query/        # 监控/Admin 查询服务、趋势查询护栏
    │   │   ├── controller/   # HTTP 接口
    │   │   └── store/        # MySQL 连接池、建表迁移、事务辅助
    │   └── resources/
    │       ├── META-INF/jarboot-plugin.properties
    │       ├── db/schema.sql      # 建表 SQL
    │       └── page/
    │           ├── index.html         # 页面入口
    │           ├── assets/app.css
    │           ├── assets/app.js
    │           ├── data/api-data.js   # 真实数据入口，请求 /bootstrap
    │           └── data/mock-data.js  # 仅原型/种子使用，运行时页面不加载
    └── test/java/            # 快照解析 / 容量估算 / 查询护栏 / 凭据单测
```

## 本地预览

页面必须通过 Jarboot 插件入口访问，接口不可用时显示错误态和重试，不再回退演示数据：

```
http://127.0.0.1:9899/kafka-monitor-plugin/index.html
```

支持通过 URL 参数直达页面状态：

- `?tab=overview|config|admin`
- `?tab=admin&admin=overview|topics|groups|consumption`
- `?cluster=<集群 key>`
- `?ctopic=<Topic 名称>`

页面会优先读取父窗口通过 `postMessage` 传入的主题，也支持 URL 上的 `theme=dark|light`。

## 构建与部署

```powershell
mvn -pl plugins/kafka-monitor-plugin -am -DskipTests package
```

产物为 `target/kafka-monitor-plugin.jar`，复制到 `{JARBOOT_HOME}\plugins\server\` 后重启 Jarboot Server。页面入口：

```
http://localhost:9899/kafka-monitor-plugin/index.html
```

## 加固与运维

**权限与审计**

- 所有写操作（新增/编辑/删除集群、测试集群连接、修改 Lag 配置、手动采集、修改 MySQL 连接、重建表）都标注 `@PrivilegeCheck("KAFKA_MONITOR_ADMIN")`，并通过 `@EnableAuditLog` 落 Jarboot 审计表（含连接串/密码的两个接口不记录参数）。
- `ROLE_SYS` 直接放行；其他角色需要在 Jarboot 里配置 `KAFKA_MONITOR_ADMIN` 权限码才能看到写操作。
- 审计查询：`GET /api/jarboot/auditLog?page=0&limit=10&operation=Lag`。

**容量保护**

- `GET /status`、`GET /config/lag` 返回 `capacity`：最近一轮分区数、每秒/每天/保留窗口的预计行数、`OK|WARN|DANGER` 水位（1,000 万 / 5,000 万行）。
- 切 `ALL_ACTIVE` 时若 7 天预计写入 ≥ 1 亿行，后端返回错误码 `4005`，前端弹窗确认后带 `confirm: true` 重发；不静默降级、不悄悄截断。

**查询护栏**

- 消费延迟趋势单次时间跨度上限 7 天，单次曲线分区上限 128 条，超限返回 `4002` / `4003`，页面会提示调整筛选。

**降级自愈**

- 插件 MySQL 连不上时 Jarboot 仍能启动，后台 `kafka-monitor-db-retry` 线程每 30 秒重连一次，连上后自动恢复采集；`PUT /config/database` 连不上会回滚旧配置并返回 `5108`。

**单元测试**

```powershell
mvn -pl plugins/kafka-monitor-plugin -am test `
  -Dtest=SnapshotParserTest,CapacityEstimatorTest,LagQueryGuardsTest `
  -Dsurefire.failIfNoSpecifiedTests=false
```

覆盖快照解析（数组/追加行/坏行/内部 Topic/尾部半行/全角键）、容量估算口径与阈值边界、7 天/128 条护栏边界，共 15 个用例。

## 文件采集（P5）

业务程序按天把统计快照写到本机目录或另一台机器，插件按目录配置读取并转成分钟指标：

```json
{"date":"2026-12-08","updateTime":"2026-12-08 09:20:36","updateTs":1794964836688,
 "produceSuccess":{"yyy.user.active.summary":2039,"ff.user.active.summary":2039},
 "consumeSuccess":{"yyy.user.active.summary":2039,"ff.user.active.summary":2039},
 "produceFail":{}}
```

- **累计语义**：三张 map 都是当天累计，插件按 `(节点, Topic, 日期)` 记基线做差；首次见到只建基线，`updateTs` 不回退、不重复累加；跨天自动新基线。
- **跨机器**：SFTP 是主方案（密码或私钥），也可填 `LOCAL/MOUNT` 读本机或挂载目录；两台 HA 机器分别建目录并绑定不同 `nodeId`，页面按节点筛选。
- **游标**：按文件字节位置 + 前 4KB 指纹续读，文件被覆盖或截断会从头重读，靠 `updateTs` 去重，不会重复计数。
- **接口**：`GET/POST /directories`、`PUT/DELETE /directories/{id}`、`POST /directories/{id}/test|sync|enable`、`GET /stats/sources`、`POST /stats/refresh`、`PUT /config`（全局扫描间隔 3/5/15/30/60 秒）。
- **安全**：数据库密码、目录密码与私钥口令以 AES 密文保存在本机 `config.json`，接口只返回 `******`；AES 密钥首次启动生成到 `security.aesKey`，不依赖 Jarboot 的 `.cache/secretKey16`。Kafka 集群凭据同样以 AES 密文写入 `kafka_cluster` 表。写操作挂 `KAFKA_MONITOR_ADMIN` 并记审计（不记录参数）。配置文件需按最小权限保护。

## 采集配置页（P6）

「采集配置」页已完全接后端接口，不再是原型静态数据：

- 目录卡来自 `GET /stats/sources`，页面可见时每 15 秒刷新；卡片展示状态、节点、最近扫描、入库/文件/失败数；
- 卡片操作：测试连接、立即同步、编辑、暂停/启用、删除（删除只删配置，历史数据与游标保留）；
- 「添加监控目录」弹窗选 SFTP / 本地目录 / 共享挂载，按类型显示凭据字段，新增目录默认暂停；编辑时密码留空表示不修改；
- 右侧「采集运行状态」卡可改全局扫描间隔（3/5/15/30/60 秒，`PUT /config`），「立即刷新」触发 `POST /stats/refresh`；
- 概览页第 4 张 KPI 读同一份汇总：异常目录数、监听目录数、最近写入延迟，未配置时显示“未配置”。

## 真实业务目录接入（P7）

用 test-node-02 / test-node-03 两台机器的 6 个业务目录（`/opt/jarboot/workspace/syncho_{test_a,test_b,test_c}_stat`）验证了完整链路：

- 6 个 SFTP 目录、54 个 `YYYY-MM-DD.jsonl`、每行一个分钟快照，`date/updateTime/updateTs/consumeSuccess/produceSuccess/produceFail` 字段与业务上报一致；
- 入库 15.2 万分钟行（每节点 6 Topic），两台机器数值不同，累计滞后稳定在约 10%；
- 概览与 Topic 明细可按 `node-test-02` / `node-test-03` 切换节点（页面下拉由 `bootstrap` 动态生成），量级随机器不同；
- 截图见 `docs/shots/p7-overview-node.png`、`p7-topic-node.png`、`p7-config.png`，细节与缺陷记录见 `docs/design.md` §17.9。

## Admin 列表与抽屉（P7）

- 列表全量取数：后端单页上限 500，前端按 `total` 翻页累加，Topic / 消费者组都不再出现 “10 / 128” 这类截断；
- 列表轻字段：Topic 表只留 Topic/分区/副本/保留/清理策略/状态（“大小”列因快照不取 LEO 恒为 “—” 已移除），重字段（配置全量、分区副本、成员分配、分区 Lag）只在抽屉；
- 60 秒刷新不打扰：搜索词、仅看异常、滚动位置原样保留，周期刷新走 60 秒缓存，强制重建只在进入页面/切集群；
- 抽屉懒加载 + 60 秒缓存，关闭与切行会丢弃过期响应；
- 方案、成本模型与 P8 建议见 `docs/p7-admin-snapshot-and-list-performance.md`，落地记录见 `docs/design.md` §17.10。

## 监控明细与指标口径（P8）

- KPI 生产/消费为窗口累计；速率主值统一为“窗口均速”，副文案显示当前与峰值，避免同名不同口径；
- 上一窗口环比由后端返回同长度前移窗口的真实汇总，无数据时明确显示“上一窗口无数据”；
- 分钟表新增真实“失败”列，末列“消费延迟（分钟）”改为该分钟生产减消费；速率按 `interval_sec` 计算；
- 时间轴按分钟铺满，缺数据点断开不直连；低流量 Topic 坐标轴自适应，0.0x 条/秒也能显示两位小数；
- 概览“仅看失败”按 `data-fail` 过滤并保留开关状态；
- 顶部延迟横幅：最新入库超过 3 分钟转黄、超过 15 分钟转红，概览与 Topic 明细共用；
- 记录见 `docs/design.md` §17.11，截图 `docs/shots/p8-overview.png`、`p8-overview-fail.png`、`p8-topic.png`。

## 纯真实数据展示

- test-node-02/03 六目录各 9 个 `2026-12-01 ~ 2026-12-09.jsonl`，今日文件补到 20:57；两节点各 76,614 分钟行；
- 已清理库内演示节点 `node-1/node-2`、6 个演示 Topic 与 3 个演示集群，只保留 `test-node-02` 真实集群；
- 页面时间锚点改为 `MAX(stat_minute)`，顶部“最后更新”与合计行时间取真实 `lastIngestAt`，默认 Topic 取真实清单第一条；
- 采集配置页显示 6 个真实目录、54 个文件；Admin 只展示 test-node-02 的 3 brokers / 15 topics / 111 partitions / 2 consumer groups；
- 记录与边界见 `docs/design.md` §17.12，截图 `docs/shots/p9-real-*.png`。

## Topic 明细与曲线悬停

- 「每分钟明细」显示所选窗口内全部分钟（最新在前，最多 1,440 行），容器纵向滚动、表头与合计行吸顶；
- 新增「累计生产条数」「累计消费条数」，按自然日 00:00 起累计，与所选窗口大小无关；
- Topic 速率曲线改为鼠标悬停联动：移动到任意分钟显示虚线、圆点和该分钟速率，移出隐藏；不再固定标注峰值；
- 资源增加版本参数 `v=20261209a`，避免浏览器命中旧 `app.js` 导致明细/文案与实际不符；
- 实测 60 行（19:58–20:57），20:57 当日累计 67,463 / 60,998；悬停 `20:30 = 1.0 条/秒`；记录见 `docs/design.md` §17.13，截图 `docs/shots/p10-topic*.png`。

## 消费者组、Topic 偏移量与刷新（P11）

- 消费者组页恢复真实 `test_group`（对 `test.topic` 生产 5 条消息后消费创建，`Empty` / Lag 0）；若 Broker 上确实没有组，页面保持 0 并提示“当前集群没有消费者组”；
- Topics 页新增「最早偏移量 / 最新偏移量」两列，按 Topic 可用分区求和；离线分区不参与读取，数值带 `*` 并注明“仅统计可用分区”；
- 概览/Topic 增加 60 秒自动刷新和倒计时，`立即刷新` 强制重拉接口并重置倒计时；工具条新增“更新于 HH:MM:SS”；
- 实测倒计时 59 → 56，点击后 59，更新时间由 `22:27:40` 变为 `22:27:51`；记录见 `docs/design.md` §17.14，截图 `docs/shots/p11-*.png`。

## 安全与界面健壮性（P9）

- 所有动态字段统一 `esc()` 转义，新增 CSP meta 和外部 `theme-init.js`；CDP 注入恶意集群名/Broker host 后 0 个注入节点、0 次脚本执行；
- 概览/Topic 接口失败显示错误占位与“重试”，不回退演示数据，也不递归请求；KPI、曲线、表格、合计全部清空，重试后恢复真实数据；
- Topic/Group 抽屉详情失败显示“明细加载失败 + 重试”，不再合成假分区/假成员；
- 表头 `scope`、图表 `role=img`、图标按钮 `aria-label`、抽屉 `dialog` 与焦点回归、Esc 关闭、toast 替代 `alert` 已补齐；
- `bootstrap` 增加 host:port 校验与单测，拒绝空 host、非数字/越界端口和换行注入；
- 19 个单测通过；实测见 `docs/design.md` §17.15，截图 `docs/shots/p9-sec-*.png`；页面/API 已下发 `X-Frame-Options` 等基础安全响应头，CSP 由页面 meta 下发。
- 前端资源版本更新为 `v=20261209d`，避免浏览器继续命中 P11 的旧 `app.js`/`app.css`。

## 兼容与验收（P10）

- 真实环境：Kafka `0.11.0.2` 三 Broker（test-node-02:9092）+ `kafka-clients 3.6.1`；JDK 17 与 JDK 21 均启动通过；MySQL `5.5.49`（需开启 `innodb_large_prefix`、`innodb_file_format=Barracuda`）；Windows 服务端 + test-node-02/03 Linux SFTP 采集端；Chrome/Edge 无头验收均无 JS 异常。
- 功能链路：概览 KPI/曲线/6 Topic、节点联动、近 1 小时/6 小时、消费曲线、Topic 60 行明细与悬停、Admin 15 Topic/`test_group`、组抽屉 Topic 筛选、采集配置 6 目录、深浅主题全部通过。
- 修复：组详情带 `topic` 过滤时 `subscriptions` 字符串列表被误当 Map 导致 500；概览/Topic 查询未执行 7 天跨度护栏。
- 未实测：Kafka 2.8/3.4/3.6 Broker 无实例；MySQL 8.0；SASL_SSL/Kerberos；Firefox/Safari/移动端。报告中保留缺口，不用客户端协议兼容替代 Broker 全矩阵结论。
- 记录见 `docs/design.md` §17.16，截图 `docs/shots/p10-compat-*.png`；完整验收报告见 `docs/p10-acceptance-report.md`。
- P12 全量验收（2026-12-10）：45 项 API 检查、19 项单测、Chrome/Edge、JDK 17/21 全部通过；报告见 `docs/p12-acceptance-report.md`，截图 `docs/shots/p12-*.png`。

## 当前边界

- 监控页读取插件 MySQL 的分钟指标；当前数据全部来自 test-node-02/03 六目录的真实 SFTP 采集（演示节点与演示 Topic 已清理），窗口锚点为最新入库分钟；
- Admin 只读：进入页面或切换集群拉一次全量快照，页面激活期间每 60 秒刷新；
- Topic 列表与消费者组列表均全量展示（前端翻页兜底 500 上限），点击行按需加载单个 Topic / Group 详情，详情缓存 60 秒；
- 分区消费进度与消费延迟趋势来自后台 Lag 采集：默认每 60 秒抓取 `LIVE` 集群的 committed offset / log end offset / lag 写入 `kafka_partition_lag`，频率、Lag 模式、保留天数可在「采集配置」页修改，保存立即生效；
- Lag 采集只覆盖 `LIVE` 集群；集群没有消费者组、或组未提交位点时采集会跳过该 Topic，页面显示“无提交位点”空态，不会写入 0 冒充数据；
- 若 Kafka Broker 的 `advertised.listeners` 指向 `localhost` 或不可达地址，Topic 元数据可读但消费者组接口会降级，页面会给出提示；
- 插件数据库只支持 MySQL（当前在 5.5.49 上验证，SQL 按 8.0 兼容写法）。

数据字段与替换方式见 `src/main/resources/page/data/README.md`；完整业务口径见 `docs/design.md`。
