# Kafka 监控插件全量验收报告

- 验收日期：2026-12-10
- 环境：Jarboot `127.0.0.1:9899`，JDK 21.0.10（另用 JDK 17.0.10 复验）
- Kafka：hadoop02 `192.168.52.52:9092`，`kafka_2.11-0.11.0.2`，3 Broker
- MySQL：`127.0.0.1:3306`，MySQL `5.5.49`，库 `jarboot_kafka_monitor`
- 采集：hadoop02/03 六个真实业务目录，54 个 JSONL 文件，两节点各 76,614 行，共 153,228 行分钟数据

## 1. 结论

按 `docs/design.md` 第 14 章验收清单与 `README.md` 功能说明执行。现有真实环境下可覆盖的监控概览、Topic 明细、采集配置、MySQL、Lag、Admin、空态/错误态、权限、浏览器兼容全部通过；文档中的 128 Topic/24 组、Kafka 2.8/3.4/3.6、MySQL 8.0、SASL_SSL/Kerberos 等矩阵项因无对应实例，列为未覆盖，不用单节点结果替代矩阵结论。

- API 验收：**45 项通过，0 失败**（`p12-api.mjs`）
- 单元测试：**19 项通过，0 失败**（`mvn -pl plugins/kafka-monitor-plugin -am test`）
- 页面验收：Chrome、Edge **0 JS 异常**；深/浅主题、抽屉、悬停、滚动、刷新均通过
- JDK 兼容：**JDK 17、JDK 21 均启动成功**，插件 MySQL、6 目录、6 Topic 正常
- MySQL 5.5 建表：临时库执行 `schema.sql`，**20 条建表语句全部成功，0 失败**

## 2. 本轮发现并修复

### 2.1 MySQL 5.5 建表失败

现象：MySQL 初始化报 `Specified key was too long; max key length is 767 bytes`，插件所有接口返回“MySQL 未连接”。

原因：`kafka_topic_meta` 等表的主键包含 `VARCHAR(249)` Topic 名，`utf8mb4` 下超过 MySQL 5.5 默认 767 字节索引上限；`CREATE TABLE IF NOT EXISTS` 在检查现有表结构时同样触发该错误。

处理：

- 为 MySQL 5.5 开启 `innodb_large_prefix=ON`、`innodb_file_format=Barracuda`、`innodb_file_per_table=ON`；
- 已写入 `G:\program\database\MySql5.5.49\my.ini`，原文件备份为 `my.ini.bak-jarboot`；
- 在临时库 `jarboot_schema_p12` 全量建表验证通过后删除临时库。

该配置已补充到 README 兼容说明；MySQL 8.0 不需要该开关。

### 2.2 状态卡 Topic 数混入历史演示数据

现象：`/status` 返回 `topicCount=246`，实际监控 Topic 只有 6 个。

原因：`topicCount` 统计 `kafka_topic_meta` 全表，表中残留 `prod-east`、`prod-west`、`test` 等演示/历史集群元数据。

处理：改为统计真实监控清单 `kafka_monitor_topic`；同时清理未配置集群的 `kafka_topic_meta`、`kafka_topic_config`、`kafka_topic_partition`、`kafka_consumer_group`、组订阅/成员/分配及 Lag 行。清理后 `topicCount=6`，`kafka_topic_meta=0`。

### 2.3 采集卡失败数长期挂住

现象：MySQL 故障恢复后，6 个采集卡仍显示“失败 9”，汇总“失败 54”，实际本轮扫描 0 失败。

原因：`SourceScanner.Runtime.failed` 只累加、不在每轮扫描开始时清零。

处理：每轮扫描开始时重置 `failed/inserted/skipped/files`；修复后 6 个目录均为“文件 9、失败 0”，汇总“54 个文件、失败 0”。

## 3. 验收结果

| 模块 | 验收内容 | 结果 |
| --- | --- | --- |
| 概览 | 6 Topic、KPI 13,808/12,158、60 点曲线、全部节点/hadoop02 联动、近 6 小时 360 点、空窗口、7 天护栏 | 通过 |
| Topic 明细 | 60 行分钟数据、累计生产/累计消费列、表内滚动、曲线圆点悬停、累计合计 | 通过 |
| Topic 节点联动 | 全节点生产 4,097，切 hadoop02 后 2,028、消费 1,809；节点消费占比来自两节点汇总 | 通过 |
| 采集配置 | 6 目录、54 文件、失败 0、连接测试解析 1,258 快照/0 坏行、手动同步、增/改/删临时本地目录 | 通过 |
| MySQL | 连接测试、5.5.49、22 张运行表、临时库 20 条建表语句、非法配置校验 | 通过 |
| Lag | ALL_ACTIVE 模式实采 `test_group`/`test_topic` 3 分区、3 行；组 Lag 1,000；趋势 3 条曲线 | 通过 |
| Admin | 快照 15 Topic/111 分区/1 组；Topic 分页、最早/最新偏移；组列表、Topic 筛选、组详情 3 分区；消费进度/趋势 | 通过 |
| 空态/错误态 | 未来窗口空态、未知 Topic 404、未知集群 404、接口失败提示与重试恢复、抽屉失败重试 | 通过 |
| 安全 | 未登录 401、动态字段 HTML 转义、CSP 生效、无脚本注入 | 通过 |
| 浏览器 | Chrome/Edge 全流程无 JS 异常；深/浅主题；表头吸顶；抽屉 | 通过 |
| JDK | JDK 17、JDK 21 启动及核心接口复验 | 通过 |

### Lag 测试数据

- 向真实 `test_topic` 生产 1,000 条消息；
- `test_group` 已提交 P0/P1/P2 位点，Lag 分别 333/334/333，总计 1,000；
- 使用 `ALL_ACTIVE` 模式完成采集和趋势验证，验证后已恢复默认 `PRIMARY_PER_TOPIC`；
- 测试使用真实 Kafka 消息与真实消费者组位点，未写页面假数据。

## 4. 截图

- `docs/shots/p12-admin-consumption.png`：Topic 消费情况 3 分区、Lag 1,000、趋势曲线
- `docs/shots/p12-topic-drawer.png`：Topic 抽屉，3 分区副本与 27 行配置
- `docs/shots/p12-group-drawer.png`：消费者组抽屉，Topic 筛选、成员、分区位点
- `docs/shots/p12-overview-refresh.png`：概览刷新时间与倒计时重置
- `docs/shots/p12-config.png`：6 目录、54 文件、失败 0、MySQL 5.5.49（Lag 模式为测试时的 ALL_ACTIVE，已恢复默认）

## 5. 未覆盖与限制

- Kafka Broker 只有 `0.11.0.2`，未实测 2.8/3.4/3.6；
- MySQL 只有 5.5.49，未实测 8.0；
- 无 SASL_SSL、Kerberos 环境；
- SFTP 仅验证密码认证成功，未验证私钥认证、主机指纹拒绝、认证失败；
- Admin 规模只有 15 Topic、1 组，未压测文档中的 128 Topic/24 组/1,000 Topic 上限；
- 只验证了未登录 401，未用非管理员账号验证 `KAFKA_MONITOR_ADMIN` 拒绝路径；
- `test_group` 为 Empty（0 活跃成员），有已提交位点，未验证活跃消费中的实时 Lag；
- Firefox/Safari、移动端未实测。

本轮所有页面数据均来自真实 Kafka/MySQL/SFTP；历史演示集群与过期 `it-lag-topic` Lag 行已清理。
