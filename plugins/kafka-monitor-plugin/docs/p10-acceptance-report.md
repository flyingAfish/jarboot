# P10 兼容与验收报告

日期：2026-12-09  
插件：`plugins/kafka-monitor-plugin`  
服务：`http://127.0.0.1:9899/kafka-monitor-plugin/index.html`

> 说明：报告中的 `192.0.2.x` 为 RFC 5737 测试地址，`test.topic` 为测试 Topic。

## 结论

本轮在现有真实环境上完成兼容性与功能验收，**当前环境全部通过**；同时保留三项无法在本机证明的缺口：Kafka 2.8/3.4/3.6 Broker、MySQL 8.0、SASL_SSL/Kerberos。验收中发现并修复 2 个真实缺陷，回归通过。

| 类别 | 结论 |
| --- | --- |
| Kafka 0.11 + 3.6.1 客户端 | 通过 |
| JDK 17 / JDK 21 | 通过 |
| MySQL 5.5.49 | 通过 |
| Windows 服务端 + Linux 采集端 | 通过 |
| Chrome / Edge | 通过 |
| Kafka 2.8/3.4/3.6 Broker | 未实测 |
| MySQL 8.0 | 未实测 |
| SASL_SSL / Kerberos | 未实测 |

## 环境

| 项 | 实测值 |
| --- | --- |
| Kafka Broker | `kafka_2.11-0.11.0.2`，hadoop02 `192.0.2.52:9092`，3 Broker |
| Kafka Client | `kafka-clients 3.6.1` |
| Jarboot JDK | 17（兼容验收）、21（日常运行） |
| MySQL | `5.5.49`，schema v4，22 表 |
| 服务端 | Windows |
| 采集端 | hadoop02/hadoop03 Linux，SFTP |
| 浏览器 | Chrome、Edge（无头，Chromium 内核） |
| 安全协议 | PLAINTEXT |

## 验收结果

| 项 | 结果 |
| --- | --- |
| 概览 KPI / 曲线 / Topic 表 | 6 行真实 Topic，KPI 与曲线有值 |
| 节点联动 | `node-hadoop02` 切换后 KPI/Topic 随节点变化 |
| 时间范围 | 近 1 小时、6 小时、今日均可切换 |
| 消费曲线 | 切换后曲线与当前值正常 |
| Topic 明细 | 60 行，累计生产/累计消费列存在，容器可滚动 |
| 曲线悬停 | 显示时间、速率、垂直参考线 |
| Admin 快照 | 3 Broker、15 Topic、111 分区、URP/离线分区真实 |
| Admin Topics | 9 列，含最早/最新偏移量，15 行 |
| Admin Groups | `test_group`，Empty、0 成员、订阅 `test.topic`、Lag 0 |
| 组抽屉 Topic 筛选 | `test.topic` 返回 3 分区，Lag 0 |
| Admin 消费情况 | 分区位点与趋势接口正常 |
| 采集配置 | 6 目录启用，54 文件，失败 0，两节点各 76,614 行 |
| MySQL 状态 | 5.5.49 连接正常 |
| 深/浅主题 | 正常，无错位 |
| 控制台异常 | Chrome/Edge 均为 0 |

## 本轮修复

1. **消费者组详情带 Topic 过滤 500**
   - 现象：`GET /admin/clusters/hadoop02/groups/test_group?topic=test.topic` 返回 500。
   - 原因：`subscriptions` 实际是 `List<String>`，代码按 `List<Map>` 调用 `get("topic")`，触发 `String cannot be cast to Map`。
   - 修复：`KafkaAdminService` 新增 `stringList()`；`AdminQueryService` 直接返回字符串列表。
   - 回归：接口 200，`subscriptions=["test.topic"]`，3 个分区 Lag 0；Chrome/Edge 抽屉筛选通过。

2. **查询窗口未执行 7 天护栏**
   - 现象：8 天窗口仍返回 200。
   - 修复：`MonitorQueryService.normalize()` 增加 `LagQueryGuards.MAX_SPAN_MS` 校验。
   - 回归：1 小时 200；8 天、7 天+1 秒、反向区间均为 400。

## 测试命令与证据

```text
mvn -pl plugins/kafka-monitor-plugin -am test
19 tests, 0 failures, 0 errors
```

截图：

- `docs/shots/p10-compat-overview.png`
- `docs/shots/p10-compat-topic.png`
- `docs/shots/p10-compat-admin-topics.png`
- `docs/shots/p10-compat-group-filter.png`
- `docs/shots/p10-compat-config.png`
- `docs/shots/p10-compat-edge-overview.png`

## 缺口与建议

| 缺口 | 影响 | 建议 |
| --- | --- | --- |
| Kafka 2.8/3.4/3.6 Broker 未实测 | 设计矩阵不能声明全通过 | 申请三套独立测试集群或容器环境，补 Broker 级快照/Topic/Group/Offset 用例 |
| MySQL 8.0 未实测 | 8.0 兼容性只有 SQL 写法保证 | 在 8.0 实例跑同一套 schema 与查询回归 |
| SASL_SSL/Kerberos 未实测 | 认证集群接入未验证 | 准备证书与 JAAS 配置，补连接、快照、错误态用例 |
| Firefox/Safari/移动端未测 | 浏览器矩阵不完整 | 至少补 Firefox；移动端另行设计布局验收 |

## 调用约定

Admin 路径参数使用本地配置键 `cluster_key`（如 `hadoop02`），不是 Kafka 返回的 `clusterId`。列表同时返回 `key` 与 `clusterId`，调用方应使用 `key` 作为 `/admin/clusters/{key}/...` 的路径参数。
