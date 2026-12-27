# P13 真实消费组与 Topic 消费口径修复验收

## 1. 问题现象

- Kafka 消费者组页只展示真实 Kafka 消费者组，但“Topic 消费情况”页出现大量 `func-ui-*` Topic/Group，两个页面口径不一致。
- 消费者组为空或没有活跃成员时，Lag 采集可能漏采仍保留已提交位点的 Empty 组。
- 同一采集分钟内手动触发“立即采集”时，`INSERT IGNORE` 会丢弃重复主键样本，页面不能立即看到最新位点。
- Empty 组无活跃成员属于正常状态，但采集结果将其放入 `errors`，页面容易误判为采集失败。

## 2. 根因

1. 原消费明细查询按每个 Topic × Group × 分区各自的最大 `collect_time` 取数。历史联调数据只要某个分区时间较新，就会重新进入列表，即使它不属于当前全局采集批次。
2. 前端 Topic/Group 下拉合并了 Kafka 元数据、Lag 历史 DISTINCT 数据，并允许手工创建选项，放大了历史造数和误输入造成的不一致。
3. `ALL_ACTIVE` 原选择逻辑主要依赖活跃 assignment；Empty 组没有成员分配时，不会从 committed offsets 反推订阅 Topic 和分区。
4. Kafka 0.11 多 Broker/多 Coordinator 返回的 group listing 可能重复，需要按 groupId 去重。
5. 采集时间按采集间隔截断到分钟，明细表主键包含 `collect_time`；同分钟重复采集使用 `INSERT IGNORE` 时不会更新已有行。
6. Empty 组提示与真正的采集异常共用 `errors` 字段，缺少独立 warnings 口径。

## 3. 修改内容

### 后端

- `query/AdminQueryService.java`
  - 先取当前集群全局最大 `collect_time` 作为最新采集批次。
  - 消费明细、Topic 选项、Group 选项、Topic×Group 级联关系均限定在该批次。
  - 历史趋势查询仍保留原时间序列能力，不受最新批次过滤影响。
  - 返回 `latestCollectTime`，前端展示为“最新采集批次”。
- `collect/LagCollector.java`
  - `ALL_ACTIVE` 覆盖 Kafka 列出的全部消费者组，包含没有活跃成员但仍保留 committed offset 的 Empty 组。
  - `PRIMARY_PER_TOPIC` 模式下，Empty 组从 committed offsets 推导 Topic/分区；offset 读取结果在选组和采集阶段复用。
  - 消费者组详情按组 future 隔离读取；单个组协调器超时只写入 `warnings`，不中断其他组和整轮落库。
  - 返回 `samples`、`rows`、`errors`、`warnings`：`rows` 为本轮写入或更新处理的样本数，`errors` 表示中断性失败，`warnings` 表示单组降级信息。
- `collect/LagRepository.java`
  - 分钟明细写入由 `INSERT IGNORE` 改为 `INSERT ... ON DUPLICATE KEY UPDATE`。
  - 同一采集槽位手动重复采集会更新 log-end、committed offset、Lag 和实际采集时间。
- `admin/KafkaAdminService.java`
  - Kafka consumer group listings 按 groupId `distinct()` 去重。
  - Groups 详情按组隔离；单组详情失败但能读取 offset 时，以 `Empty/Unknown` 降级返回，不导致整个 Groups 列表为空。
- `config/PluginConfig.java`
  - 新配置默认采集模式为 `ALL_ACTIVE`，注释明确包含仍保留提交位点的 Empty 组。
- `views/AdminView.vue`
  - 趋势请求按参数复用进行中的相同 Promise，并增加请求序号，避免查询按钮、TopN change 和旧响应造成重复渲染或竞态覆盖。

### 前端

- `views/AdminView.vue`
  - Topic/Group 选项和级联关系只使用 `/consumption/latest` 当前批次返回值。
  - 移除 Kafka 全量元数据、历史 DISTINCT 选项合并和 `allow-create`。
  - 默认不选 Topic/Group，展示最新批次全部 Topic×Group×分区明细。
  - 单独选择 Topic 时展示该 Topic 下全部已采集 Group；单独选择 Group 时展示该 Group 下全部 Topic；两者同时选择时按组合筛选。
  - 清除 Topic/Group 后重新按当前批次加载，避免旧组合残留。
  - 空态区分“筛选无记录”和“最新批次无已提交位点”。
  - Topics/Groups 角标使用淡色底、同色系文字和细边框；Topics 角标随“包含内部 Topic”查询口径变化。
- `api/admin.ts`
  - `ConsumptionLatest` 增加 `latestCollectTime`。
- `views/ConfigView.vue`
  - Lag 模式文案改为“每 Topic 主组 / 全部消费者组”，说明 Empty 组和写入量影响。
  - “立即采集一轮”改为可读汇总；有 errors 时错误提示，仅有 warnings 时警告提示，不再直接弹原始 JSON。
- `docs/design.md`
  - 同步 `ALL_ACTIVE` 包含 Empty 组、warnings 与 errors 分离的当前设计口径。

## 4. 真实数据验收

验收集群：`hadoop02`，bootstrap `hadoop02:9092`，Kafka `kafka_2.11-0.11.0.2`。

通过 Kafka 客户端构造并采集到 3 个有提交位点的真实消费者组：

| Group | Topic | 分区 | 最近验证 Lag |
| --- | --- | --- | --- |
| `func-accept-group` | `test_topic` | P1/P2 | 20 / 21 |
| `func-real-a` | `test_topic` | P1 | 4 |
| `func-real-b` | `test_topic` | P2 | 4 |

最新采集批次接口结果：

- Topic 数：1。
- Group 数：3。
- 分区明细：4 行。
- Topic 选项：`test_topic`。
- Group 选项：`func-accept-group,func-real-a,func-real-b`。
- 总 Lag：49。
- 手动采集返回：`clusters=1, groups=3, partitions=4, samples=4, rows=4`。
- 单组详情或位点读取降级信息位于 `warnings`，不影响其他组写入；无中断错误时 `errors=[]`。
- 同一采集槽位重复采集使用 upsert，接口 `rows` 按本轮处理的 4 条样本返回。

### 4.1 30 Topic / 10 Group 多对多矩阵回归（2026-12-26）

测试客户端连接健康 Broker `hadoop03:9092`，使用 `km-lag30b-topic-01`～`km-lag30b-topic-30` 和 10 个可提交位点的 `km-lag30-cg-*` 组；前 5 个 Topic 为 2 分区，其余为 1 分区。订阅关系包含一对一、一个组订阅 2～4 个 Topic，以及 Topic01/02/03 被多个组消费。

最新批次实测：

- 默认列表 47 个分区行（含历史 `test_topic` 4 行）、37 个 Topic×Group pair、31 个 Topic 选项、13 个 Group 选项。
- `topic=km-lag30b-topic-01`：6 行、3 个 Group。
- `group=km-lag30-cg-01`：6 行、4 个 Topic。
- Topic 与 Group 组合：2 个分区行。
- 不存在的筛选值返回 0 行，全局 Topic/Group/pair 选项仍保留。
- `limit=1` 返回 1 行且 `truncated=true`，汇总 Lag 不被截断。
- 分区明细接口返回 P0/P1；趋势接口返回对应分区序列。
- Groups 接口和页面均返回 13 个组，其中 10 个为 `km-lag30-cg-*`。
- 同槽位 upsert 验证：在 `collectTime=1798297410000` 的同一采集槽位内将 `km-lag30-cg-01` 的 P0/P1 committed offset 分别从 87/91 推进到 99/103，再次手动采集后接口立即返回新位点，Lag 从 33/29 降为 21/17，速率为 `0.4 条/s`。

`func-ui-*` 是早期仅写入 MySQL 的页面联调数据，未在 Kafka 创建真实 Topic/Group。本次未物理删除这些历史数据；它们不再进入最新采集批次、下拉选项和 Topic×Group 级联关系。

## 5. 页面控件回归

已通过浏览器实际操作验证：

- 集群头部：集群下拉、刷新、新增、编辑、删除二次确认、连接测试。
- 集群表单：必填校验、SASL 协议字段联动、编辑回填、集群标识不可修改、取消不保存。
- 集群概览：KPI、Broker 表、集群信息和健康面板。
- Topics：关键词搜索、仅异常、包含内部 Topic、查询、分页大小下拉、Topic 详情抽屉。
- 消费者组：关键词、状态下拉、Topic 下拉、查询、Group 详情抽屉和 Empty 位点展示。
- Topic 消费情况：
  - 默认展示最新批次全部 4 条分区记录。
  - Topic-only 展示该 Topic 下 3 个 Group、4 条分区。
  - Group-only 展示该 Group 下 Topic 和分区。
  - Topic+Group 组合筛选、清除筛选、TopN 禁用态和“全部分区”趋势开关。
  - 趋势 SVG 正常渲染。
- 采集配置：Lag 模式单选为“全部消费者组”，手动采集提示展示采样数和 Empty warning。

浏览器控制台未发现 JavaScript error；仅有 Element Plus 关于旧属性写法的 deprecation warning，不影响功能。

## 6. 构建与部署

- 后端测试：`Tests run: 22, Failures: 0, Errors: 0, Skipped: 0`。
- 前端构建：`index.js` 约 108.10 KB，`index.css` 约 19.67 KB。
- 插件打包：`kafka-monitor-plugin.jar` 构建成功。
- 已部署到本地 Jarboot 3.5.3 发行目录并重启，服务地址 `http://127.0.0.1:9899`。

## 7. 已知环境限制

- `test_topic` P0、`foobar`、`it-lag-topic` 存在无 leader 或 offset 读取失败分区；整 Topic 旧版消费者可能受异常分区影响，因此真实消费构造使用健康分区 P1/P2。
- 无 committed offsets 的空注册组不会进入 Lag 明细；这是 Kafka 元数据与可采集位点之间的正常差异。
- `func-ui-*` 历史 MySQL 数据仍保留。若后续确认清理，应同时评估 `kafka_partition_lag` 和小时聚合表，并按明确的 `cluster_id + group_id/topic` 条件执行。
