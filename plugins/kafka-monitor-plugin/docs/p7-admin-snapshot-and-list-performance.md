# P7 Admin 快照边界与列表性能 · 方案评审

- 版本：v1（评审稿，未落代码）
- 日期：2026-12-09
- 范围：`kafka-monitor-plugin` Admin 页（只读）
- 本轮决策（用户已拍板）：
  1. 交付形态：**先出边界方案评审**，不改代码；
  2. 快照边界：**维持现状**，一次性拉全模型，只优化列表侧；
  3. 列表取数：**全量下拉 + 轻字段**，重字段进抽屉懒加载。

---

## 1. 结论摘要

1. 快照边界不动：`snapshot()` 仍然一次构建“集群 + 全量 Topic + 全量 Group + 组内 Lag”的完整 `LiveModel`，60 秒 TTL + 单飞（inflight）。本轮不做分层、不做增量、不新增快照接口。
2. 列表侧现状其实已经是“轻字段”：`/topics`、`/groups` 返回的是列表字段，`configs`、`partitionDetails`、成员明细、分区 Lag 只在 detail 里。真正要补的是 **>500 静默截断**、**60 秒刷新整块重绘**、**重复取数** 三件事。
3. 列表字段按“快照内已有、不产生额外 RPC”来定：Topic 保留 名称/分区/副本/保留/策略/状态，**去掉恒为 “—” 的“大小”列**（快照不取 LEO，见 §6 R4）；Group 保留 名称/状态/成员数/订阅 Topic/总 Lag/Coordinator，成员分配与分区 Lag 仍只在抽屉。
4. 最大风险不在列表，而在快照构建里的 **O(G×P) 单分区 `listOffsets`**（每组每个分区一次 RPC）。hadoop02 只有 2 组所以 0.07s；按 24 组估算会到秒级甚至分钟级，列为 P8 建议，本轮不改。

---

## 2. 现状事实（已核对代码与实测）

### 2.1 接口与缓存

| 项 | 现状 | 位置 |
|---|---|---|
| 快照缓存 | `CACHE_TTL_MS = 60_000`，同集群并发单飞，等待上限 35s | `KafkaAdminService.java:54`、`model()` |
| 强制刷新 | `snapshot?refresh=true` 只应在进入页面 / 切集群时发 | 前端 `loadAdminData()` |
| 快照返回 | 仅 `cluster` + `counts` + `status` + `error`，**不含列表** | `build()` 尾部 |
| 列表上限 | `MAX_PAGE_SIZE = 500`，超出静默截断 | `page()` |
| 抽屉 | 前端按需请求；后端从已构建的 `LiveModel` 取数（省传输、不省构建） | `openTopicDrawer` / `openGroupDrawer` |

### 2.2 实测（本机 9899，LIVE 集群 hadoop02：15 Topic / 111 分区 / 2 消费者组）

| 请求 | 耗时 | 响应体 |
|---|---|---|
| `snapshot?refresh=true` | 0.07 s | 701 B |
| `snapshot?refresh=false`（命中缓存） | 0.005 s | 701 B |
| `topics?page=1&pageSize=500&includeInternal=true` | 0.005 s | 2,451 B（15 行） |
| `groups?page=1&pageSize=500` | 0.006 s | 298 B（2 行） |
| `topics/__consumer_offsets`（抽屉） | 0.006 s | 3,663 B（50 分区） |

结论：**传输不是瓶颈**（128 Topic 列表按比例估算约 21 KB，gzip 后约 3 KB）；瓶颈在快照构建的 RPC 次数与前端重绘行为。

### 2.3 快照构建的调用清单（`build()` / `buildGroups()`）

1. `describeCluster` ×1
2. `listTopics(includeInternal=true)` ×1
3. `describeTopics(全部名称)` ×1（AdminClient 内部按 broker 分批）
4. `describeConfigs(全部 Topic)` ×1，失败仅告警
5. 遍历全部分区，内存组装 `partitionDetails` / `brokerStats` / `logEnds`（值为 `null`）
6. `listConsumerGroups` ×1 → `describeConsumerGroups(全部)` ×1
7. **每组** `listConsumerGroupOffsets` ×1
8. **每组 × 每个已提交分区** `listOffsets(单分区)` ×1 ← 见 R1
9. `persistBrokers` + `updateMeta` 写 `kafka_cluster` 元数据

---

## 3. 快照边界定义（本轮冻结）

| 数据 | 进入快照 | 进入列表 | 仅抽屉 | 说明 |
|---|---|---|---|---|
| 集群 ID / controller / brokers / 版本 / 安全 | ✅ | — | — | 概览与 Admin 头部 |
| counts（topics/partitions/replicas/groups/URP/offline） | ✅ | 表头计数 | — | — |
| Topic 名称 / 分区数 / RF / URP / offline / internal | ✅ | ✅ | — | 来自 `describeTopics` |
| Topic retention / cleanup.policy | ✅ | ✅ | — | 来自 `describeConfigs`，随快照零额外 RPC |
| Topic configs 全量键值 | ✅ | ❌ | ✅ | 键值多且杂，只进抽屉 |
| Topic 分区明细（leader/replicas/isr） | ✅ | ❌ | ✅ | 128×12 行量级，只进抽屉 |
| Topic size（字节） | ❌ | ⚠️ 去掉 | — | 快照不取 LEO，永远 “—”，见 R4 |
| Group 名称 / state / 成员数 / 订阅 Topic / 总 Lag / coordinator | ✅ | ✅ | — | 来自 `describeConsumerGroups` + offsets |
| Group 成员明细（memberId/clientId/host/assignment） | ✅ | ❌ | ✅ | 只进抽屉 |
| Group 分区 Lag 明细 | ✅ | ❌ | ✅ | 抽屉内可按 Topic 筛选、可切分区画曲线 |

**边界口径**：快照是“一次性、完整、只读”的模型；列表是“快照的投影”；抽屉是“投影之外的明细”。三者共用同一次构建结果，60 秒内不重复 build。

---

## 4. 成本模型

构建耗时近似：

\[ T_{build} \approx RTT \times \left(3 + G + \sum_{g=1}^{G} P_g \right) \]

其中 `G` 为消费者组数，`P_g` 为第 g 组已提交位点的分区数（第 8 步按分区串行取 LEO）。

| 场景 | Topic / 分区 / 组 | 单分区 LEO 调用数 | 估算构建耗时（RTT 3 ms / 10 ms） | 依据 |
|---|---|---|---|---|
| hadoop02 实测 | 15 / 111 / 2 | ≈ 2 × 50 = 100 | 0.07 s（实测） | 实测 |
| 生产估算 | 128 / 1,536 / 24 | 24 × 平均 50 ≈ 1,200 | ≈ 3.6 s / ≈ 12 s | **估算**，无 128 Topic 集群可测 |
| 极端估算 | 128 / 1,536 / 24（每组全订阅） | 24 × 1,536 ≈ 36,864 | 分钟级，且单分区 1 s 超时会放大 | **估算** |

> 表中“估算”均未实测，仅用于量级判断。任何对外表述都应保留“估算”标注。

---

## 5. 列表性能方案（本轮落地范围）

### 5.1 取数

- 一次进入 / 切集群：`snapshot?refresh=true` → 并行 `topics?page=1&pageSize=500` 与 `groups?page=1&pageSize=500`；三个请求共用同一次 build。
- **修复 >500 截断**：前端按 `total` 循环翻页（`page=2..n`）累加，直到 `rows.length === total`；不改后端 `MAX_PAGE_SIZE`。若后续 Topic 常态 >1,000，再评估后端上限（**待确认**）。
- 60 秒刷新：`snapshot?refresh=false`（走缓存，必要时由 TTL 触发重建）+ 列表同参数重取；**不重拉抽屉**。
- 列表请求不携带 detail 字段；后端 `/topics`、`/groups` 已满足，禁止后续把 `configs` / `partitionDetails` / 成员明细塞回列表。

### 5.2 渲染

- 只渲染当前激活的标签页；未激活面板不重建 DOM。
- 60 秒刷新采用“重建表体 + 保留表头状态”：保留搜索关键字、仅看异常开关、滚动位置，避免刷新把用户正在输入的内容清空（现状 `renderAdminTopics` 会整块重写含 `<input>` 的 HTML）。
- 128 行 × 8 列约 1,024 个单元格，一次性 `innerHTML` 赋值在 10 ms 量级，可接受；不做虚拟滚动，避免过度设计。
- 下拉选项只在 `total` 变化时重建，避免每次刷新重置选中项。

### 5.3 搜索与筛选

- 保持纯前端过滤（现状已实现），输入加 120–150 ms 防抖；过滤只改 `hidden`，不重建行。

### 5.4 抽屉

- 缓存：`clusterId + topic/group` 为键，TTL 60 s；快照刷新时整体失效。
- 并发：切行时取消上一个未完成请求（AbortController），避免慢请求回填覆盖新内容。
- 打开抽屉才发请求；关闭即释放 DOM。

### 5.5 明确不做

- 不改 `KafkaAdminService.build()` 的取数范围与顺序；
- 不做快照分片 / 懒加载快照 / 增量快照；
- 不新增后端接口；
- 不改 DEMO 集群的 MySQL 拼装逻辑。

---

## 6. 风险清单

| 编号 | 风险 | 影响 | 本轮处理 | 建议 |
|---|---|---|---|---|
| R1 | 快照内 O(G×P) 单分区 `listOffsets` | 24 组生产集群首屏可能 10 s+，且与 60 s TTL 冲突（构建比周期还长） | 不改，仅记录 | P8：改为每组一次批量 `listOffsets(全部分区)`，失败再按分区回退 |
| R2 | 缓存 TTL 60 s < 构建耗时 | 刷新永远在重建，CPU/RPC 持续高位 | 不改 | 随 R1 一起解决；或 TTL 自适应（`max(60s, 2×上次构建耗时)`） |
| R3 | `pageSize=500` 静默截断 | >500 Topic 时列表“看起来全了其实少了” | 前端翻页兜底 | 若长期 >1,000，提高上限或改 `all=true` |
| R4 | “大小”列恒为 “—” | 用户误以为采集异常 | 列表去掉该列 | 需要容量时接 `kafka_topic_minute` 或单独 describeLogDirs |
| R5 | 60 s 刷新整块重写含搜索框的表头 | 输入中断、滚动跳回顶部 | 保留表头状态 | 见 §5.2 |
| R6 | 抽屉“懒”只省传输不省构建 | 首次打开仍走已构建模型，命中缓存才快 | 接受 | 与 R1 同批优化 |

---

## 7. 验收指标

| 指标 | 目标 | 方法 |
|---|---|---|
| Admin 首屏（快照 + 两列表，128 Topic / 24 组，局域网） | P95 ≤ 2 s | 浏览器 Network 面板 + 服务端日志时间戳 |
| 60 s 刷新 | 不丢失搜索词 / 筛选态 / 滚动位置 | 手动：输入关键字后等一轮刷新 |
| 列表完整度 | `rows.length === total`，>500 时也成立 | 构造 600 Topic 集群或用 mock total 验证 |
| Topic 抽屉 | 命中缓存 ≤ 300 ms；未命中 ≤ 1 s | Network 面板 |
| 128 行渲染 | 单次 long task < 50 ms | Performance 面板 |
| 快照缓存 | 60 s 内重复进入不触发 build | 服务端 build 日志计数 |

---

## 8. 复现命令（评审用）

```powershell
$base='http://127.0.0.1:9899/api/jarboot'
$login=Invoke-RestMethod -Uri "$base/auth/login" -Method Post `
  -Body @{username='jarboot';password='jarboot'} `
  -ContentType 'application/x-www-form-urlencoded'
$h=@{Authorization="Bearer $($login.data.accessToken)"}

# 快照（强制 / 缓存）
Invoke-WebRequest "$base/plugin-kafka/admin/clusters/hadoop02/snapshot?refresh=true" -Headers $h
Invoke-WebRequest "$base/plugin-kafka/admin/clusters/hadoop02/snapshot?refresh=false" -Headers $h

# 列表（全量）
Invoke-WebRequest "$base/plugin-kafka/admin/clusters/hadoop02/topics?page=1&pageSize=500&includeInternal=true" -Headers $h
Invoke-WebRequest "$base/plugin-kafka/admin/clusters/hadoop02/groups?page=1&pageSize=500" -Headers $h

# 抽屉
Invoke-WebRequest "$base/plugin-kafka/admin/clusters/hadoop02/topics/__consumer_offsets" -Headers $h
```

页面：`http://127.0.0.1:9899/kafka-monitor-plugin/index.html?tab=admin&cluster=hadoop02`

---

## 9. 决策结果（2026-12-09）

| 问题 | 结论 | 落地 |
|---|---|---|
| 是否去掉“大小”列 | **同意** | Topic 表 7 列；抽屉第三张 KPI 改为“状态” |
| Topic 是否 >1,000 | **不会** | 前端 `fetchAdminAll()` 按 `total` 翻页（pageSize=500，上限 8 页），后端 `MAX_PAGE_SIZE` 不动 |
| R1 批量 `listOffsets` | **同意排入 P8** | 本轮不改 `KafkaAdminService` |

## 10. 实施记录

已按 §5 落地（仅 `page/assets/app.js`），实测：

- Topics 表头 7 列、15 行、计数 `15 / 15`；搜索 `user` 后等一轮 60 秒刷新，搜索词与过滤结果均保留；
- Topic 抽屉首次 27 行，关闭后 200 ms 内重开即命中缓存；
- 消费者组抽屉显示 `test_group`（Empty / 0 成员 / 1 订阅 Topic），Topic 筛选下拉可用；
- 周期刷新改为 `refresh=false`，强制重建只发生在进入页面/切集群。

代码位置与缺陷记录见 `docs/design.md` §17.10；README 新增「Admin 列表与抽屉（P7）」。

