# Kafka 生产消费监控插件

Jarboot Server 类型插件，提供 Kafka 集群管理、Topic / 消费者组查询、消费 Lag 采集与趋势、业务生产消费文件采集、分钟级监控统计和采集配置页面。

插件使用独立 MySQL 保存集群配置、Kafka 快照、消费 Lag、文件游标和监控指标；默认不写入演示数据。文档中的 `192.0.2.10`、`kafka-test:9092`、`test-topic`、`test-group` 均为测试示例。

- 适配 Jarboot：`3.5.x`
- 后端：JDK 17、Spring Boot、Kafka Clients `3.6.1`、MySQL Connector/J `8.0.33`
- 前端：Vue 3 + Element Plus，在插件自己的 `frontend/` 目录构建，构建目标兼容 Chrome/Edge 80、Firefox 72
- API 前缀：`/api/jarboot/plugin-kafka`

## 功能概览

页面包含三个主页签：

1. **监控概览**：生产/消费 KPI、速率曲线、Topic 明细、分钟数据、节点筛选和采集延迟提示。
2. **Kafka Admin**：集群概览、Topics、Groups、Topic 消费情况。
3. **采集配置**：MySQL 接入、文件采集目录、Lag 采集参数和运行状态。

数据库不可用时，前端会进入首次接入向导，支持测试数据库表单、创建数据库、保存加密配置和幂等建表。

### Kafka Admin

- 多集群新增、编辑、删除、连接测试。
- `PLAINTEXT`、`SASL_PLAINTEXT`、`SASL_SSL`、`SSL` 等连接配置；Kafka 密码、Truststore 密码加密入库。
- LIVE 集群实时读取 Broker、Topic、分区、副本、消费者组、成员和位点信息。
- 历史快照集群读取 MySQL 中最近一次采集结果。
- Topic / Group 列表筛选、分页、抽屉详情、分区明细、成员分配和消费 Lag。
- Topic 消费情况支持按 Topic、Group 组合筛选，展示最新批次、分区明细、速率和趋势。
- 单个消费者组或分区读取失败时按组/分区降级，并在采集结果中返回 warnings，不影响其他组落库。

### 消费 Lag 采集

- 仅采集 `source_type=LIVE` 的集群。
- `ALL_ACTIVE`：采集所有可读取位点的消费者组，包括 Empty 组。
- `PRIMARY_PER_TOPIC`：每个 Topic 只采集主消费组。
- 默认每 60 秒采集一轮，可配置范围为 10～3600 秒。
- Lag 明细默认保留 7 天，小时聚合默认保留 30 天。
- 没有提交位点的 Topic/分区显示为空态，不写入 `0` 冒充真实 Lag。
- 大容量模式有行数估算和二次确认：`ALL_ACTIVE` 预计 7 天写入达到 1 亿行时，需要前端显式确认。
- 查询护栏：趋势时间跨度最多 7 天，曲线分区最多 128 条；最新明细默认上限 2000 行、硬上限 5000 行。

### 文件采集与监控统计

业务程序按天输出 JSON / JSONL 快照后，插件可通过 SFTP、本机目录或挂载目录读取并解析为分钟指标。

示例：

```json
{
  "date": "2026-12-27",
  "updateTime": "2026-12-27 09:20:36",
  "updateTs": 1798305636688,
  "produceSuccess": {
    "test-topic-a": 2039,
    "test-topic-b": 1820
  },
  "consumeSuccess": {
    "test-topic-a": 2011,
    "test-topic-b": 1798
  },
  "produceFail": {}
}
```

- `produceSuccess`、`consumeSuccess`、`produceFail` 默认按当天累计值处理，首次见到只建立基线，跨天自动切换基线。
- SFTP 支持密码和私钥认证；LOCAL / MOUNT 按本机路径读取。
- 文件游标由字节位置和文件指纹维护，文件被覆盖或截断时重新读取，并通过业务时间戳避免重复累计。
- 多个采集节点应分别配置目录并绑定不同 `nodeId`。
- 监控概览来自业务快照解析结果，不是 Kafka JMX 指标。

## 目录结构

当前后端 `controller`、`server`、`dao` 三层均为扁平包，不再按领域建立子包。

```text
plugins/kafka-monitor-plugin/
├── frontend/                             # 插件独立前端构建工程
│   ├── package.json
│   ├── package-lock.json
│   ├── vite.config.ts
│   └── src/                              # Vue 3 插件源码
│       ├── App.vue
│       ├── index.ts
│       ├── api/
│       ├── components/
│       └── views/
├── src/main/java/io/github/majianzheng/jarboot/plugin/kafka/
│   ├── KafkaMonitorPlugin.java
│   ├── controller/                       # HTTP 接口、参数和响应组装
│   ├── server/                           # 有状态业务服务、采集器和调度组件
│   ├── dao/                              # JdbcTemplate 和 SQL 访问
│   ├── utils/                            # 快照解析、容量估算、查询护栏等无状态工具
│   ├── client/                           # Kafka Admin、SFTP、文件源等外部客户端
│   ├── config/                           # 插件配置、数据源、加密、建表迁移
│   ├── model/                            # source/config/lag/system/ingest 等响应与领域模型
│   └── common/                           # 过滤器、事务等宿主通用组件
├── src/main/resources/
│   ├── META-INF/jarboot-plugin.properties
│   ├── db/schema.sql                     # 22 张 kafka_* 表的幂等建表脚本
│   └── page/                             # 构建后的插件页面资源
└── src/test/java/                        # 解析、容量、护栏、配置和校验测试
```

## 环境要求

- Jarboot Server `3.5.x`。
- JDK 17 及以上构建/运行。
- MySQL 5.7 或 8.0；当前版本在 MySQL 5.7 上完成过实际验证。
- 网络可达目标 Kafka Broker；如使用 SFTP 采集，还需可达对应文件服务器的 22 端口或自定义 SSH 端口。
- 浏览器使用 Chrome/Edge 80+、Firefox 72+；旧内核由宿主和插件构建目标共同保证语法兼容。

## 构建

在 Jarboot 仓库根目录执行后端构建：

```powershell
mvn -pl plugins/kafka-monitor-plugin -am test
mvn -pl plugins/kafka-monitor-plugin -am package -DskipTests
```

产物：

```text
plugins/kafka-monitor-plugin/target/kafka-monitor-plugin.jar
```

只有修改 `frontend/src` 后才需要重新构建前端。前端构建链位于插件自己的 `frontend/` 目录：

```powershell
cd plugins/kafka-monitor-plugin/frontend
npm install
npm run build
```

构建结果直接写入：

```text
plugins/kafka-monitor-plugin/src/main/resources/page/index.js
plugins/kafka-monitor-plugin/src/main/resources/page/index.css
```

## 部署与访问

1. 将 `kafka-monitor-plugin.jar` 复制到：

   ```text
   {JARBOOT_HOME}/plugins/server/
   ```

2. 重启 Jarboot Server。
3. 通过 Jarboot 控制台进入 **KAFKA 管理** 菜单，或直接访问：

   ```text
   http://127.0.0.1:9899/jarboot/index.html#/plugins/page/server/kafka-monitor-plugin
   ```

4. 首次进入时按页面向导配置 MySQL：
   - 填写 Host、Port、数据库名、用户名和密码。
   - 可先执行表单连接测试；数据库不存在时可选择自动创建。
   - 初始化只执行幂等建表和必要的旧库列迁移，不主动 DROP 业务表。
5. 在 **Kafka Admin** 中新增 LIVE 集群，例如：

   ```text
   集群标识：test-kafka
   Bootstrap：192.0.2.10:9092
   安全协议：PLAINTEXT
   ```

6. 如需消费 Lag 趋势，在 **采集配置** 中确认 Lag 采集已启用。
7. 如需业务生产消费统计，再添加 SFTP / 本地采集目录。

如果部署环境使用 exploded 静态资源目录且页面未随 JAR 自动刷新，可将 `src/main/resources/page/` 同步到：

```text
{JARBOOT_HOME}/fe/kafka-monitor-plugin/
```

然后刷新浏览器缓存。

## 配置文件

插件本地配置文件位于：

```text
{JARBOOT_HOME}/conf/kafka-monitor/config.json
```

主要保存：

- MySQL Host、Port、库名、用户名、连接参数和加密密码。
- 文件扫描间隔与采集目录。
- Lag 采集开关、周期、模式和保留天数。
- 插件独立 AES 密钥 `security.aesKey`。

Kafka 集群连接信息保存在 MySQL 的 `kafka_cluster` 表中，密码同样加密存储。

支持以下非敏感环境变量覆盖：

```text
KAFKA_MONITOR_DB_HOST
KAFKA_MONITOR_DB_PORT
KAFKA_MONITOR_DB_NAME
KAFKA_MONITOR_DB_USER
KAFKA_MONITOR_DB_PARAMS
KAFKA_MONITOR_SEED_MOCK
```

数据库密码不通过环境变量覆盖，只从 `config.json` 读取密文并在内存中解密。请按最小权限保护 `conf/kafka-monitor/config.json`。

## 主要 HTTP 接口

所有接口都需要 Jarboot 登录态；主要写操作要求 `KAFKA_MONITOR_ADMIN` 权限并记录审计日志。

### 系统配置

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/status` | 插件、数据库和采集状态 |
| GET | `/config` | 全局配置视图 |
| PUT | `/config` | 修改全局扫描配置 |
| GET | `/bootstrap` | 页面初始化选项和节点列表 |

### MySQL 接入

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/config/database` | 获取数据库配置视图，密码掩码 |
| PUT | `/config/database` | 保存并尝试连接数据库 |
| POST | `/config/database/test` | 测试当前已保存连接 |
| POST | `/config/database/test-form` | 测试表单中的连接信息 |
| POST | `/config/database/initialize` | 创建数据库（可选）、保存配置并幂等建表 |
| POST | `/config/database/rebuild` | 明确的维护操作：重建插件数据表 |

### Lag 采集

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/config/lag` | Lag 配置、容量估算和保留策略 |
| PUT | `/config/lag` | 修改采集开关、周期、模式和保留天数 |
| GET | `/lag/status` | 调度状态、最近执行结果和错误信息 |
| POST | `/lag/collect` | 立即执行一轮采集 |

### Kafka 集群与 Admin

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/admin/clusters` | 集群列表 |
| POST | `/admin/clusters` | 新增集群 |
| PUT | `/admin/clusters/{clusterId}` | 编辑集群 |
| DELETE | `/admin/clusters/{clusterId}` | 删除集群配置及关联快照数据 |
| POST | `/admin/clusters/test` | 集群连接测试 |
| GET | `/admin/clusters/{clusterId}/snapshot` | 集群概览快照 |
| GET | `/admin/clusters/{clusterId}/topics` | Topic 分页列表 |
| GET | `/admin/clusters/{clusterId}/topics/{topic}` | Topic 配置、分区和副本详情 |
| GET | `/admin/clusters/{clusterId}/groups` | 消费者组分页列表 |
| GET | `/admin/clusters/{clusterId}/groups/{group}` | 消费者组成员、位点和分配详情 |
| GET | `/admin/clusters/{clusterId}/consumption/latest` | 最新消费批次、选项、汇总和分页明细 |
| GET | `/admin/clusters/{clusterId}/consumption/{topic}/partitions` | 指定 Topic/Group 的分区 Lag |
| GET | `/admin/clusters/{clusterId}/consumption/{topic}/trend` | 消费 Lag 趋势 |

### 文件采集

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/directories` | 采集目录配置列表 |
| POST | `/directories` | 新增采集目录 |
| PUT | `/directories/{id}` | 编辑采集目录 |
| DELETE | `/directories/{id}` | 删除目录配置，历史指标和游标按实现保留 |
| POST | `/directories/{id}/enable` | 启用或暂停目录 |
| POST | `/directories/{id}/test` | 测试连接、列目录和文件解析 |
| POST | `/directories/{id}/sync` | 立即同步指定目录 |
| GET | `/stats/sources` | 目录运行状态 |
| POST | `/stats/refresh` | 立即触发扫描 |

### 监控统计

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/stats/overview` | 概览 KPI、趋势和 Topic 汇总 |
| GET | `/stats/topics/{topic}` | Topic 统计详情 |
| GET | `/stats/topics/{topic}/minutes` | Topic 分钟明细 |

## 数据与迁移

- 建表脚本：`src/main/resources/db/schema.sql`。
- 当前包含 22 张 `kafka_*` 表，覆盖集群、Broker、Topic、Group、分钟指标、文件游标、Lag 明细/小时聚合、采集运行记录和插件元数据。
- 插件启动时会执行幂等 schema 检查和旧库列类型修正；例如 `kafka_plugin_meta.meta_value` 会从旧的短文本类型扩展为 `TEXT`。
- Lag 运行结果等大 JSON 写入前会按长度收敛错误样例，避免超过字段长度。
- `kafka_plugin_config` 保存插件运行配置，`kafka_plugin_meta` 保存 schema 版本和采集元信息。

## 测试

执行插件及依赖模块测试：

```powershell
mvn -pl plugins/kafka-monitor-plugin -am test
```

测试覆盖：

- 业务快照解析和坏行处理。
- Lag 容量估算与阈值边界。
- 趋势查询时间跨度、曲线数量和分页限制。
- 数据库/采集配置相关组件。
- Bootstrap 主机端口校验。

前端修改后建议在插件前端目录执行：

```powershell
cd plugins/kafka-monitor-plugin/frontend
npm run build
```

并在浏览器中验证监控概览、Topics/Groups 筛选、Topic 消费情况、采集配置和数据库向导。

## 常见问题

### 数据库连接失败

- 在接入向导中先使用“测试表单连接”确认 Host、端口、账号密码和库名。
- MySQL 5.7 需保证账号允许从 Jarboot 所在主机连接。
- 保存失败时后端会恢复旧数据库配置，不会用不可用配置覆盖原连接。

### LIVE 集群部分 Group 超时

Kafka Broker 的 `advertised.listeners` 配置为不可达地址、Controller 或 Group Coordinator 响应慢时，可能出现部分组描述超时。插件会隔离该组错误并继续采集其他组，可在采集结果 warnings 或服务日志中查看具体集群和组。

### 页面筛选后没有立即刷新

Admin 列表的搜索框使用防抖自动查询，下拉框、复选框和数字框变更后立即刷新，同时保留“查询”按钮；集群新增/编辑表单属于录入场景，不会边输入边请求列表。

### 旧浏览器页面空白

确认使用的是当前构建产物，且宿主 `jarboot-ui2` 已包含 `Object.hasOwn` 等必要 polyfill。插件构建目标为 ES2019 和 `chrome80/edge80/firefox72` CSS 目标。

## 历史设计与验收材料

- [Admin 快照与列表性能](docs/p7-admin-snapshot-and-list-performance.md)
- [P10 兼容性验收报告](docs/p10-acceptance-report.md)
- [P12 全量验收报告](docs/p12-acceptance-report.md)
- [真实 Lag 一致性修复](docs/p13-real-lag-consistency.md)
- [即时筛选与旧内核兼容](docs/p14-instant-filter-compat.md)
- [MySQL 首次接入向导](docs/p15-database-setup-wizard.md)
