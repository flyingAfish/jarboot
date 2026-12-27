# P15 MySQL 首次接入与一键建库初始化

## 背景

插件使用独立 MySQL 保存监控数据。首次部署时，如果默认账号、密码、数据库名或库权限不匹配，连接池会初始化失败；原有配置页只能在“目标库已存在”的前提下保存并重连，无法完成建库，也缺少首次进入插件时的明确引导。

本次改造补齐“测试 MySQL 服务连接 → 创建数据库（可选）→ 保存加密配置 → 建立连接池 → 幂等初始化表结构”的闭环。

## 交互行为

### 首次接入向导

当 `/config/database` 返回 `connected=false` 或 `needsSetup=true` 时，插件根组件只展示数据库初始化页，不挂载监控概览、Kafka Admin 和采集配置，避免各子页面同时抛出 MySQL 未连接错误。

页面提供：

- MySQL 主机、端口、数据库名、用户名、密码表单。
- 当前连接错误和本地配置文件路径。
- **测试连接**：不保存配置，只验证 MySQL 服务、账号密码以及数据库是否存在。
- **创建数据库并初始化**：执行 `CREATE DATABASE IF NOT EXISTS`，保存连接配置并执行现有幂等建表脚本。
- **仅初始化表**：适用于 DBA 已预先建库，或业务账号没有 `CREATE DATABASE` 权限的场景。

初始化成功后自动进入插件主界面。

### 采集配置页增强

“采集配置 → 插件 MySQL”保留原有能力，并新增：

- 表单连接测试。
- 创建库并初始化。
- 仅初始化表。
- 最近一次连接错误提示。
- 版本、`kafka_` 表数量和 Schema 版本展示。

“重建数据表”仍是独立的高风险操作，会 DROP 并重建插件表；首次初始化不会调用该接口，也不会删除已有数据。

## 后端接口

统一前缀：`/api/jarboot/plugin-kafka`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/config/database` | 增加 `connected`、`needsSetup`、`lastError` 字段。 |
| POST | `/config/database/test-form` | 使用页面表单测试 MySQL 服务连接，不保存配置；密码为 `******` 或空时使用已保存密码。 |
| POST | `/config/database/initialize` | 参数 `createDatabase=true|false`。创建库（可选）、验证目标库、保存配置、建立连接池并执行表结构初始化。 |

原有接口保持不变：

- `PUT /config/database`：普通保存并重连；连接失败时恢复原配置。
- `POST /config/database/test`：测试当前已保存连接。
- `POST /config/database/rebuild`：危险的删表重建操作。

## 实现说明

### 新增类

`DatabaseSetupService` 负责：

1. 校验主机、端口、数据库名和用户名。
2. 使用不指定库名的 JDBC URL 测试 MySQL Server 连接。
3. 查询 `information_schema.SCHEMATA` 判断目标库是否可见。
4. 使用反引号包裹已校验的库名执行：

```sql
CREATE DATABASE IF NOT EXISTS `<database>`
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_bin;
```

5. 在写入配置前验证目标库连接，避免错误库名或权限问题覆盖当前可用配置。
6. 保存加密密码并调用 `KafkaDataSourceProvider.connect()`。
7. 由现有 `SchemaInitializer` 执行 `db/schema.sql` 和增量迁移。

数据库名限制为 1–64 位字母、数字、下划线、中划线或 `$`，避免把未校验的标识符拼入 DDL。

### 修改文件

后端：

- `store/DatabaseSetupService.java`：新增建库和初始化编排。
- `controller/KafkaMonitorController.java`：新增测试表单、初始化接口，并扩展数据库状态视图。

前端：

- `views/DatabaseSetupView.vue`：新增首次接入向导。
- `App.vue`：根据数据库连接状态切换向导和主界面。
- `views/ConfigView.vue`：增加测试表单、建库初始化、仅初始化表和错误提示。
- `api/config.ts`：补充接口类型和请求方法。

构建：

- `jarboot-ui2/vite.kafka-plugin.config.ts`：新增 Kafka 插件独立构建配置。
- `jarboot-ui2/package.json`：新增 `build:plugin-kafka` 命令。

## 验证结果

### 自动化与构建

- 插件后端 `mvn test`：22 项测试全部通过。
- 前端 `npm run build:plugin-kafka`：构建成功，产物为 `page/index.js` 和 `page/index.css`。
- 构建目标保持 ES2019，CSS 目标包含 Chrome 80、Edge 80、Firefox 72。

### 真实 MySQL 验证

使用测试 MySQL 5.7.x 和已存在的插件库验证：

- 表单测试返回数据库已存在和 MySQL 版本。
- `createDatabase=true` 初始化成功，已有 22 张 `kafka_` 表保留，Schema 版本为 4。
- 配置页“测试表单”和“仅初始化表”均发出正确请求并成功返回。
- 临时将端口改为不可用后重启，插件主界面被初始化向导拦截，并展示连接错误。
- 在向导中恢复正确端口并执行初始化后，自动进入监控概览，接口最终返回 `connected=true`、`needsSetup=false`。

## 权限说明

- “创建数据库并初始化”要求数据库账号具备 `CREATE DATABASE`、`CREATE TABLE`、`ALTER TABLE`、`INDEX` 等权限。
- 如果账号只能访问 DBA 预建库，请使用“仅初始化表”。
- 密码仍通过插件本地 AES 密钥加密后写入 `conf/kafka-monitor/config.json`，接口只返回 `******`。
