# Kafka 生产消费监控插件

Jarboot server 类型插件，提供 Kafka 生产/消费监控、Topic 明细、只读集群管理与消费延迟趋势。当前版本已接入插件 MySQL 与 Kafka Admin API；Admin 页对 `LIVE` 集群读取真实集群、Topic、分区副本和消费者组元数据，`DEMO` 种子集群保留为样例数据。

## 目录

```
plugins/kafka-monitor-plugin/
├── pom.xml
├── docs/
│   ├── design.md                 # 设计文档（v0.4 口径）
│   └── prototype/                # 验收原型与截图
└── src/main/
    ├── java/io/github/majianzheng/jarboot/plugin/kafka/
    │   └── KafkaMonitorPlugin.java
    └── resources/
        ├── META-INF/jarboot-plugin.properties
        └── page/
            ├── index.html         # 页面入口
            ├── assets/app.css
            ├── assets/app.js
            └── data/mock-data.js  # 原型 mock 数据
```

## 本地预览

直接用浏览器打开：

```
src/main/resources/page/index.html?theme=dark
```

支持通过 URL 参数直达页面状态：

- `?tab=overview|config|admin`
- `?tab=admin&admin=overview|topics|groups|consumption`
- `?cluster=hadoop02|prod-east|prod-west|test`
- `?ctopic=risk-alert`

页面会优先读取父窗口通过 `postMessage` 传入的主题，也支持 URL 上的 `theme=dark|light`。

## 构建与部署

```powershell
mvn -pl plugins/kafka-monitor-plugin -am -DskipTests package
```

产物为 `target/kafka-monitor-plugin.jar`，复制到 `{JARBOOT_HOME}\plugins\server\` 后重启 Jarboot Server。页面入口：

```
http://localhost:9899/kafka-monitor-plugin/index.html
```

## 当前边界

- 监控页读取插件 MySQL 的分钟指标；Admin 页对 `LIVE` 集群走 Kafka AdminClient，`DEMO` 集群仍展示种子数据；
- Admin 只读：进入页面或切换集群拉一次全量快照，页面激活期间每 60 秒刷新；
- Topic 列表与消费者组列表均全量展示，点击行按需加载单个 Topic / Group 详情；
- 消费者组的 Lag、分区消费进度和消费延迟趋势依赖批次 3 的按分钟采集，当前 live 集群显示空态；
- 若 Kafka Broker 的 `advertised.listeners` 指向 `localhost` 或不可达地址，Topic 元数据可读但消费者组接口会降级，页面会给出提示；
- 插件数据库只支持 MySQL。

数据字段与替换方式见 `src/main/resources/page/data/README.md`；完整业务口径见 `docs/design.md`。
