package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.dao.KafkaAdminDao;
import io.github.majianzheng.jarboot.plugin.kafka.dao.PluginMetadataDao;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.LagConfigModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.LagOptionsModel;
import org.springframework.stereotype.Component;

import java.util.Arrays;

/**
 * 配置接口共用的模型组装和参数转换，避免多个 Controller 复制数据库、Lag 配置结构。
 */
@Component
public class ConfigViewAssembler {
    private final PluginConfigStore configStore;
    private final KafkaDataSourceProvider dataSource;
    private final PluginMetadataDao metadataDao;
    private final KafkaAdminDao kafkaAdminDao;

    /** ConfigViewAssembler 方法。 */
    public ConfigViewAssembler(PluginConfigStore configStore, KafkaDataSourceProvider dataSource,
                               PluginMetadataDao metadataDao, KafkaAdminDao kafkaAdminDao) {
        this.configStore = configStore;
        this.dataSource = dataSource;
        this.metadataDao = metadataDao;
        this.kafkaAdminDao = kafkaAdminDao;
    }

    /** Lag视图。 */
    public LagConfigModel lagView() {
        PluginConfig.Lag lag = configStore.get().lag;
        LagConfigModel model = new LagConfigModel();
        model.enabled = lag.enabled;
        model.intervalSeconds = lag.intervalSeconds;
        model.mode = lag.mode;
        model.retentionDays = lag.retentionDays;
        model.hourRetentionDays = lag.hourRetentionDays;
        return model;
    }

    /** Lag可选项。 */
    public LagOptionsModel lagOptions() {
        LagOptionsModel options = new LagOptionsModel();
        options.intervals = Arrays.asList(30, 60, 120, 300);
        options.modes = Arrays.asList("PRIMARY_PER_TOPIC", "ALL_ACTIVE");
        options.retentionDays = Arrays.asList(3, 7, 14);
        options.hourRetentionDays = Arrays.asList(30, 90, 180);
        return options;
    }

    /** 数据库视图。 */
    public DatabaseModel databaseView() {
        PluginConfig.Database db = configStore.get().database;
        DatabaseModel model = new DatabaseModel();
        model.host = db.host;
        model.port = db.port;
        model.name = db.name;
        model.username = db.username;
        model.password = "******";
        model.status = dataSource.statusText();
        model.connected = dataSource.isReady();
        model.needsSetup = !dataSource.isReady();
        model.lastError = dataSource.isReady() ? "" : dataSource.lastError();
        model.path = configStore.path().toString();
        model.version = "";
        model.schemaVersion = 0;
        model.tableCount = 0L;
        model.pool = dataSource.poolStats();
        if (dataSource.isReady()) {
            try {
                model.version = metadataDao.findMysqlVersion();
                Integer schemaVersion = metadataDao.findSchemaVersion();
                model.schemaVersion = schemaVersion == null ? 0 : schemaVersion;
                Long tableCount = metadataDao.countKafkaTables();
                model.tableCount = tableCount == null ? 0L : tableCount;
            } catch (Exception ignored) {
                // 表尚未初始化时保留默认值，页面仍可展示连接状态
            }
        }
        return model;
    }

    /** 整数值。 */
    public int intValue(Object value, int fallback) {
        try {
            return value == null ? fallback : Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** string值。 */
    public String stringValue(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    /** 最近一轮实际采集的分区数，用于 ALL_ACTIVE 容量估算（与 status.capacity 口径一致）。 */
    public int distinctPartitions() {
        try {
            Long count = kafkaAdminDao.countLatestPartitionsGlobal();
            return count == null ? 0 : count.intValue();
        } catch (Exception e) {
            return 0;
        }
    }

    /** 格式Rows。 */
    public String formatRows(long rows) {
        if (rows >= 100_000_000L) {
            return String.format("%.1f 亿", rows / 100_000_000.0);
        }
        if (rows >= 10_000L) {
            return String.format("%.1f 万", rows / 10_000.0);
        }
        return String.valueOf(rows);
    }
}
