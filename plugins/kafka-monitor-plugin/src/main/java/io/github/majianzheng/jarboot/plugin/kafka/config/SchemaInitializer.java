package io.github.majianzheng.jarboot.plugin.kafka.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import io.github.majianzheng.jarboot.plugin.kafka.dao.SchemaDao;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;

/**
 * 建表与联调种子初始化。建表幂等；种子只在显式开启 {@code seedMockOnEmpty} 且 {@code kafka_plugin_meta.seed_version} 缺失时执行。
 */
@Component
public class SchemaInitializer {
    /** log。 */
    private static final Logger log = LoggerFactory.getLogger(SchemaInitializer.class);

    /** schema Dao。 */
    private final SchemaDao schemaDao;

   /** 创建 {@link SchemaInitializer} 实例。 */
    public SchemaInitializer(SchemaDao schemaDao) {
        this.schemaDao = schemaDao;
    }

    /** 初始化。 */
    public synchronized void initialize(JdbcTemplate jdbc, boolean seed) {
        DataSource dataSource = jdbc.getDataSource();
        execute(dataSource, "db/schema.sql");
        migrateClusterColumns(jdbc);
        migrateCursorColumns(jdbc);
        migratePluginMetaColumns(jdbc);
        migratePartitionLagColumns(jdbc);
        if (!seed) {
            return;
        }
        Integer seeded;
        try {
            seeded = schemaDao.countSeedVersion(jdbc);
        } catch (Exception e) {
            log.warn("[kafka-monitor-plugin] 检查种子状态失败: {}", e.getMessage());
            return;
        }
        if (seeded != null && seeded > 0) {
            return;
        }
        execute(dataSource, "db/seed-mock.sql");
        log.info("[kafka-monitor-plugin] 联调种子数据已写入 MySQL");
    }

    /** seed。 */
    public synchronized void seed(JdbcTemplate jdbc) {
        execute(jdbc.getDataSource(), "db/seed-mock.sql");
    }

    /**
     * 删除插件表后重新建表；联调环境下可同时灌入种子数据。仅供「重新建表」使用，会清空插件数据。
     */
    public synchronized void rebuild(JdbcTemplate jdbc, boolean seed) {
        schemaDao.dropAllTables(jdbc);
        initialize(jdbc, seed);
    }

    /** migrate集群Columns。 */
    private void migrateClusterColumns(JdbcTemplate jdbc) {
        String table = "kafka_cluster";
        java.util.Set<String> columns = new java.util.HashSet<>(schemaDao.findTableColumns(jdbc, table));
        addColumn(jdbc, table, columns, "security_username", "VARCHAR(128) NULL");
        addColumn(jdbc, table, columns, "security_password", "VARCHAR(512) NULL");
        addColumn(jdbc, table, columns, "truststore_path", "VARCHAR(512) NULL");
        addColumn(jdbc, table, columns, "truststore_password", "VARCHAR(512) NULL");
        addColumn(jdbc, table, columns, "request_timeout_ms", "INT NOT NULL DEFAULT 12000");
        addColumn(jdbc, table, columns, "source_type", "VARCHAR(16) NOT NULL DEFAULT 'DEMO'");
    }

    /** migrateCursorColumns。 */
    private void migrateCursorColumns(JdbcTemplate jdbc) {
        String table = "kafka_file_cursor";
        java.util.Set<String> columns = new java.util.HashSet<>(schemaDao.findTableColumns(jdbc, table));
        addColumn(jdbc, table, columns, "missing_since", "BIGINT NULL");
    }

    /** migrate插件元数据Columns。 */
    private void migratePluginMetaColumns(JdbcTemplate jdbc) {
        String dataType = schemaDao.findColumnDataType(jdbc, "kafka_plugin_meta", "meta_value");
        if (dataType != null && !dataType.toLowerCase().contains("text")) {
            schemaDao.modifyColumn(jdbc, "kafka_plugin_meta", "meta_value", "TEXT NOT NULL");
            log.info("[kafka-monitor-plugin] 表 kafka_plugin_meta.meta_value 已扩容为 TEXT");
        }
    }

    /**
     * 明细表 {@code kafka_partition_lag} 的旧列 {@code lag} 改名为 {@code log_offset}。
     *
     * <p>存在的旧库需要保留历史明细，因此用 {@code CHANGE COLUMN} 原地改名，不重建表；
     * 新库已由 schema.sql 直接建出 {@code log_offset}，这里只做缺失补齐。</p>
     *
     * <p>包级可见，便于单测直接验证迁移分支。</p>
     */
    void migratePartitionLagColumns(JdbcTemplate jdbc) {
        String table = "kafka_partition_lag";
        java.util.Set<String> columns = new java.util.HashSet<>(schemaDao.findTableColumns(jdbc, table));
        if (columns.isEmpty()) {
            return;
        }
        boolean hasOld = columns.stream().anyMatch(item -> "lag".equalsIgnoreCase(item));
        boolean hasNew = columns.stream().anyMatch(item -> "log_offset".equalsIgnoreCase(item));
        if (hasOld && !hasNew) {
            schemaDao.renameColumn(jdbc, table, "lag", "log_offset", "BIGINT NOT NULL");
            log.info("[kafka-monitor-plugin] 表 {} 的列 lag 已改名为 log_offset", table);
            return;
        }
        addColumn(jdbc, table, columns, "log_offset", "BIGINT NOT NULL DEFAULT 0");
    }

    /** addColumn 方法。 */
    private void addColumn(JdbcTemplate jdbc, String table, java.util.Set<String> columns,
                           String column, String definition) {
        if (columns.contains(column)) {
            return;
        }
        String upper = column.toUpperCase();
        if (columns.stream().anyMatch(item -> item != null && upper.equals(item.toUpperCase()))) {
            return;
        }
        schemaDao.addColumn(jdbc, table, column, definition);
        columns.add(column);
        log.info("[kafka-monitor-plugin] 表 {} 已增加列 {}", table, column);
    }

    /** 执行。 */
    private void execute(DataSource dataSource, String classpath) {
        ResourceDatabasePopulator populator = new ResourceDatabasePopulator();
        populator.setSqlScriptEncoding("UTF-8");
        populator.setContinueOnError(false);
        populator.addScript(new ClassPathResource(classpath));
        populator.execute(dataSource);
    }
}
