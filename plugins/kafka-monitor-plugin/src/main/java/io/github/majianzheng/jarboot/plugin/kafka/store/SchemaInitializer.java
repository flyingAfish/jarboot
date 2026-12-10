package io.github.majianzheng.jarboot.plugin.kafka.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;

/**
 * 建表与联调种子初始化。建表幂等；种子只在显式开启 {@code seedMockOnEmpty} 且 {@code kafka_plugin_meta.seed_version} 缺失时执行。
 */
@Component
public class SchemaInitializer {
    private static final Logger log = LoggerFactory.getLogger(SchemaInitializer.class);

    public synchronized void initialize(JdbcTemplate jdbc, boolean seed) {
        DataSource dataSource = jdbc.getDataSource();
        execute(dataSource, "db/schema.sql");
        migrateClusterColumns(jdbc);
        migrateCursorColumns(jdbc);
        if (!seed) {
            return;
        }
        Integer seeded;
        try {
            seeded = jdbc.queryForObject(
                "SELECT COUNT(*) FROM kafka_plugin_meta WHERE meta_key = 'seed_version'", Integer.class);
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

    public synchronized void seed(JdbcTemplate jdbc) {
        execute(jdbc.getDataSource(), "db/seed-mock.sql");
    }

    /**
     * 删除插件表后重新建表；联调环境下可同时灌入种子数据。仅供「重新建表」使用，会清空插件数据。
     */
    public synchronized void rebuild(JdbcTemplate jdbc, boolean seed) {
        jdbc.execute("DROP TABLE IF EXISTS kafka_group_assignment, kafka_group_member, kafka_group_subscription, "
            + "kafka_consumer_group, kafka_topic_partition, kafka_topic_config, kafka_topic_meta, "
            + "kafka_partition_lag_hour, kafka_partition_lag, kafka_topic_minute, kafka_counter_state, "
            + "kafka_file_cursor, kafka_collect_run, kafka_monitor_topic_node, kafka_monitor_topic, "
            + "kafka_monitor_node, kafka_lookup_item, kafka_cluster_broker, kafka_cluster, "
            + "kafka_schema_version, kafka_plugin_meta, kafka_plugin_config");
        initialize(jdbc, seed);
    }

    private void migrateClusterColumns(JdbcTemplate jdbc) {
        String table = "kafka_cluster";
        java.util.Set<String> columns = new java.util.HashSet<>(jdbc.queryForList(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            String.class, table));
        addColumn(jdbc, table, columns, "security_username", "VARCHAR(128) NULL");
        addColumn(jdbc, table, columns, "security_password", "VARCHAR(512) NULL");
        addColumn(jdbc, table, columns, "truststore_path", "VARCHAR(512) NULL");
        addColumn(jdbc, table, columns, "truststore_password", "VARCHAR(512) NULL");
        addColumn(jdbc, table, columns, "request_timeout_ms", "INT NOT NULL DEFAULT 12000");
        addColumn(jdbc, table, columns, "source_type", "VARCHAR(16) NOT NULL DEFAULT 'DEMO'");
    }

    private void migrateCursorColumns(JdbcTemplate jdbc) {
        String table = "kafka_file_cursor";
        java.util.Set<String> columns = new java.util.HashSet<>(jdbc.queryForList(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            String.class, table));
        addColumn(jdbc, table, columns, "missing_since", "BIGINT NULL");
    }

    private void addColumn(JdbcTemplate jdbc, String table, java.util.Set<String> columns,
                           String column, String definition) {
        if (columns.contains(column)) {
            return;
        }
        String upper = column.toUpperCase();
        if (columns.stream().anyMatch(item -> item != null && upper.equals(item.toUpperCase()))) {
            return;
        }
        jdbc.execute("ALTER TABLE " + table + " ADD COLUMN " + column + " " + definition);
        columns.add(column);
        log.info("[kafka-monitor-plugin] 表 {} 已增加列 {}", table, column);
    }

    private void execute(DataSource dataSource, String classpath) {
        ResourceDatabasePopulator populator = new ResourceDatabasePopulator();
        populator.setSqlScriptEncoding("UTF-8");
        populator.setContinueOnError(false);
        populator.addScript(new ClassPathResource(classpath));
        populator.execute(dataSource);
    }
}
