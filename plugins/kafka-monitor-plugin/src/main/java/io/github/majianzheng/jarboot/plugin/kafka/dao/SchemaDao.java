package io.github.majianzheng.jarboot.plugin.kafka.dao;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * 插件表结构迁移、种子版本和重建表的数据访问层。
 * 建表和种子数据主体仍由 classpath 下的幂等 SQL 脚本执行。
 */
@Repository
public class SchemaDao {

    /** 计数Seed版本。 */
    public Integer countSeedVersion(JdbcTemplate jdbc) {
        return jdbc.queryForObject(
            "SELECT COUNT(*) FROM kafka_plugin_meta WHERE meta_key = 'seed_version'", Integer.class);
    }

    /** 查找表Columns。 */
    public List<String> findTableColumns(JdbcTemplate jdbc, String tableName) {
        return jdbc.queryForList(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                + "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            String.class, tableName);
    }

    /** addColumn。 */
    public void addColumn(JdbcTemplate jdbc, String tableName, String column, String definition) {
        jdbc.execute("ALTER TABLE " + tableName + " ADD COLUMN " + column + " " + definition);
    }

    /** 查找ColumnDataType。 */
    public String findColumnDataType(JdbcTemplate jdbc, String tableName, String columnName) {
        List<String> types = jdbc.queryForList(
            "SELECT DATA_TYPE FROM information_schema.COLUMNS "
                + "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?",
            String.class, tableName, columnName);
        return types.isEmpty() ? null : types.get(0);
    }

    /** modifyColumn。 */
    public void modifyColumn(JdbcTemplate jdbc, String tableName, String columnName, String definition) {
        jdbc.execute("ALTER TABLE " + tableName + " MODIFY COLUMN " + columnName + " " + definition);
    }

    /**
     * 重命名列，保留历史数据。
     *
     * <p>标识符统一用反引号包裹：旧列名 {@code lag} 在 MySQL 8 中是保留字（窗口函数 LAG），
     * 不加反引号会直接抛语法错误 1064。</p>
     */
    public void renameColumn(JdbcTemplate jdbc, String tableName, String oldColumn, String newColumn,
                             String definition) {
        jdbc.execute("ALTER TABLE `" + tableName + "` CHANGE COLUMN `" + oldColumn + "` `" + newColumn + "` "
            + definition);
    }

    /** dropAll表列表。 */
    public void dropAllTables(JdbcTemplate jdbc) {
        jdbc.execute("DROP TABLE IF EXISTS kafka_group_assignment, kafka_group_member, kafka_group_subscription, "
            + "kafka_consumer_group, kafka_topic_partition, kafka_topic_config, kafka_topic_meta, "
            + "kafka_partition_lag_hour, kafka_partition_lag, kafka_topic_minute, kafka_counter_state, "
            + "kafka_file_cursor, kafka_collect_run, kafka_monitor_topic_node, kafka_monitor_topic, "
            + "kafka_monitor_node, kafka_lookup_item, kafka_cluster_broker, kafka_cluster, "
            + "kafka_schema_version, kafka_plugin_meta, kafka_plugin_config");
    }
}
