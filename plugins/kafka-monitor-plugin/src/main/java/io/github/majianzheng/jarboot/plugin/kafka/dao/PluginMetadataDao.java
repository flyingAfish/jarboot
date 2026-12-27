package io.github.majianzheng.jarboot.plugin.kafka.dao;

import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * 字典、插件元数据和数据库概览信息查询。
 */
@Repository
public class PluginMetadataDao {
    private final KafkaDataSourceProvider dataSource;

   /** 创建 {@link PluginMetadataDao} 实例。 */
    public PluginMetadataDao(KafkaDataSourceProvider dataSource) {
        this.dataSource = dataSource;
    }

    /** 查找LookupItems。 */
    public List<String> findLookupItems(String listType) {
        return jdbc().queryForList(
            "SELECT item_value FROM kafka_lookup_item WHERE list_type = ? ORDER BY sort_no",
            String.class, listType);
    }

    /** 查找元数据值。 */
    public String findMetaValue(String key) {
        List<String> values = jdbc().queryForList(
            "SELECT meta_value FROM kafka_plugin_meta WHERE meta_key = ?", String.class, key);
        return values.isEmpty() ? null : values.get(0);
    }

    /** 查找Mysql版本。 */
    public String findMysqlVersion() {
        return jdbc().queryForObject("SELECT VERSION()", String.class);
    }

    /** 查找Schema版本。 */
    public Integer findSchemaVersion() {
        return jdbc().queryForObject(
            "SELECT COALESCE(MAX(version), 0) FROM kafka_schema_version", Integer.class);
    }

    /** 计数Kafka表列表。 */
    public Long countKafkaTables() {
        return jdbc().queryForObject(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() "
                + "AND LEFT(table_name, 6) = 'kafka_'", Long.class);
    }

    /** jdbc。 */
    private JdbcTemplate jdbc() {
        return dataSource.jdbc();
    }
}
