package io.github.majianzheng.jarboot.plugin.kafka.config;

import io.github.majianzheng.jarboot.plugin.kafka.dao.SchemaDao;
import org.junit.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * 明细表列名 {@code lag} 改名为 {@code log_offset} 的升级测试。
 *
 * <p>覆盖三种库状态：只有旧列、已是新列、两列都缺；并校验 schema.sql 已按新列名建表。</p>
 */
public class SchemaInitializerLagColumnTest {

    private static final String TABLE = "kafka_partition_lag";

    private final SchemaDao schemaDao = mock(SchemaDao.class);
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final SchemaInitializer initializer = new SchemaInitializer(schemaDao);

    /** 旧库只有 lag 列时，应原地改名并保留历史数据。 */
    @Test
    public void oldLagColumnShouldBeRenamed() {
        when(schemaDao.findTableColumns(jdbc, TABLE)).thenReturn(Arrays.asList(
            "cluster_id", "group_id", "topic", "partition_no", "collect_time",
            "log_end_offset", "committed_offset", "lag", "collected_at"));

        initializer.migratePartitionLagColumns(jdbc);

        verify(schemaDao).renameColumn(jdbc, TABLE, "lag", "log_offset", "BIGINT NOT NULL");
        verify(schemaDao, never()).addColumn(any(JdbcTemplate.class), anyString(), anyString(), anyString());
    }

    /** 已经是新列名的库不重复执行 DDL。 */
    @Test
    public void existingLogOffsetColumnShouldNotBeChanged() {
        when(schemaDao.findTableColumns(jdbc, TABLE)).thenReturn(Arrays.asList(
            "cluster_id", "group_id", "topic", "partition_no", "collect_time",
            "log_end_offset", "committed_offset", "log_offset", "collected_at"));

        initializer.migratePartitionLagColumns(jdbc);

        verify(schemaDao, never()).renameColumn(any(JdbcTemplate.class), anyString(), anyString(), anyString(), anyString());
        verify(schemaDao, never()).addColumn(any(JdbcTemplate.class), anyString(), anyString(), anyString());
    }

    /** 两列都缺的库需要补出新列，避免后续 SQL 找不到列。 */
    @Test
    public void missingColumnShouldBeAdded() {
        when(schemaDao.findTableColumns(jdbc, TABLE)).thenReturn(Arrays.asList(
            "cluster_id", "group_id", "topic", "partition_no", "collect_time",
            "log_end_offset", "committed_offset", "collected_at"));

        initializer.migratePartitionLagColumns(jdbc);

        verify(schemaDao).addColumn(jdbc, TABLE, "log_offset", "BIGINT NOT NULL DEFAULT 0");
        verify(schemaDao, never()).renameColumn(any(JdbcTemplate.class), anyString(), anyString(), anyString(), anyString());
    }

    /** 表还不存在（首次建表未生效）时不做任何迁移动作。 */
    @Test
    public void absentTableShouldSkipMigration() {
        when(schemaDao.findTableColumns(jdbc, TABLE)).thenReturn(Collections.<String>emptyList());

        initializer.migratePartitionLagColumns(jdbc);

        verify(schemaDao).findTableColumns(jdbc, TABLE);
        verifyNoMoreInteractions(schemaDao);
    }

    /** schema.sql 必须按新列名建表，不能再出现旧的 lag 列定义。 */
    @Test
    public void schemaScriptShouldDeclareLogOffset() throws Exception {
        String script;
        try (InputStream stream = getClass().getResourceAsStream("/db/schema.sql")) {
            assertThat(stream).isNotNull();
            script = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
        assertThat(script).contains("log_offset");
        assertThat(script).doesNotContainPattern("(?i)(?<![_a-zA-Z0-9])lag\\s+BIGINT");
    }
}
