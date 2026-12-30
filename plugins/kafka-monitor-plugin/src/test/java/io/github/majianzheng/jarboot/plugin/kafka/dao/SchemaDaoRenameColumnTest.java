package io.github.majianzheng.jarboot.plugin.kafka.dao;

import org.junit.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * 列改名 SQL 测试：旧列名 {@code lag} 在 MySQL 8 是保留字，必须用反引号包裹。
 */
public class SchemaDaoRenameColumnTest {

    /** 生成的 ALTER 语句必须给表和两个列名都加反引号。 */
    @Test
    public void renameColumnShouldQuoteIdentifiers() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);

        new SchemaDao().renameColumn(jdbc, "kafka_partition_lag", "lag", "log_offset", "BIGINT NOT NULL");

        verify(jdbc).execute("ALTER TABLE `kafka_partition_lag` CHANGE COLUMN `lag` `log_offset` BIGINT NOT NULL");
    }
}
