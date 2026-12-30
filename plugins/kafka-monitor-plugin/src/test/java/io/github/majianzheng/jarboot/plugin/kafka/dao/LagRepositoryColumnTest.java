package io.github.majianzheng.jarboot.plugin.kafka.dao;

import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import org.junit.Test;
import org.mockito.invocation.Invocation;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

/**
 * Lag 明细写入 SQL 的列名测试：明细值必须落到 {@code log_offset} 列。
 */
public class LagRepositoryColumnTest {

    /** 采集结果里的 logOffset 应按第 8 个参数写入 log_offset 列。 */
    @Test
    public void insertShouldWriteLogOffsetColumn() {
        KafkaDataSourceProvider provider = mock(KafkaDataSourceProvider.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(provider.jdbc()).thenReturn(jdbc);
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(1);

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("clusterId", "c1");
        row.put("groupId", "g1");
        row.put("topic", "t1");
        row.put("partition", 0);
        row.put("collectTime", 1000L);
        row.put("logEnd", 120L);
        row.put("committed", 100L);
        row.put("logOffset", 20L);
        row.put("collectedAt", 2000L);

        int inserted = new LagRepository(provider).insert(Collections.singletonList(row));

        assertThat(inserted).isEqualTo(1);
        Invocation invocation = singleUpdate(jdbc);
        String sql = (String) invocation.getArguments()[0];
        assertThat(sql).contains("committed_offset, log_offset, collected_at");
        assertThat(sql).contains("log_offset = VALUES(log_offset)");
        assertThat(sql).doesNotContain("lag = VALUES(lag)");

        Object[] args = varargsOf(invocation);
        assertThat(args).hasSize(9);
        assertThat(args[7]).isEqualTo(20L);
    }

    /** 小时聚合按 log_offset 求平均和最大值，保持原有 avg_lag/max_lag 口径。 */
    @Test
    public void aggregateHourShouldReadLogOffsetColumn() {
        KafkaDataSourceProvider provider = mock(KafkaDataSourceProvider.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(provider.jdbc()).thenReturn(jdbc);
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(3);

        new LagRepository(provider).aggregateHour(0L, 3_600_000L);

        String sql = (String) singleUpdate(jdbc).getArguments()[0];
        assertThat(sql).contains("ROUND(AVG(log_offset)), MAX(log_offset), COUNT(*)");
        assertThat(sql).doesNotContainPattern("(?i)(?<![_a-zA-Z0-9])lag\\s*\\)");
    }

    /** 取出唯一一次 update 调用。 */
    private Invocation singleUpdate(JdbcTemplate jdbc) {
        List<Invocation> updates = new ArrayList<>();
        for (Invocation invocation : mockingDetails(jdbc).getInvocations()) {
            if ("update".equals(invocation.getMethod().getName())) {
                updates.add(invocation);
            }
        }
        assertThat(updates).hasSize(1);
        return updates.get(0);
    }

    /**
     * 变长参数可能以数组整体传入，也可能被展开成多个参数，这里统一还原成参数数组。
     */
    private Object[] varargsOf(Invocation invocation) {
        Object[] raw = invocation.getArguments();
        if (raw.length == 2 && raw[1] instanceof Object[]) {
            return (Object[]) raw[1];
        }
        Object[] tail = new Object[raw.length - 1];
        System.arraycopy(raw, 1, tail, 0, tail.length);
        return tail;
    }
}
