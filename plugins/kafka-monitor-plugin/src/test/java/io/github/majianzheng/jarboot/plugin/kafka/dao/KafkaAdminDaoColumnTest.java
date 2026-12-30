package io.github.majianzheng.jarboot.plugin.kafka.dao;

import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import org.junit.Test;
import org.mockito.Mockito;
import org.mockito.invocation.Invocation;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

/**
 * 消费明细相关 SQL 的列名测试。
 *
 * <p>明细表的列从 {@code lag} 改名为 {@code log_offset} 后，所有查询、排序和聚合都必须跟着改，
 * 否则运行期会报 {@code Unknown column}。表名 {@code kafka_partition_lag} 本身含 lag，
 * 因此用带前后边界的正则判断“裸 lag 列”。</p>
 */
public class KafkaAdminDaoColumnTest {

    /** 裸的 lag 列名：前后不能紧邻下划线或字母数字，避免把表名 kafka_partition_lag 误判。 */
    private static final String BARE_LAG_COLUMN = "(?i)(?<![_a-zA-Z0-9])lag(?![_a-zA-Z0-9])";

    /** 明细查询、排序与聚合只能引用 log_offset 列。 */
    @Test
    public void partitionLagQueriesShouldUseLogOffsetColumn() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class, invocation -> {
            Class<?> type = invocation.getMethod().getReturnType();
            if (List.class.isAssignableFrom(type)) {
                return new ArrayList<Object>();
            }
            if (Map.class.isAssignableFrom(type)) {
                return new LinkedHashMap<String, Object>();
            }
            if (type == Long.class) {
                return 0L;
            }
            if (type == Integer.class) {
                return 0;
            }
            return Mockito.RETURNS_DEFAULTS.answer(invocation);
        });
        KafkaDataSourceProvider provider = mock(KafkaDataSourceProvider.class);
        when(provider.jdbc()).thenReturn(jdbc);
        KafkaAdminDao dao = new KafkaAdminDao(provider);

        dao.findLatestGroupLag("c1", "g1", null);
        dao.findLatestSummary("c1", 100L, null, null);
        dao.findMaxLagRow("c1", 100L, null, null);
        dao.findLatestLagPage("c1", 100L, null, null, 10);
        dao.findTrendRows("c1", "g1", "t1", 0L, 1000L, null);
        dao.findTopPartitions("c1", "g1", "t1", 5);
        dao.findLatestLagGroupForTopic("c1", "t1");

        List<String> sqls = new ArrayList<>();
        for (Invocation invocation : mockingDetails(jdbc).getInvocations()) {
            Object sql = invocation.getArguments()[0];
            sqls.add(String.valueOf(sql));
        }
        assertThat(sqls).isNotEmpty();
        assertThat(sqls).allSatisfy(sql -> assertThat(sql).as(sql).doesNotContainPattern(BARE_LAG_COLUMN));
        assertThat(sqls).anySatisfy(sql -> assertThat(sql).contains("l.log_offset"));
        assertThat(sqls).anySatisfy(sql -> assertThat(sql).contains("SUM(log_offset)"));
        assertThat(sqls).anySatisfy(sql -> assertThat(sql).contains("MAX(log_offset)"));
        assertThat(sqls).anySatisfy(sql -> assertThat(sql).contains("ORDER BY log_offset DESC"));
        assertThat(sqls).anySatisfy(sql -> assertThat(sql).contains("ORDER BY l.log_offset DESC"));
        assertThat(sqls).anySatisfy(sql -> assertThat(sql).contains("collect_time, log_offset"));
    }
}
