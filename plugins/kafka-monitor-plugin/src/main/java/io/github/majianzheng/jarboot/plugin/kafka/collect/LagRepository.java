package io.github.majianzheng.jarboot.plugin.kafka.collect;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.majianzheng.jarboot.plugin.kafka.store.KafkaDataSourceProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Lag 明细落库与维护。
 *
 * <p>明细表 {@code kafka_partition_lag} 每个分区每次采集一行；小时表 {@code kafka_partition_lag_hour}
 * 只做长期趋势。清理与聚合都分批执行，避免长事务锁表。</p>
 */
@Component
public class LagRepository {
    private static final Logger log = LoggerFactory.getLogger(LagRepository.class);
    private static final int INSERT_CHUNK = 500;
    private static final int DELETE_CHUNK = 5000;
    private final ObjectMapper mapper = new ObjectMapper();

    private final KafkaDataSourceProvider dataSource;

    public LagRepository(KafkaDataSourceProvider dataSource) {
        this.dataSource = dataSource;
    }

    /** 批量写入，主键冲突视为同一次采集的重复行，直接忽略。 */
    public int insert(List<Map<String, Object>> rows) {
        if (rows == null || rows.isEmpty()) {
            return 0;
        }
        int inserted = 0;
        for (int from = 0; from < rows.size(); from += INSERT_CHUNK) {
            int to = Math.min(rows.size(), from + INSERT_CHUNK);
            List<Map<String, Object>> chunk = rows.subList(from, to);
            StringBuilder sql = new StringBuilder("INSERT IGNORE INTO kafka_partition_lag "
                + "(cluster_id, group_id, topic, partition_no, collect_time, log_end_offset, "
                + "committed_offset, lag, collected_at) VALUES ");
            List<Object> args = new ArrayList<>(chunk.size() * 9);
            for (int i = 0; i < chunk.size(); i++) {
                if (i > 0) {
                    sql.append(',');
                }
                sql.append("(?,?,?,?,?,?,?,?,?)");
                Map<String, Object> row = chunk.get(i);
                args.add(row.get("clusterId"));
                args.add(row.get("groupId"));
                args.add(row.get("topic"));
                args.add(row.get("partition"));
                args.add(row.get("collectTime"));
                args.add(row.get("logEnd"));
                args.add(row.get("committed"));
                args.add(row.get("lag"));
                args.add(row.get("collectedAt"));
            }
            inserted += jdbc().update(sql.toString(), args.toArray());
        }
        return inserted;
    }

    /** 删除早于保留天数的明细，按 5000 行一批循环，返回删除行数。 */
    public long deleteDetailBefore(long cutoff) {
        long deleted = 0;
        while (true) {
            int affected = jdbc().update(
                "DELETE FROM kafka_partition_lag WHERE collect_time < ? LIMIT " + DELETE_CHUNK, cutoff);
            deleted += affected;
            if (affected < DELETE_CHUNK) {
                break;
            }
        }
        return deleted;
    }

    public long deleteHourBefore(long cutoff) {
        long deleted = 0;
        while (true) {
            int affected = jdbc().update(
                "DELETE FROM kafka_partition_lag_hour WHERE hour_time < ? LIMIT " + DELETE_CHUNK, cutoff);
            deleted += affected;
            if (affected < DELETE_CHUNK) {
                break;
            }
        }
        return deleted;
    }

    /**
     * 把 [hourStart, hourEnd) 的明细聚合成一小时一行，重复执行用新值覆盖。
     * 使用 {@code AVG/MAX/COUNT}，MySQL 5.5 也能执行。
     */
    public int aggregateHour(long hourStart, long hourEnd) {
        return jdbc().update(
            "INSERT INTO kafka_partition_lag_hour "
                + "(cluster_id, group_id, topic, partition_no, hour_time, avg_lag, max_lag, sample_count) "
                + "SELECT cluster_id, group_id, topic, partition_no, ?, "
                + "ROUND(AVG(lag)), MAX(lag), COUNT(*) FROM kafka_partition_lag "
                + "WHERE collect_time >= ? AND collect_time < ? "
                + "GROUP BY cluster_id, group_id, topic, partition_no "
                + "ON DUPLICATE KEY UPDATE avg_lag = VALUES(avg_lag), max_lag = VALUES(max_lag), "
                + "sample_count = VALUES(sample_count)",
            hourStart, hourStart, hourEnd);
    }

    public long countDetail() {
        Long count = jdbc().queryForObject("SELECT COUNT(*) FROM kafka_partition_lag", Long.class);
        return count == null ? 0L : count;
    }

    public long countHour() {
        Long count = jdbc().queryForObject("SELECT COUNT(*) FROM kafka_partition_lag_hour", Long.class);
        return count == null ? 0L : count;
    }

    /** 最近一次采集的位点时间；没有数据返回 0。 */
    public long lastCollectTime(String clusterId) {
        try {
            Long value = jdbc().queryForObject(
                "SELECT MAX(collect_time) FROM kafka_partition_lag WHERE cluster_id = ?", Long.class,
                clusterId == null ? "" : clusterId);
            return value == null ? 0L : value;
        } catch (Exception e) {
            return 0L;
        }
    }

    public long lastCollectTime() {
        try {
            Long value = jdbc().queryForObject("SELECT MAX(collect_time) FROM kafka_partition_lag", Long.class);
            return value == null ? 0L : value;
        } catch (Exception e) {
            return 0L;
        }
    }

    /** 表级概览：真实集群的 Lag 行数、最新一次采集覆盖的分区数/组数、最新采集时间。 */
    public Map<String, Object> tableStats() {
        Map<String, Object> stats = new LinkedHashMap<>();
        long rows = 0;
        long partitions = 0;
        long groups = 0;
        long lastTime = 0;
        String liveFilter = "cluster_id IN (SELECT cluster_key FROM kafka_cluster WHERE source_type = 'LIVE')";
        try {
            Long total = jdbc().queryForObject(
                "SELECT COUNT(*) FROM kafka_partition_lag WHERE " + liveFilter, Long.class);
            rows = total == null ? 0L : total;
            Long last = jdbc().queryForObject(
                "SELECT MAX(collect_time) FROM kafka_partition_lag WHERE " + liveFilter, Long.class);
            lastTime = last == null ? 0L : last;
            if (lastTime > 0) {
                List<Map<String, Object>> latest = jdbc().queryForList(
                    "SELECT cluster_id, group_id, topic, partition_no FROM kafka_partition_lag "
                        + "WHERE collect_time = ? AND " + liveFilter, lastTime);
                partitions = latest.size();
                java.util.Set<String> groupKeys = new java.util.HashSet<>();
                for (Map<String, Object> row : latest) {
                    groupKeys.add(text(row.get("cluster_id")) + '/' + text(row.get("group_id")));
                }
                groups = groupKeys.size();
            }
        } catch (Exception e) {
            log.debug("[kafka-monitor] 读取 Lag 表统计失败: {}", e.getMessage());
        }
        stats.put("rows", rows);
        stats.put("lastPartitions", partitions);
        stats.put("lastGroups", groups);
        stats.put("lastCollectTime", lastTime);
        stats.put("hourRows", countHour());
        return stats;
    }

    public void saveLastRun(Map<String, Object> run) {
        try {
            jdbc().update("INSERT INTO kafka_plugin_meta (meta_key, meta_value, updated_at) VALUES (?,?,?) "
                    + "ON DUPLICATE KEY UPDATE meta_value = VALUES(meta_value), updated_at = VALUES(updated_at)",
                "lag_last_run", mapper.writeValueAsString(run), System.currentTimeMillis());
        } catch (Exception e) {
            log.warn("[kafka-monitor] 保存 Lag 采集状态失败: {}", e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> loadLastRun() {
        try {
            List<String> values = jdbc().queryForList(
                "SELECT meta_value FROM kafka_plugin_meta WHERE meta_key = 'lag_last_run'", String.class);
            if (values.isEmpty() || values.get(0) == null) {
                return new LinkedHashMap<>();
            }
            return mapper.readValue(values.get(0), Map.class);
        } catch (Exception e) {
            return new LinkedHashMap<>();
        }
    }

    private JdbcTemplate jdbc() {
        return dataSource.jdbc();
    }

    private String text(Object value) {
        return value == null ? "" : String.valueOf(value);
    }
}
