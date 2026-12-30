package io.github.majianzheng.jarboot.plugin.kafka.dao;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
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
    private static final int MAX_META_JSON_BYTES = 60_000;
    private final ObjectMapper mapper = new ObjectMapper();

    private final KafkaDataSourceProvider dataSource;

   /** 创建 {@link LagRepository} 实例。 */
    public LagRepository(KafkaDataSourceProvider dataSource) {
        this.dataSource = dataSource;
    }

    /** 批量写入；同一采集槽位重复执行时更新为最新 offset/log_offset，保证手动重采可刷新当前批次。 */
    public int insert(List<Map<String, Object>> rows) {
        if (rows == null || rows.isEmpty()) {
            return 0;
        }
        int inserted = 0;
        for (int from = 0; from < rows.size(); from += INSERT_CHUNK) {
            int to = Math.min(rows.size(), from + INSERT_CHUNK);
            List<Map<String, Object>> chunk = rows.subList(from, to);
            StringBuilder sql = new StringBuilder("INSERT INTO kafka_partition_lag "
                + "(cluster_id, group_id, topic, partition_no, collect_time, log_end_offset, "
                + "committed_offset, log_offset, collected_at) VALUES ");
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
                args.add(row.get("logOffset"));
                args.add(row.get("collectedAt"));
            }
            sql.append(" ON DUPLICATE KEY UPDATE ")
                .append("log_end_offset = VALUES(log_end_offset), ")
                .append("committed_offset = VALUES(committed_offset), ")
                .append("log_offset = VALUES(log_offset), ")
                .append("collected_at = VALUES(collected_at)");
            jdbc().update(sql.toString(), args.toArray());
            // MySQL 对更新行返回 2、未变化行返回 0；接口口径使用本次处理的分区样本数更稳定。
            inserted += chunk.size();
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

    /** 删除小时Before。 */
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
                + "ROUND(AVG(log_offset)), MAX(log_offset), COUNT(*) FROM kafka_partition_lag "
                + "WHERE collect_time >= ? AND collect_time < ? "
                + "GROUP BY cluster_id, group_id, topic, partition_no "
                + "ON DUPLICATE KEY UPDATE avg_lag = VALUES(avg_lag), max_lag = VALUES(max_lag), "
                + "sample_count = VALUES(sample_count)",
            hourStart, hourStart, hourEnd);
    }

    /** 计数详情。 */
    public long countDetail() {
        Long count = jdbc().queryForObject("SELECT COUNT(*) FROM kafka_partition_lag", Long.class);
        return count == null ? 0L : count;
    }

    /** 计数小时。 */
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

    /** last采集Time。 */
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

    /** 保存Last执行。 */
    public void saveLastRun(Map<String, Object> run) {
        try {
            jdbc().update("INSERT INTO kafka_plugin_meta (meta_key, meta_value, updated_at) VALUES (?,?,?) "
                    + "ON DUPLICATE KEY UPDATE meta_value = VALUES(meta_value), updated_at = VALUES(updated_at)",
                "lag_last_run", toMetaJson(run), System.currentTimeMillis());
        } catch (Exception e) {
            log.warn("[kafka-monitor] 保存 Lag 采集状态失败: {}", e.getMessage());
        }
    }

    /** 加载Last执行。 */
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

    /** 转换为：转换为元数据JSON。 */
    private String toMetaJson(Map<String, Object> run) throws Exception {
        String json = mapper.writeValueAsString(run);
        if (json.getBytes(StandardCharsets.UTF_8).length <= MAX_META_JSON_BYTES) {
            return json;
        }

        // 异常组很多时 errors/warnings 可能超过 meta_value 容量；保留标量统计和少量样例，避免状态落库失败。
        Map<String, Object> compact = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : run.entrySet()) {
            Object value = entry.getValue();
            if (value == null || value instanceof Number || value instanceof Boolean) {
                compact.put(entry.getKey(), value);
            } else if (value instanceof String) {
                compact.put(entry.getKey(), clip((String) value, 2000));
            }
        }
        compact.put("compact", true);
        shrinkList(run, compact, "errors", 10);
        shrinkList(run, compact, "warnings", 10);
        return mapper.writeValueAsString(compact);
    }

    /** shrink列表。 */
    private void shrinkList(Map<String, Object> source, Map<String, Object> target, String key, int limit) {
        Object value = source.get(key);
        if (!(value instanceof List<?>)) {
            return;
        }
        List<?> items = (List<?>) value;
        List<String> sample = new ArrayList<>(Math.min(limit, items.size()));
        for (int i = 0; i < Math.min(limit, items.size()); i++) {
            sample.add(clip(String.valueOf(items.get(i)), 300));
        }
        target.put(key, sample);
        if (items.size() > limit) {
            target.put(key + "Omitted", items.size() - limit);
        }
    }

    /** clip。 */
    private String clip(String value, int maxChars) {
        if (value == null || value.length() <= maxChars) {
            return value;
        }
        return value.substring(0, maxChars) + "...";
    }

    /** jdbc。 */
    private JdbcTemplate jdbc() {
        return dataSource.jdbc();
    }

    /** 转换为文本。 */
    private String text(Object value) {
        return value == null ? "" : String.valueOf(value);
    }
}
