package io.github.majianzheng.jarboot.plugin.kafka.dao;

import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import io.github.majianzheng.jarboot.plugin.kafka.common.PluginTransactions;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 文件采集落库：分钟行、累计状态、文件游标必须在同一事务里提交，
 * 避免"数据入了、游标没动"导致重复累加，或"游标动了、数据没入"导致丢失。
 */
@Component
public class IngestRepository {
    private static final int CHUNK = 500;

    private final KafkaDataSourceProvider dataSource;

   /** 创建 {@link IngestRepository} 实例。 */
    public IngestRepository(KafkaDataSourceProvider dataSource) {
        this.dataSource = dataSource;
    }

    /** jdbc。 */
    private JdbcTemplate jdbc() {
        return dataSource.jdbc();
    }

    /** is是否就绪。 */
    public boolean isReady() {
        return dataSource.isReady();
    }

    public static class MinuteRow {
        public String nodeId;
        public String topic;
        public long minute;
        public long produced;
        public long consumed;
        public long failed;
        public int intervalSec = 60;
        /** true：旧 JSONL 语义，主键覆盖写；false：同分钟多快照累加。 */
        public boolean overwrite;
    }

    public static class StateRow {
        public String nodeId;
        public String topic;
        public String date;
        public long updateTs;
        public long produced;
        public long consumed;
        public long failed;
    }

    public static class CursorUpdate {
        public String sourceId;
        public String pathHash;
        public String filePath;
        public long offset;
        public long size;
        public long mtime;
        public String fingerprint;
        public String status = "ACTIVE";
        public String lastError;
    }

    /** 加载States。 */
    public Map<String, StateRow> loadStates(String nodeId, String date) {
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT * FROM kafka_counter_state WHERE node_id = ? AND stat_date = ?", nodeId, date);
        Map<String, StateRow> states = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            StateRow state = new StateRow();
            state.nodeId = nodeId;
            state.topic = str(row.get("topic"));
            state.date = date;
            state.updateTs = num(row.get("last_update_ts"));
            state.produced = num(row.get("last_produced"));
            state.consumed = num(row.get("last_consumed"));
            state.failed = num(row.get("last_failed"));
            states.put(state.topic, state);
        }
        return states;
    }

    /** 加载Cursor。 */
    public CursorUpdate loadCursor(String sourceId, String pathHash) {
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT * FROM kafka_file_cursor WHERE source_id = ? AND path_hash = ?", sourceId, pathHash);
        if (rows.isEmpty()) {
            return null;
        }
        Map<String, Object> row = rows.get(0);
        CursorUpdate cursor = new CursorUpdate();
        cursor.sourceId = sourceId;
        cursor.pathHash = pathHash;
        cursor.filePath = str(row.get("file_path"));
        cursor.offset = num(row.get("byte_offset"));
        cursor.size = num(row.get("file_size"));
        cursor.mtime = num(row.get("file_mtime"));
        cursor.fingerprint = str(row.get("fingerprint"));
        cursor.status = str(row.get("status"));
        cursor.lastError = str(row.get("last_error"));
        return cursor;
    }

    /** 一次事务写入：分钟行 + 计数状态 + 游标。空批次也写游标（表示文件已处理到当前位置）。 */
    public void apply(String nodeId, String nodeLabel, String nodeHost,
                      List<MinuteRow> minuteRows, List<StateRow> states, CursorUpdate cursor) {
        TransactionTemplate tx = PluginTransactions.newTemplate(dataSource);
        tx.executeWithoutResult(status -> {
            JdbcTemplate jdbc = jdbc();
            upsertNode(jdbc, nodeId, nodeLabel, nodeHost);
            for (int from = 0; from < minuteRows.size(); from += CHUNK) {
                int to = Math.min(minuteRows.size(), from + CHUNK);
                insertMinutes(jdbc, minuteRows.subList(from, to));
            }
            for (int from = 0; from < states.size(); from += CHUNK) {
                int to = Math.min(states.size(), from + CHUNK);
                upsertStates(jdbc, states.subList(from, to));
            }
            registerTopics(jdbc, minuteRows, nodeId);
            upsertCursor(jdbc, cursor);
        });
    }

    /** 写入Minutes。 */
    private void insertMinutes(JdbcTemplate jdbc, List<MinuteRow> rows) {
        if (rows.isEmpty()) {
            return;
        }
        StringBuilder sql = new StringBuilder("INSERT INTO kafka_topic_minute "
            + "(node_id, topic, stat_minute, produced, consumed, failed, interval_sec, updated_at) VALUES ");
        List<Object> args = new ArrayList<>(rows.size() * 8);
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) {
                sql.append(',');
            }
            sql.append("(?,?,?,?,?,?,?,?)");
            MinuteRow row = rows.get(i);
            args.add(row.nodeId);
            args.add(row.topic);
            args.add(row.minute);
            args.add(row.produced);
            args.add(row.consumed);
            args.add(row.failed);
            args.add(row.intervalSec);
            args.add(System.currentTimeMillis());
        }
        if (rows.get(0).overwrite) {
            sql.append(" ON DUPLICATE KEY UPDATE produced=VALUES(produced), consumed=VALUES(consumed), "
                + "failed=VALUES(failed), interval_sec=VALUES(interval_sec), updated_at=VALUES(updated_at)");
        } else {
            sql.append(" ON DUPLICATE KEY UPDATE produced=produced+VALUES(produced), "
                + "consumed=consumed+VALUES(consumed), failed=failed+VALUES(failed), "
                + "interval_sec=VALUES(interval_sec), updated_at=VALUES(updated_at)");
        }
        jdbc.update(sql.toString(), args.toArray());
    }

    /** upsertStates。 */
    private void upsertStates(JdbcTemplate jdbc, List<StateRow> rows) {
        if (rows.isEmpty()) {
            return;
        }
        StringBuilder sql = new StringBuilder("INSERT INTO kafka_counter_state "
            + "(node_id, topic, stat_date, last_update_ts, last_produced, last_consumed, last_failed, updated_at) VALUES ");
        List<Object> args = new ArrayList<>(rows.size() * 8);
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) {
                sql.append(',');
            }
            sql.append("(?,?,?,?,?,?,?,?)");
            StateRow row = rows.get(i);
            args.add(row.nodeId);
            args.add(row.topic);
            args.add(row.date);
            args.add(row.updateTs);
            args.add(row.produced);
            args.add(row.consumed);
            args.add(row.failed);
            args.add(System.currentTimeMillis());
        }
        sql.append(" ON DUPLICATE KEY UPDATE last_update_ts=VALUES(last_update_ts), "
            + "last_produced=VALUES(last_produced), last_consumed=VALUES(last_consumed), "
            + "last_failed=VALUES(last_failed), updated_at=VALUES(updated_at)");
        jdbc.update(sql.toString(), args.toArray());
    }

    /** 新目录/新节点第一次上报时，让页面节点下拉和 Topic 列表能看到它。 */
    private void registerTopics(JdbcTemplate jdbc, List<MinuteRow> rows, String nodeId) {
        Map<String, Boolean> topics = new LinkedHashMap<>();
        for (MinuteRow row : rows) {
            topics.put(row.topic, Boolean.TRUE);
        }
        for (String topic : topics.keySet()) {
            try {
                jdbc.update("INSERT IGNORE INTO kafka_monitor_topic (topic_key, parts, share, fail_day, seed, sort_no) "
                    + "VALUES (?, 0, 0, 0, 0, 0)", topic);
                jdbc.update("INSERT IGNORE INTO kafka_monitor_topic_node (topic_key, node_id, weight) "
                    + "VALUES (?, ?, 1)", topic, nodeId);
            } catch (Exception ignored) {
                // 展示用元数据失败不影响主链路入库
            }
        }
    }

    /** upsert节点。 */
    private void upsertNode(JdbcTemplate jdbc, String nodeId, String label, String host) {
        try {
            jdbc.update("INSERT INTO kafka_monitor_node (node_id, label, long_label, host, produce_ratio, sort_no) "
                + "VALUES (?, ?, ?, ?, 0, 0) ON DUPLICATE KEY UPDATE host=VALUES(host)",
                nodeId, label, label, host);
        } catch (Exception ignored) {
            // 节点展示失败不影响主链路
        }
    }

    /**
     * 标记“本轮目录里已不存在的文件”，用于 7 天后清理游标。
     * 列出的路径清空 missing_since；未列出的保留首次发现缺失的时间。
     */
    public void markPresence(String sourceId, java.util.Collection<String> presentHashes) {
        try {
            JdbcTemplate jdbc = jdbc();
            jdbc.update("UPDATE kafka_file_cursor SET missing_since = NULL WHERE source_id = ?", sourceId);
            List<String> known = jdbc.queryForList(
                "SELECT path_hash FROM kafka_file_cursor WHERE source_id = ?", String.class, sourceId);
            java.util.Set<String> present = new java.util.HashSet<>(presentHashes);
            List<String> missing = new ArrayList<>();
            for (String hash : known) {
                if (hash != null && !present.contains(hash)) {
                    missing.add(hash);
                }
            }
            long now = System.currentTimeMillis();
            for (int from = 0; from < missing.size(); from += 200) {
                int to = Math.min(missing.size(), from + 200);
                StringBuilder sql = new StringBuilder(
                    "UPDATE kafka_file_cursor SET missing_since = ? WHERE source_id = ? AND path_hash IN (");
                List<Object> args = new ArrayList<>();
                args.add(now);
                args.add(sourceId);
                for (int i = from; i < to; i++) {
                    if (i > from) {
                        sql.append(',');
                    }
                    sql.append('?');
                    args.add(missing.get(i));
                }
                sql.append(')');
                jdbc.update(sql.toString(), args.toArray());
            }
        } catch (Exception ignored) {
            // 缺失标记失败不影响采集主链路，下一轮扫描会重试
        }
    }

    /** 删除连续缺失超过保留期的游标；返回删除行数。 */
    public long deleteMissingCursorsBefore(long cutoff) {
        try {
            return jdbc().update("DELETE FROM kafka_file_cursor WHERE missing_since IS NOT NULL AND missing_since < ?",
                cutoff);
        } catch (Exception ignored) {
            return 0L;
        }
    }

    /** upsertCursor。 */
    private void upsertCursor(JdbcTemplate jdbc, CursorUpdate cursor) {
        if (cursor == null) {
            return;
        }
        jdbc.update("INSERT INTO kafka_file_cursor "
                + "(source_id, path_hash, file_path, byte_offset, file_size, file_mtime, fingerprint, status, last_error, updated_at) "
                + "VALUES (?,?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE byte_offset=VALUES(byte_offset), "
                + "file_path=VALUES(file_path), file_size=VALUES(file_size), file_mtime=VALUES(file_mtime), "
                + "fingerprint=VALUES(fingerprint), status=VALUES(status), last_error=VALUES(last_error), "
                + "updated_at=VALUES(updated_at)",
            cursor.sourceId, cursor.pathHash, truncate(cursor.filePath, 1024), cursor.offset, cursor.size,
            cursor.mtime, truncate(cursor.fingerprint, 64), cursor.status, truncate(cursor.lastError, 500),
            System.currentTimeMillis());
    }

    /** 记录一次目录扫描，用于页面"最近写入/解析失败"与排错。 */
    public void recordRun(String sourceId, long startedAt, int files, long lines, long inserted, long failed, String error) {
        try {
            jdbc().update("INSERT INTO kafka_collect_run "
                    + "(source_id, started_at, finished_at, files, line_count, inserted, failed, error) "
                    + "VALUES (?,?,?,?,?,?,?,?)",
                sourceId, startedAt, System.currentTimeMillis(), files, lines, inserted, failed, truncate(error, 500));
        } catch (Exception ignored) {
            // 运行记录失败不影响采集
        }
    }

    /** truncate。 */
    private String truncate(String value, int length) {
        if (value == null) {
            return null;
        }
        return value.length() <= length ? value : value.substring(0, length);
    }

    /** str。 */
    private static String str(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    /** num。 */
    private static long num(Object value) {
        if (value == null) {
            return 0L;
        }
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value));
        } catch (NumberFormatException e) {
            return 0L;
        }
    }
}
