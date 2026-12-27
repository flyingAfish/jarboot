package io.github.majianzheng.jarboot.plugin.kafka.dao;

import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 生产/消费分钟指标、节点占比和监控 Topic 配置查询。
 */
@Repository
public class MonitorMetricDao {
    private final KafkaDataSourceProvider dataSource;

   /** 创建 {@link MonitorMetricDao} 实例。 */
    public MonitorMetricDao(KafkaDataSourceProvider dataSource) {
        this.dataSource = dataSource;
    }

    /** 查找MaxMinute。 */
    public Long findMaxMinute() {
        return jdbc().queryForObject("SELECT MAX(stat_minute) FROM kafka_topic_minute", Long.class);
    }

    /** 查找概览计数汇总。 */
    public Map<String, Object> findOverviewTotals(long from, long to, String nodeFilter) {
        QueryWhere where = minuteRange(from, to, nodeFilter);
        return jdbc().queryForMap(
            "SELECT COALESCE(SUM(produced),0) produced, COALESCE(SUM(consumed),0) consumed, "
                + "COALESCE(SUM(failed),0) failed, COUNT(DISTINCT topic) topic_count, MAX(updated_at) last_ingest "
                + "FROM kafka_topic_minute" + where.sql,
            where.args.toArray());
    }

    /** 查找概览Series。 */
    public List<Map<String, Object>> findOverviewSeries(long from, long to, String nodeFilter) {
        QueryWhere where = minuteRange(from, to, nodeFilter);
        return jdbc().queryForList(
            "SELECT stat_minute, SUM(produced) produced, SUM(consumed) consumed, SUM(failed) failed, "
                + "MAX(interval_sec) interval_sec FROM kafka_topic_minute" + where.sql
                + " GROUP BY stat_minute ORDER BY stat_minute",
            where.args.toArray());
    }

    /** 查找Topic概览Rows。 */
    public List<Map<String, Object>> findTopicOverviewRows(long from, long to, String nodeFilter) {
        QueryWhere where = minuteRange(from, to, nodeFilter);
        return jdbc().queryForList(
            "SELECT topic, SUM(produced) produced, SUM(consumed) consumed, SUM(failed) failed, "
                + "COUNT(DISTINCT node_id) node_count FROM kafka_topic_minute" + where.sql
                + " GROUP BY topic ORDER BY produced DESC",
            where.args.toArray());
    }

    /** findTopicCumulativeRows 方法。 */
    public List<Map<String, Object>> findTopicCumulativeRows(String topic, long dayStart, long to,
                                                             String nodeFilter) {
        QueryWhere where = new QueryWhere();
        where.sql = new StringBuilder(
            " WHERE topic = ? AND stat_minute >= ? AND stat_minute < ?");
        where.args.add(topic);
        where.args.add(dayStart);
        where.args.add(to);
        appendNode(where, nodeFilter);
        return jdbc().queryForList(
            "SELECT stat_minute, node_id, produced, consumed, failed, interval_sec FROM kafka_topic_minute"
                + where.sql + " ORDER BY stat_minute, node_id",
            where.args.toArray());
    }

    /** 查找TopicIngestTime。 */
    public Map<String, Object> findTopicIngestTime(String topic, long dayStart, long to, String nodeFilter) {
        QueryWhere where = new QueryWhere();
        where.sql = new StringBuilder(
            " WHERE topic = ? AND stat_minute >= ? AND stat_minute < ?");
        where.args.add(topic);
        where.args.add(dayStart);
        where.args.add(to);
        appendNode(where, nodeFilter);
        return jdbc().queryForMap(
            "SELECT MAX(updated_at) last_ingest FROM kafka_topic_minute" + where.sql, where.args.toArray());
    }

    /** 计数TopicMinutes。 */
    public Long countTopicMinutes(String topic, long from, long to, String nodeFilter) {
        QueryWhere where = topicWindow(topic, from, to, nodeFilter);
        return jdbc().queryForObject(
            "SELECT COUNT(*) FROM kafka_topic_minute" + where.sql, Long.class, where.args.toArray());
    }

    /** findTopicMinutePage 方法。 */
    public List<Map<String, Object>> findTopicMinutePage(String topic, long from, long to,
                                                         String nodeFilter, int limit, long offset) {
        QueryWhere where = topicWindow(topic, from, to, nodeFilter);
        where.args.add(limit);
        where.args.add(offset);
        return jdbc().queryForList(
            "SELECT stat_minute, node_id, produced, consumed, failed, interval_sec FROM kafka_topic_minute"
                + where.sql + " ORDER BY stat_minute DESC, node_id LIMIT ? OFFSET ?",
            where.args.toArray());
    }

    /** 查找Previous计数汇总。 */
    public Map<String, Object> findPreviousTotals(long from, long to, String nodeFilter, String topic) {
        QueryWhere where = minuteRange(from, to, nodeFilter);
        if (topic != null) {
            where.sql.append(" AND topic = ?");
            where.args.add(topic);
        }
        return jdbc().queryForMap(
            "SELECT COALESCE(SUM(produced),0) produced, COALESCE(SUM(consumed),0) consumed, "
                + "COALESCE(SUM(failed),0) failed, COUNT(*) row_count FROM kafka_topic_minute" + where.sql,
            where.args.toArray());
    }

    /** 计数监控Topic 列表。 */
    public Long countMonitorTopics() {
        return jdbc().queryForObject("SELECT COUNT(*) FROM kafka_monitor_topic", Long.class);
    }

    /** 查找监控Topic 列表。 */
    public List<Map<String, Object>> findMonitorTopics() {
        return jdbc().queryForList("SELECT * FROM kafka_monitor_topic ORDER BY sort_no");
    }

    /** 查找监控Nodes。 */
    public List<Map<String, Object>> findMonitorNodes() {
        return jdbc().queryForList("SELECT * FROM kafka_monitor_node ORDER BY sort_no");
    }

    /** 查找Topic节点Weights。 */
    public List<Map<String, Object>> findTopicNodeWeights() {
        return jdbc().queryForList(
            "SELECT topic_key, node_id, weight FROM kafka_monitor_topic_node ORDER BY topic_key, node_id");
    }

    /** 查找节点Shares。 */
    public List<Map<String, Object>> findNodeShares(String topic) {
        return jdbc().queryForList(
            "SELECT node_id, SUM(produced) produced, SUM(consumed) consumed FROM kafka_topic_minute "
                + "WHERE topic = ? GROUP BY node_id", topic);
    }

    /** 计数AllMinutes。 */
    public Long countAllMinutes() {
        return jdbc().queryForObject("SELECT COUNT(*) FROM kafka_topic_minute", Long.class);
    }

    /** 查找MaxUpdatedAt。 */
    public Long findMaxUpdatedAt() {
        return jdbc().queryForObject("SELECT MAX(updated_at) FROM kafka_topic_minute", Long.class);
    }

    /** minuteRange。 */
    private QueryWhere minuteRange(long from, long to, String nodeFilter) {
        QueryWhere where = new QueryWhere();
        where.sql = new StringBuilder(" WHERE stat_minute >= ? AND stat_minute < ?");
        where.args.add(from);
        where.args.add(to);
        appendNode(where, nodeFilter);
        return where;
    }

    /** TopicWindow。 */
    private QueryWhere topicWindow(String topic, long from, long to, String nodeFilter) {
        QueryWhere where = new QueryWhere();
        where.sql = new StringBuilder(
            " WHERE topic = ? AND stat_minute >= ? AND stat_minute < ?");
        where.args.add(topic);
        where.args.add(from);
        where.args.add(to);
        appendNode(where, nodeFilter);
        return where;
    }

    /** append节点。 */
    private void appendNode(QueryWhere where, String nodeFilter) {
        if (nodeFilter != null) {
            where.sql.append(" AND node_id = ?");
            where.args.add(nodeFilter);
        }
    }

    /** jdbc。 */
    private JdbcTemplate jdbc() {
        return dataSource.jdbc();
    }

    private static class QueryWhere {
        private StringBuilder sql;
        private final List<Object> args = new ArrayList<>();
    }
}
