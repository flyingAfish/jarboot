package io.github.majianzheng.jarboot.plugin.kafka.query;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.plugin.kafka.store.KafkaDataSourceProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 监控页查询。首屏的 bootstrap 把 MySQL 中的监控配置、节点占比和 Admin 摘要一次性带给前端，
 * 让现有原生页面无需构建工具即可完成前后端联调。
 */
@Service
public class MonitorQueryService {
    private final KafkaDataSourceProvider dataSource;
    private final AdminQueryService adminQueryService;

    public MonitorQueryService(KafkaDataSourceProvider dataSource, AdminQueryService adminQueryService) {
        this.dataSource = dataSource;
        this.adminQueryService = adminQueryService;
    }

    private JdbcTemplate jdbc() {
        return dataSource.jdbc();
    }

    public Map<String, Object> bootstrap() {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("source", "mysql");
        // 页面时间锚点必须跟随真实入库数据，不能再用种子日期/固定 14:34
        long latest = 0L;
        Long max = jdbc().queryForObject("SELECT MAX(stat_minute) FROM kafka_topic_minute", Long.class);
        if (max != null) {
            latest = max;
        }
        if (latest > 0) {
            java.time.ZonedDateTime time = java.time.Instant.ofEpochMilli(latest)
                .atZone(java.time.ZoneId.systemDefault());
            data.put("seedDate", time.toLocalDate().toString());
            data.put("dayEnd", time.getHour() * 60 + time.getMinute() + 1);
        } else {
            data.put("seedDate", adminQueryService.meta("seed_date", ""));
            data.put("dayEnd", Integer.parseInt(adminQueryService.meta("day_end", "0")));
        }
        data.put("topics", monitorTopics());
        data.put("nodes", nodes());
        data.put("nodeSplit", nodeSplit());
        data.put("clusters", adminQueryService.clusters(true));
        data.put("topicNamePool", adminQueryService.lookup("topic"));
        data.put("groupNamePool", adminQueryService.lookup("group"));
        data.put("lagColors", adminQueryService.lookup("lagColor"));
        return data;
    }

    public Map<String, Object> overview(long from, long to, String node) {
        long[] range = normalize(from, to);
        String nodeFilter = node == null || node.isBlank() || "all".equals(node) ? null : node;
        List<Object> args = new ArrayList<>();
        StringBuilder where = new StringBuilder(" WHERE stat_minute >= ? AND stat_minute < ?");
        args.add(range[0]);
        args.add(range[1]);
        if (nodeFilter != null) {
            where.append(" AND node_id = ?");
            args.add(nodeFilter);
        }

        Map<String, Object> totals = jdbc().queryForMap(
            "SELECT COALESCE(SUM(produced),0) produced, COALESCE(SUM(consumed),0) consumed, "
                + "COALESCE(SUM(failed),0) failed, COUNT(DISTINCT topic) topic_count, MAX(updated_at) last_ingest "
                + "FROM kafka_topic_minute" + where, args.toArray());

        List<Map<String, Object>> seriesRows = jdbc().queryForList(
            "SELECT stat_minute, SUM(produced) produced, SUM(consumed) consumed, SUM(failed) failed, "
                + "MAX(interval_sec) interval_sec "
                + "FROM kafka_topic_minute" + where + " GROUP BY stat_minute ORDER BY stat_minute", args.toArray());
        List<Map<String, Object>> series = new ArrayList<>();
        for (Map<String, Object> row : seriesRows) {
            long produced = num(row.get("produced"));
            long consumed = num(row.get("consumed"));
            long interval = Math.max(1, num(row.get("interval_sec")));
            Map<String, Object> point = new LinkedHashMap<>();
            point.put("time", num(row.get("stat_minute")));
            point.put("produced", produced);
            point.put("consumed", consumed);
            point.put("failed", num(row.get("failed")));
            point.put("intervalSec", interval);
            point.put("produceRate", round1(produced / (double) interval));
            point.put("consumeRate", round1(consumed / (double) interval));
            series.add(point);
        }

        long windowSeconds = Math.max(1, (range[1] - range[0]) / 1000);
        List<Map<String, Object>> topicRows = jdbc().queryForList(
            "SELECT topic, SUM(produced) produced, SUM(consumed) consumed, SUM(failed) failed, "
                + "COUNT(DISTINCT node_id) node_count FROM kafka_topic_minute" + where
                + " GROUP BY topic ORDER BY produced DESC", args.toArray());
        List<Map<String, Object>> topics = new ArrayList<>();
        for (Map<String, Object> row : topicRows) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("topic", row.get("topic"));
            item.put("produced", num(row.get("produced")));
            item.put("consumed", num(row.get("consumed")));
            item.put("failed", num(row.get("failed")));
            item.put("produceRate", round1(num(row.get("produced")) / (double) Math.max(1, windowSeconds)));
            item.put("consumeRate", round1(num(row.get("consumed")) / (double) Math.max(1, windowSeconds)));
            item.put("nodes", new ArrayList<String>());
            topics.add(item);
        }

        long lastProduced = series.isEmpty() ? 0 : num(series.get(series.size() - 1).get("produced"));
        long lastConsumed = series.isEmpty() ? 0 : num(series.get(series.size() - 1).get("consumed"));
        long lastInterval = series.isEmpty() ? 60 : Math.max(1, num(series.get(series.size() - 1).get("intervalSec")));
        long prevFrom = range[0] - (range[1] - range[0]);
        Map<String, Object> prev = previousTotals(prevFrom, range[0], nodeFilter, null);
        long producedTotal = num(totals.get("produced"));
        long consumedTotal = num(totals.get("consumed"));
        Map<String, Object> kpis = new LinkedHashMap<>();
        kpis.put("produced", producedTotal);
        kpis.put("consumed", consumedTotal);
        kpis.put("failed", num(totals.get("failed")));
        // 窗口均速与当前速率分开返回，避免“速率”同名不同口径
        kpis.put("produceRateAvg", round1(producedTotal / (double) windowSeconds));
        kpis.put("consumeRateAvg", round1(consumedTotal / (double) windowSeconds));
        kpis.put("produceRateNow", round1(lastProduced / (double) lastInterval));
        kpis.put("consumeRateNow", round1(lastConsumed / (double) lastInterval));
        kpis.put("produceRate", round1(lastProduced / (double) lastInterval));
        kpis.put("consumeRate", round1(lastConsumed / (double) lastInterval));
        kpis.put("topicCount", num(totals.get("topic_count")));
        kpis.put("lastIngestAt", epochMillis(totals.get("last_ingest")));
        kpis.put("prevProduced", num(prev.get("produced")));
        kpis.put("prevConsumed", num(prev.get("consumed")));
        kpis.put("prevFailed", num(prev.get("failed")));
        kpis.put("prevHasData", num(prev.get("row_count")) > 0);
        kpis.put("prevFrom", prevFrom);
        kpis.put("prevTo", range[0]);

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("from", range[0]);
        data.put("to", range[1]);
        data.put("node", nodeFilter == null ? "all" : nodeFilter);
        data.put("windowSeconds", windowSeconds);
        data.put("kpis", kpis);
        data.put("series", series);
        data.put("topics", topics);
        return data;
    }

    public Map<String, Object> topic(String topic, long from, long to, String node) {
        long[] range = normalize(from, to);
        // 累计列按自然日从 00:00 起算；窗口总量仍只统计 from..to
        long dayStart = java.time.Instant.ofEpochMilli(range[0])
            .atZone(java.time.ZoneId.systemDefault()).toLocalDate()
            .atStartOfDay(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli();
        String nodeFilter = node == null || node.isBlank() || "all".equals(node) ? null : node;
        List<Object> args = new ArrayList<>();
        StringBuilder where = new StringBuilder(" WHERE topic = ? AND stat_minute >= ? AND stat_minute < ?");
        args.add(topic);
        args.add(dayStart);
        args.add(range[1]);
        if (nodeFilter != null) {
            where.append(" AND node_id = ?");
            args.add(nodeFilter);
        }
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT stat_minute, node_id, produced, consumed, failed, interval_sec FROM kafka_topic_minute" + where
                + " ORDER BY stat_minute, node_id", args.toArray());
        if (rows.isEmpty()) {
            throw new JarbootException(404, "Topic 没有数据: " + topic);
        }
        long produced = 0;
        long consumed = 0;
        long failed = 0;
        long cumulativeProduced = 0;
        long cumulativeConsumed = 0;
        Map<Long, long[]> byMinute = new LinkedHashMap<>();
        Map<Long, long[]> cumulativeByMinute = new LinkedHashMap<>();
        Map<Long, Long> intervalByMinute = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            long minute = num(row.get("stat_minute"));
            long p = num(row.get("produced"));
            long c = num(row.get("consumed"));
            cumulativeProduced += p;
            cumulativeConsumed += c;
            long[] totals = cumulativeByMinute.computeIfAbsent(minute, key -> new long[2]);
            totals[0] = cumulativeProduced;
            totals[1] = cumulativeConsumed;
            if (minute < range[0]) {
                continue;
            }
            produced += p;
            consumed += c;
            failed += num(row.get("failed"));
            long[] values = byMinute.computeIfAbsent(minute, key -> new long[3]);
            values[0] += p;
            values[1] += c;
            values[2] += num(row.get("failed"));
            intervalByMinute.merge(minute, Math.max(1, num(row.get("interval_sec"))), Math::max);
        }
        List<Map<String, Object>> series = new ArrayList<>();
        byMinute.forEach((time, values) -> {
            long interval = intervalByMinute.getOrDefault(time, 60L);
            long[] totals = cumulativeByMinute.getOrDefault(time, new long[2]);
            Map<String, Object> point = new LinkedHashMap<>();
            point.put("time", time);
            point.put("produced", values[0]);
            point.put("consumed", values[1]);
            point.put("failed", values[2]);
            point.put("intervalSec", interval);
            point.put("produceRate", round1(values[0] / (double) interval));
            point.put("consumeRate", round1(values[1] / (double) interval));
            point.put("producedTotal", totals[0]);
            point.put("consumedTotal", totals[1]);
            series.add(point);
        });
        long latestProducedTotal = 0;
        long latestConsumedTotal = 0;
        for (Map<String, Object> point : series) {
            latestProducedTotal = num(point.get("producedTotal"));
            latestConsumedTotal = num(point.get("consumedTotal"));
        }
        long windowSeconds = Math.max(1, (range[1] - range[0]) / 1000);
        long prevFrom = range[0] - (range[1] - range[0]);
        Map<String, Object> prev = previousTotals(prevFrom, range[0], nodeFilter, topic);
        long lastProduced = series.isEmpty() ? 0 : num(series.get(series.size() - 1).get("produced"));
        long lastConsumed = series.isEmpty() ? 0 : num(series.get(series.size() - 1).get("consumed"));
        long lastInterval = series.isEmpty() ? 60 : Math.max(1, num(series.get(series.size() - 1).get("intervalSec")));
        Map<String, Object> kpis = new LinkedHashMap<>();
        kpis.put("produced", produced);
        kpis.put("consumed", consumed);
        kpis.put("failed", failed);
        kpis.put("produceRateAvg", round1(produced / (double) windowSeconds));
        kpis.put("consumeRateAvg", round1(consumed / (double) windowSeconds));
        kpis.put("produceRateNow", round1(lastProduced / (double) lastInterval));
        kpis.put("consumeRateNow", round1(lastConsumed / (double) lastInterval));
        kpis.put("produceRate", round1(lastProduced / (double) lastInterval));
        kpis.put("consumeRate", round1(lastConsumed / (double) lastInterval));
        kpis.put("prevProduced", num(prev.get("produced")));
        kpis.put("prevConsumed", num(prev.get("consumed")));
        kpis.put("prevFailed", num(prev.get("failed")));
        kpis.put("prevHasData", num(prev.get("row_count")) > 0);
        kpis.put("prevFrom", prevFrom);
        kpis.put("prevTo", range[0]);
        Map<String, Object> ingest = jdbc().queryForMap(
            "SELECT MAX(updated_at) last_ingest FROM kafka_topic_minute" + where, args.toArray());
        kpis.put("lastIngestAt", epochMillis(ingest.get("last_ingest")));

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("topic", topic);
        data.put("from", range[0]);
        data.put("to", range[1]);
        data.put("node", nodeFilter == null ? "all" : nodeFilter);
        data.put("kpis", kpis);
        data.put("series", series);
        data.put("nodes", nodeShare(topic));
        return data;
    }

    public Map<String, Object> minutes(String topic, long from, long to, String node, int page, int pageSize) {
        long[] range = normalize(from, to);
        int safePage = Math.max(1, page);
        int safePageSize = Math.max(1, Math.min(500, pageSize));
        List<Object> args = new ArrayList<>();
        StringBuilder where = new StringBuilder(" WHERE topic = ? AND stat_minute >= ? AND stat_minute < ?");
        args.add(topic);
        args.add(range[0]);
        args.add(range[1]);
        if (node != null && !node.isBlank() && !"all".equals(node)) {
            where.append(" AND node_id = ?");
            args.add(node);
        }
        Long total = jdbc().queryForObject(
            "SELECT COUNT(*) FROM kafka_topic_minute" + where, Long.class, args.toArray());
        List<Object> pageArgs = new ArrayList<>(args);
        pageArgs.add(safePageSize);
        pageArgs.add((safePage - 1) * safePageSize);
        List<Map<String, Object>> items = jdbc().queryForList(
            "SELECT stat_minute, node_id, produced, consumed, failed, interval_sec FROM kafka_topic_minute"
                + where + " ORDER BY stat_minute DESC, node_id LIMIT ? OFFSET ?", pageArgs.toArray());
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("total", total == null ? 0 : total);
        data.put("page", safePage);
        data.put("pageSize", safePageSize);
        data.put("items", items);
        return data;
    }

    public Map<String, Object> nodesInfo() {
        return nodes();
    }

    /**
     * 上一等长窗口的汇总，供 KPI 的真实环比使用；没有数据时 row_count=0。
     */
    private Map<String, Object> previousTotals(long from, long to, String nodeFilter, String topic) {
        StringBuilder where = new StringBuilder(" WHERE stat_minute >= ? AND stat_minute < ?");
        List<Object> args = new ArrayList<>();
        args.add(from);
        args.add(to);
        if (nodeFilter != null) {
            where.append(" AND node_id = ?");
            args.add(nodeFilter);
        }
        if (topic != null) {
            where.append(" AND topic = ?");
            args.add(topic);
        }
        return jdbc().queryForMap(
            "SELECT COALESCE(SUM(produced),0) produced, COALESCE(SUM(consumed),0) consumed, "
                + "COALESCE(SUM(failed),0) failed, COUNT(*) row_count FROM kafka_topic_minute" + where,
            args.toArray());
    }

    private List<Map<String, Object>> monitorTopics() {
        return jdbc().queryForList("SELECT * FROM kafka_monitor_topic ORDER BY sort_no").stream().map(row -> {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("key", row.get("topic_key"));
            item.put("parts", num(row.get("parts")));
            item.put("share", row.get("share"));
            item.put("failDay", num(row.get("fail_day")));
            item.put("seed", row.get("seed"));
            return item;
        }).collect(Collectors.toList());
    }

    private Map<String, Object> nodes() {
        Map<String, Object> data = new LinkedHashMap<>();
        jdbc().queryForList("SELECT * FROM kafka_monitor_node ORDER BY sort_no").forEach(row -> {
            Map<String, Object> node = new LinkedHashMap<>();
            node.put("label", row.get("label"));
            node.put("long", row.get("long_label"));
            if (row.get("host") != null) node.put("host", row.get("host"));
            node.put("produce", row.get("produce_ratio"));
            data.put(String.valueOf(row.get("node_id")), node);
        });
        return data;
    }

    private Map<String, Object> nodeSplit() {
        Map<String, Object> split = new LinkedHashMap<>();
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT topic_key, node_id, weight FROM kafka_monitor_topic_node ORDER BY topic_key, node_id");
        for (Map<String, Object> row : rows) {
            String topic = String.valueOf(row.get("topic_key"));
            @SuppressWarnings("unchecked")
            List<Integer> weights = (List<Integer>) split.computeIfAbsent(topic, key -> new ArrayList<Integer>());
            weights.add((int) num(row.get("weight")));
        }
        return split;
    }

    private Map<String, Object> nodeShare(String topic) {
        Map<String, Object> data = new LinkedHashMap<>();
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT node_id, SUM(produced) produced, SUM(consumed) consumed FROM kafka_topic_minute "
                + "WHERE topic = ? GROUP BY node_id", topic);
        rows.forEach(row -> data.put(String.valueOf(row.get("node_id")), row));
        return data;
    }

    private long[] normalize(long from, long to) {
        long end = to;
        if (end <= 0) {
            Long max = jdbc().queryForObject("SELECT MAX(stat_minute) FROM kafka_topic_minute", Long.class);
            end = (max != null && max > 0) ? max + 60000L : System.currentTimeMillis();
        }
        long start = from > 0 ? from : end - 3600_000L;
        if (start >= end) {
            throw new JarbootException(400, "from 必须小于 to");
        }
        if (end - start > LagQueryGuards.MAX_SPAN_MS) {
            throw new JarbootException(400, "查询跨度超过 7 天，请缩小时间范围");
        }
        return new long[]{start, end};
    }

    /** 速率保留两位，避免低流量 Topic 被四舍五入成 0.0 条/秒。 */
    private double round1(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    /** 把 MySQL DATETIME/TIMESTAMP 或字符串转成毫秒时间戳，前端按毫秒做延迟判定。 */
    private long epochMillis(Object value) {
        if (value == null) return 0L;
        if (value instanceof java.sql.Timestamp) return ((java.sql.Timestamp) value).getTime();
        if (value instanceof java.util.Date) return ((java.util.Date) value).getTime();
        if (value instanceof Number) return ((Number) value).longValue();
        String text = String.valueOf(value);
        if (text.isBlank() || "null".equals(text)) return 0L;
        try {
            return java.sql.Timestamp.valueOf(text.replace('T', ' ')).getTime();
        } catch (IllegalArgumentException e) {
            return 0L;
        }
    }

    private long num(Object value) {
        if (value == null) return 0L;
        if (value instanceof Number) return ((Number) value).longValue();
        try {
            return Long.parseLong(String.valueOf(value));
        } catch (NumberFormatException e) {
            return 0L;
        }
    }
}
