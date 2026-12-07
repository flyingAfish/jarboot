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
        data.put("seedDate", adminQueryService.meta("seed_date", ""));
        data.put("dayEnd", Integer.parseInt(adminQueryService.meta("day_end", "0")));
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
            "SELECT stat_minute, SUM(produced) produced, SUM(consumed) consumed, SUM(interval_sec) interval_sec "
                + "FROM kafka_topic_minute" + where + " GROUP BY stat_minute ORDER BY stat_minute", args.toArray());
        List<Map<String, Object>> series = new ArrayList<>();
        for (Map<String, Object> row : seriesRows) {
            long produced = num(row.get("produced"));
            long consumed = num(row.get("consumed"));
            long interval = Math.max(60, num(row.get("interval_sec")));
            Map<String, Object> point = new LinkedHashMap<>();
            point.put("time", num(row.get("stat_minute")));
            point.put("produced", produced);
            point.put("consumed", consumed);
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
        Map<String, Object> kpis = new LinkedHashMap<>();
        kpis.put("produced", num(totals.get("produced")));
        kpis.put("consumed", num(totals.get("consumed")));
        kpis.put("failed", num(totals.get("failed")));
        kpis.put("produceRate", round1(lastProduced / 60.0));
        kpis.put("consumeRate", round1(lastConsumed / 60.0));
        kpis.put("topicCount", num(totals.get("topic_count")));
        kpis.put("lastIngestAt", totals.get("last_ingest"));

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
        String nodeFilter = node == null || node.isBlank() || "all".equals(node) ? null : node;
        List<Object> args = new ArrayList<>();
        StringBuilder where = new StringBuilder(" WHERE topic = ? AND stat_minute >= ? AND stat_minute < ?");
        args.add(topic);
        args.add(range[0]);
        args.add(range[1]);
        if (nodeFilter != null) {
            where.append(" AND node_id = ?");
            args.add(nodeFilter);
        }
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT stat_minute, node_id, produced, consumed, failed FROM kafka_topic_minute" + where
                + " ORDER BY stat_minute, node_id", args.toArray());
        if (rows.isEmpty()) {
            throw new JarbootException(404, "Topic 没有数据: " + topic);
        }
        long produced = 0;
        long consumed = 0;
        long failed = 0;
        Map<Long, long[]> byMinute = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            long minute = num(row.get("stat_minute"));
            long p = num(row.get("produced"));
            long c = num(row.get("consumed"));
            produced += p;
            consumed += c;
            failed += num(row.get("failed"));
            long[] values = byMinute.computeIfAbsent(minute, key -> new long[2]);
            values[0] += p;
            values[1] += c;
        }
        List<Map<String, Object>> series = new ArrayList<>();
        byMinute.forEach((time, values) -> {
            Map<String, Object> point = new LinkedHashMap<>();
            point.put("time", time);
            point.put("produced", values[0]);
            point.put("consumed", values[1]);
            point.put("produceRate", round1(values[0] / 60.0));
            point.put("consumeRate", round1(values[1] / 60.0));
            series.add(point);
        });
        Map<String, Object> kpis = new LinkedHashMap<>();
        kpis.put("produced", produced);
        kpis.put("consumed", consumed);
        kpis.put("failed", failed);
        kpis.put("produceRate", series.isEmpty() ? 0 : series.get(series.size() - 1).get("produceRate"));
        kpis.put("consumeRate", series.isEmpty() ? 0 : series.get(series.size() - 1).get("consumeRate"));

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
        return new long[]{start, end};
    }

    private double round1(double value) {
        return Math.round(value * 10.0) / 10.0;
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
