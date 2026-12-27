package io.github.majianzheng.jarboot.plugin.kafka.server;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.plugin.kafka.dao.MonitorMetricDao;
import io.github.majianzheng.jarboot.plugin.kafka.server.KafkaAdminService;
import io.github.majianzheng.jarboot.plugin.kafka.utils.LagQueryGuards;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 监控页查询。首屏的 bootstrap 把 MySQL 中的监控配置、节点占比和 Admin 摘要一次性带给前端。
 */
@Service
public class MonitorQueryService {
    private final MonitorMetricDao metricDao;
    private final KafkaAdminService kafkaAdminService;

   /** 创建 {@link MonitorQueryService} 实例。 */
    public MonitorQueryService(MonitorMetricDao metricDao, KafkaAdminService kafkaAdminService) {
        this.metricDao = metricDao;
        this.kafkaAdminService = kafkaAdminService;
    }

    /** Bootstrap 配置。 */
    public Map<String, Object> bootstrap() {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("source", "mysql");
        long latest = 0L;
        Long max = metricDao.findMaxMinute();
        if (max != null) {
            latest = max;
        }
        if (latest > 0) {
            java.time.ZonedDateTime time = java.time.Instant.ofEpochMilli(latest)
                .atZone(java.time.ZoneId.systemDefault());
            data.put("seedDate", time.toLocalDate().toString());
            data.put("dayEnd", time.getHour() * 60 + time.getMinute() + 1);
        } else {
            data.put("seedDate", kafkaAdminService.meta("seed_date", ""));
            data.put("dayEnd", Integer.parseInt(kafkaAdminService.meta("day_end", "0")));
        }
        data.put("topics", monitorTopics());
        data.put("nodes", nodes());
        data.put("nodeSplit", nodeSplit());
        data.put("clusters", kafkaAdminService.clusters(true));
        data.put("topicNamePool", kafkaAdminService.lookup("topic"));
        data.put("groupNamePool", kafkaAdminService.lookup("group"));
        data.put("lagColors", kafkaAdminService.lookup("lagColor"));
        return data;
    }

    /** 概览。 */
    public Map<String, Object> overview(long from, long to, String node) {
        long[] range = normalize(from, to);
        String nodeFilter = normalizeNode(node);

        Map<String, Object> totals = metricDao.findOverviewTotals(range[0], range[1], nodeFilter);
        List<Map<String, Object>> seriesRows = metricDao.findOverviewSeries(range[0], range[1], nodeFilter);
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
        List<Map<String, Object>> topicRows = metricDao.findTopicOverviewRows(
            range[0], range[1], nodeFilter);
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
        long lastInterval = series.isEmpty() ? 60
            : Math.max(1, num(series.get(series.size() - 1).get("intervalSec")));
        long prevFrom = range[0] - (range[1] - range[0]);
        Map<String, Object> prev = metricDao.findPreviousTotals(
            prevFrom, range[0], nodeFilter, null);
        long producedTotal = num(totals.get("produced"));
        long consumedTotal = num(totals.get("consumed"));
        Map<String, Object> kpis = new LinkedHashMap<>();
        kpis.put("produced", producedTotal);
        kpis.put("consumed", consumedTotal);
        kpis.put("failed", num(totals.get("failed")));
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

    /** Topic。 */
    public Map<String, Object> topic(String topic, long from, long to, String node) {
        long[] range = normalize(from, to);
        long dayStart = java.time.Instant.ofEpochMilli(range[0])
            .atZone(java.time.ZoneId.systemDefault()).toLocalDate()
            .atStartOfDay(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli();
        String nodeFilter = normalizeNode(node);

        List<Map<String, Object>> rows = metricDao.findTopicCumulativeRows(
            topic, dayStart, range[1], nodeFilter);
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
        long windowSeconds = Math.max(1, (range[1] - range[0]) / 1000);
        long prevFrom = range[0] - (range[1] - range[0]);
        Map<String, Object> prev = metricDao.findPreviousTotals(
            prevFrom, range[0], nodeFilter, topic);
        long lastProduced = series.isEmpty() ? 0 : num(series.get(series.size() - 1).get("produced"));
        long lastConsumed = series.isEmpty() ? 0 : num(series.get(series.size() - 1).get("consumed"));
        long lastInterval = series.isEmpty() ? 60
            : Math.max(1, num(series.get(series.size() - 1).get("intervalSec")));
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
        Map<String, Object> ingest = metricDao.findTopicIngestTime(topic, dayStart, range[1], nodeFilter);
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

    /** minutes 方法。 */
    public Map<String, Object> minutes(String topic, long from, long to, String node,
                                       int page, int pageSize) {
        long[] range = normalize(from, to);
        int safePage = Math.max(1, page);
        int safePageSize = Math.max(1, Math.min(500, pageSize));
        String nodeFilter = normalizeNode(node);

        Long total = metricDao.countTopicMinutes(topic, range[0], range[1], nodeFilter);
        List<Map<String, Object>> items = metricDao.findTopicMinutePage(
            topic, range[0], range[1], nodeFilter, safePageSize,
            (long) (safePage - 1) * safePageSize);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("total", total == null ? 0 : total);
        data.put("page", safePage);
        data.put("pageSize", safePageSize);
        data.put("items", items);
        return data;
    }

    /** nodes信息。 */
    public Map<String, Object> nodesInfo() {
        return nodes();
    }

    /** 监控Topic 列表。 */
    private List<Map<String, Object>> monitorTopics() {
        return metricDao.findMonitorTopics().stream().map(row -> {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("key", row.get("topic_key"));
            item.put("parts", num(row.get("parts")));
            item.put("share", row.get("share"));
            item.put("failDay", num(row.get("fail_day")));
            item.put("seed", row.get("seed"));
            return item;
        }).collect(Collectors.toList());
    }

    /** nodes。 */
    private Map<String, Object> nodes() {
        Map<String, Object> data = new LinkedHashMap<>();
        metricDao.findMonitorNodes().forEach(row -> {
            Map<String, Object> node = new LinkedHashMap<>();
            node.put("label", row.get("label"));
            node.put("long", row.get("long_label"));
            if (row.get("host") != null) node.put("host", row.get("host"));
            node.put("produce", row.get("produce_ratio"));
            data.put(String.valueOf(row.get("node_id")), node);
        });
        return data;
    }

    /** 节点Split。 */
    private Map<String, Object> nodeSplit() {
        Map<String, Object> split = new LinkedHashMap<>();
        for (Map<String, Object> row : metricDao.findTopicNodeWeights()) {
            String topic = String.valueOf(row.get("topic_key"));
            @SuppressWarnings("unchecked")
            List<Integer> weights = (List<Integer>) split.computeIfAbsent(
                topic, key -> new ArrayList<Integer>());
            weights.add((int) num(row.get("weight")));
        }
        return split;
    }

    /** 节点Share。 */
    private Map<String, Object> nodeShare(String topic) {
        Map<String, Object> data = new LinkedHashMap<>();
        for (Map<String, Object> row : metricDao.findNodeShares(topic)) {
            data.put(String.valueOf(row.get("node_id")), row);
        }
        return data;
    }

    /** 规整。 */
    private long[] normalize(long from, long to) {
        long end = to;
        if (end <= 0) {
            Long max = metricDao.findMaxMinute();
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

    /** 规整节点。 */
    private String normalizeNode(String node) {
        return node == null || node.isBlank() || "all".equals(node) ? null : node;
    }

    /** round1。 */
    private double round1(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    /** epochMillis。 */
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

    /** num。 */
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
