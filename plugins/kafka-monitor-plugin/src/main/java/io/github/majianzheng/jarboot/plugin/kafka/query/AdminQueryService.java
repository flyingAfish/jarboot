package io.github.majianzheng.jarboot.plugin.kafka.query;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.plugin.kafka.admin.KafkaAdminService;
import io.github.majianzheng.jarboot.plugin.kafka.collect.CapacityEstimator;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.store.KafkaDataSourceProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Admin 只读查询。数据全部来自插件 MySQL；真实 Kafka AdminClient 接入后替换本类的数据源即可。
 */
@Service
public class AdminQueryService {
    private final KafkaDataSourceProvider dataSource;
    private final KafkaAdminService kafkaAdminService;
    private final PluginConfigStore configStore;

    public AdminQueryService(KafkaDataSourceProvider dataSource, KafkaAdminService kafkaAdminService,
                             PluginConfigStore configStore) {
        this.dataSource = dataSource;
        this.kafkaAdminService = kafkaAdminService;
        this.configStore = configStore;
    }

    private JdbcTemplate jdbc() {
        return dataSource.jdbc();
    }

    public List<Map<String, Object>> clusters(boolean includeTopicsAndGroups) {
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT * FROM kafka_cluster ORDER BY sort_no, cluster_key");
        List<Map<String, Object>> result = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            result.add(clusterMap(row, includeTopicsAndGroups));
        }
        return result;
    }

    public Map<String, Object> cluster(String clusterId) {
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT * FROM kafka_cluster WHERE cluster_key = ?", clusterId);
        if (rows.isEmpty()) {
            throw new JarbootException(404, "集群不存在: " + clusterId);
        }
        return clusterMap(rows.get(0), true);
    }

    public Map<String, Object> snapshot(String clusterId, boolean refresh) {
        if (kafkaAdminService.isLive(clusterId)) {
            return kafkaAdminService.snapshot(clusterId, refresh);
        }
        Map<String, Object> cluster = cluster(clusterId);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("clusterId", clusterId);
        data.put("generatedAt", System.currentTimeMillis());
        data.put("stale", false);
        data.put("error", null);
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("kafkaClusterId", cluster.get("clusterId"));
        info.put("controllerId", cluster.get("controller"));
        info.put("brokers", cluster.get("brokers"));
        data.put("cluster", info);
        Map<String, Object> counts = new LinkedHashMap<>();
        counts.put("topics", cluster.get("topicTotal"));
        counts.put("partitions", cluster.get("partitionTotal"));
        counts.put("replicas", num(cluster.get("partitionTotal")) * num(cluster.get("rf")));
        counts.put("groups", cluster.get("groupTotal"));
        counts.put("underReplicated", cluster.get("urp"));
        counts.put("offline", cluster.get("offline"));
        counts.put("defaultReplicationFactor", cluster.get("rf"));
        data.put("counts", counts);
        return data;
    }

    public Map<String, Object> topics(String clusterId, String keyword, boolean onlyUnhealthy,
                                      boolean includeInternal, int page, int pageSize) {
        if (kafkaAdminService.isLive(clusterId)) {
            return kafkaAdminService.topics(clusterId, keyword, onlyUnhealthy, includeInternal, page, pageSize);
        }
        int safePage = Math.max(1, page);
        int safePageSize = Math.max(1, Math.min(500, pageSize));
        StringBuilder where = new StringBuilder(" WHERE cluster_key = ?");
        List<Object> args = new ArrayList<>();
        args.add(clusterId);
        if (keyword != null && !keyword.isBlank()) {
            where.append(" AND topic_name LIKE ?");
            args.add("%" + keyword.trim() + "%");
        }
        if (onlyUnhealthy) {
            where.append(" AND (under_replicated > 0 OR offline_partitions > 0)");
        }
        if (!includeInternal) {
            where.append(" AND internal = 0");
        }
        Long total = jdbc().queryForObject(
            "SELECT COUNT(*) FROM kafka_topic_meta" + where, Long.class, args.toArray());
        List<Object> pageArgs = new ArrayList<>(args);
        pageArgs.add(safePageSize);
        pageArgs.add((safePage - 1) * safePageSize);
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT * FROM kafka_topic_meta" + where + " ORDER BY sort_no, topic_name LIMIT ? OFFSET ?",
            pageArgs.toArray());
        List<Map<String, Object>> items = rows.stream().map(this::topicMap).collect(Collectors.toList());
        return page(items, total == null ? 0 : total, safePage, safePageSize);
    }

    public Map<String, Object> topic(String clusterId, String topicName) {
        if (kafkaAdminService.isLive(clusterId)) {
            return kafkaAdminService.topic(clusterId, topicName);
        }
        List<Map<String, Object>> metaRows = jdbc().queryForList(
            "SELECT * FROM kafka_topic_meta WHERE cluster_key = ? AND topic_name = ?", clusterId, topicName);
        if (metaRows.isEmpty()) {
            throw new JarbootException(404, "Topic 不存在: " + topicName);
        }
        Map<String, Object> meta = metaRows.get(0);
        List<Map<String, Object>> configRows = jdbc().queryForList(
            "SELECT config_key, config_value, config_source FROM kafka_topic_config "
                + "WHERE cluster_key = ? AND topic_name = ? ORDER BY config_key", clusterId, topicName);
        Map<String, Object> configs = new LinkedHashMap<>();
        configRows.forEach(row -> configs.put(str(row.get("config_key")), row.get("config_value")));

        List<Map<String, Object>> partitionRows = jdbc().queryForList(
            "SELECT * FROM kafka_topic_partition WHERE cluster_key = ? AND topic_name = ? ORDER BY partition_no",
            clusterId, topicName);
        List<Map<String, Object>> partitions = new ArrayList<>();
        for (Map<String, Object> row : partitionRows) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("partition", num(row.get("partition_no")));
            item.put("leader", num(row.get("leader_id")));
            item.put("replicas", splitInts(str(row.get("replicas"))));
            item.put("isr", splitInts(str(row.get("isr"))));
            item.put("beginOffset", num(row.get("begin_offset")));
            item.put("endOffset", num(row.get("end_offset")));
            partitions.add(item);
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("name", topicName);
        data.put("partitions", num(meta.get("partitions")));
        data.put("rf", num(meta.get("replication_factor")));
        data.put("urp", num(meta.get("under_replicated")));
        data.put("offline", num(meta.get("offline_partitions")));
        data.put("retention", meta.get("retention_text"));
        data.put("size", meta.get("size_text"));
        data.put("policy", meta.get("cleanup_policy"));
        data.put("internal", num(meta.get("internal")) > 0);
        data.put("configs", configs);
        data.put("partitionDetails", partitions);
        return data;
    }

    public Map<String, Object> groups(String clusterId, String keyword, String state, String topic,
                                      int page, int pageSize) {
        if (kafkaAdminService.isLive(clusterId)) {
            return kafkaAdminService.groups(clusterId, keyword, state, topic, page, pageSize);
        }
        int safePage = Math.max(1, page);
        int safePageSize = Math.max(1, Math.min(500, pageSize));
        StringBuilder where = new StringBuilder(" WHERE g.cluster_key = ?");
        List<Object> args = new ArrayList<>();
        args.add(clusterId);
        if (keyword != null && !keyword.isBlank()) {
            where.append(" AND g.group_id LIKE ?");
            args.add("%" + keyword.trim() + "%");
        }
        if (state != null && !state.isBlank()) {
            where.append(" AND g.state = ?");
            args.add(state.trim());
        }
        if (topic != null && !topic.isBlank()) {
            where.append(" AND EXISTS (SELECT 1 FROM kafka_group_subscription s WHERE s.cluster_key = g.cluster_key "
                + "AND s.group_id = g.group_id AND s.topic_name = ?)");
            args.add(topic.trim());
        }
        Long total = jdbc().queryForObject(
            "SELECT COUNT(*) FROM kafka_consumer_group g" + where, Long.class, args.toArray());
        List<Object> pageArgs = new ArrayList<>(args);
        pageArgs.add(safePageSize);
        pageArgs.add((safePage - 1) * safePageSize);
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT g.* FROM kafka_consumer_group g" + where + " ORDER BY g.sort_no, g.group_id LIMIT ? OFFSET ?",
            pageArgs.toArray());
        List<Map<String, Object>> items = rows.stream().map(this::groupMap).collect(Collectors.toList());
        return page(items, total == null ? 0 : total, safePage, safePageSize);
    }

    public Map<String, Object> group(String clusterId, String groupId, String topic) {
        if (kafkaAdminService.isLive(clusterId)) {
            return kafkaAdminService.group(clusterId, groupId, topic);
        }
        List<Map<String, Object>> groupRows = jdbc().queryForList(
            "SELECT * FROM kafka_consumer_group WHERE cluster_key = ? AND group_id = ?", clusterId, groupId);
        if (groupRows.isEmpty()) {
            throw new JarbootException(404, "消费者组不存在: " + groupId);
        }
        Map<String, Object> group = groupMap(groupRows.get(0));

        List<Object> memberArgs = new ArrayList<>();
        memberArgs.add(clusterId);
        memberArgs.add(groupId);
        StringBuilder memberSql = new StringBuilder("SELECT m.member_id, m.client_id, m.host, a.topic_name, a.partition_no "
            + "FROM kafka_group_member m LEFT JOIN kafka_group_assignment a "
            + "ON a.cluster_key = m.cluster_key AND a.group_id = m.group_id AND a.member_id = m.member_id "
            + "WHERE m.cluster_key = ? AND m.group_id = ?");
        if (topic != null && !topic.isBlank()) {
            memberSql.append(" AND a.topic_name = ?");
            memberArgs.add(topic.trim());
        }
        memberSql.append(" ORDER BY m.member_id, a.topic_name, a.partition_no");
        List<Map<String, Object>> assignmentRows = jdbc().queryForList(memberSql.toString(), memberArgs.toArray());
        Map<String, Map<String, Object>> memberMap = new LinkedHashMap<>();
        for (Map<String, Object> row : assignmentRows) {
            String memberId = str(row.get("member_id"));
            Map<String, Object> member = memberMap.computeIfAbsent(memberId, key -> {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("memberId", key);
                item.put("clientId", row.get("client_id"));
                item.put("host", row.get("host"));
                item.put("assignments", new ArrayList<Map<String, Object>>());
                return item;
            });
            String topicName = str(row.get("topic_name"));
            if (topicName == null) continue;
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> assignments = (List<Map<String, Object>>) member.get("assignments");
            Map<String, Object> assignment = assignments.stream()
                .filter(item -> topicName.equals(item.get("topic"))).findFirst().orElse(null);
            if (assignment == null) {
                assignment = new LinkedHashMap<>();
                assignment.put("topic", topicName);
                assignment.put("partitions", new ArrayList<Integer>());
                assignments.add(assignment);
            }
            @SuppressWarnings("unchecked")
            List<Integer> partitions = (List<Integer>) assignment.get("partitions");
            partitions.add((int) num(row.get("partition_no")));
        }

        List<String> subscriptions = jdbc().queryForList(
            "SELECT topic_name FROM kafka_group_subscription WHERE cluster_key = ? AND group_id = ? ORDER BY topic_name",
            clusterId, groupId).stream().map(row -> str(row.get("topic_name"))).collect(Collectors.toList());

        StringBuilder lagSql = new StringBuilder("SELECT l.topic, l.partition_no, l.committed_offset, l.log_end_offset, l.lag "
            + "FROM kafka_partition_lag l JOIN (SELECT topic, partition_no, MAX(collect_time) mt "
            + "FROM kafka_partition_lag WHERE cluster_id = ? AND group_id = ? GROUP BY topic, partition_no) x "
            + "ON l.topic = x.topic AND l.partition_no = x.partition_no AND l.collect_time = x.mt "
            + "WHERE l.cluster_id = ? AND l.group_id = ?");
        List<Object> lagArgs = new ArrayList<>(Arrays.asList(clusterId, groupId, clusterId, groupId));
        if (topic != null && !topic.isBlank()) {
            lagSql.append(" AND l.topic = ?");
            lagArgs.add(topic.trim());
        }
        lagSql.append(" ORDER BY l.topic, l.partition_no");
        List<Map<String, Object>> lagRows = jdbc().queryForList(lagSql.toString(), lagArgs.toArray());
        List<Map<String, Object>> lags = new ArrayList<>();
        long filteredLag = 0;
        for (Map<String, Object> row : lagRows) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("topic", row.get("topic"));
            item.put("partition", num(row.get("partition_no")));
            item.put("committed", row.get("committed_offset"));
            item.put("logEnd", num(row.get("log_end_offset")));
            item.put("lag", num(row.get("lag")));
            filteredLag += num(row.get("lag"));
            lags.add(item);
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("name", groupId);
        data.put("state", group.get("state"));
        data.put("coordinator", group.get("coordinator"));
        data.put("members", new ArrayList<>(memberMap.values()));
        data.put("subscriptions", subscriptions);
        data.put("lag", lags);
        data.put("filteredLag", filteredLag);
        return data;
    }

    public Map<String, Object> consumptionPartitions(String clusterId, String topic, String group) {
        String groupId = resolveGroup(clusterId, topic, group);
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT l.* FROM kafka_partition_lag l JOIN (SELECT partition_no, MAX(collect_time) mt "
                + "FROM kafka_partition_lag WHERE cluster_id = ? AND group_id = ? AND topic = ? GROUP BY partition_no) x "
                + "ON l.partition_no = x.partition_no AND l.collect_time = x.mt "
                + "WHERE l.cluster_id = ? AND l.group_id = ? AND l.topic = ? ORDER BY l.partition_no",
            clusterId, groupId, topic, clusterId, groupId, topic);
        List<Map<String, Object>> partitions = new ArrayList<>();
        long totalLag = 0;
        long maxLag = 0;
        int maxPartition = -1;
        long collectTime = 0;
        for (Map<String, Object> row : rows) {
            long lag = num(row.get("lag"));
            collectTime = Math.max(collectTime, num(row.get("collect_time")));
            totalLag += lag;
            if (lag > maxLag) {
                maxLag = lag;
                maxPartition = (int) num(row.get("partition_no"));
            }
            Double rate = consumptionRate(clusterId, groupId, topic, num(row.get("partition_no")),
                num(row.get("collect_time")), num(row.get("committed_offset")));
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("partition", num(row.get("partition_no")));
            item.put("current", row.get("committed_offset"));
            item.put("logEnd", num(row.get("log_end_offset")));
            item.put("lag", lag);
            item.put("rate", rate);
            item.put("status", lag > 5000 ? "落后" : "正常");
            item.put("noCommit", row.get("committed_offset") == null);
            partitions.add(item);
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("clusterId", clusterId);
        data.put("topic", topic);
        data.put("group", groupId);
        data.put("live", kafkaAdminService.isLive(clusterId));
        data.put("collectTime", collectTime);
        data.put("empty", partitions.isEmpty());
        data.put("partitions", partitions);
        data.put("totalLag", totalLag);
        data.put("maxLag", maxLag);
        data.put("maxPartition", maxPartition);
        return data;
    }

    public Map<String, Object> trend(String clusterId, String topic, String group, long from, long to,
                                     String partitions, int topN, boolean showAll) {
        long[] range = resolveLagRange(from, to);
        try {
            long[] span = LagQueryGuards.normalizeSpan(range[0], range[1]);
            from = span[0];
            to = span[1];
        } catch (IllegalArgumentException e) {
            throw new JarbootException(4002, e.getMessage());
        }
        String groupId = resolveGroup(clusterId, topic, group);
        List<Integer> selected = parsePartitions(partitions);
        if (!showAll && selected.isEmpty()) {
            selected = topPartitions(clusterId, groupId, topic, topN);
        }
        try {
            LagQueryGuards.checkPartitionCount(selected.size());
        } catch (IllegalArgumentException e) {
            throw new JarbootException(4003, e.getMessage());
        }
        List<Object> args = new ArrayList<>(Arrays.asList(clusterId, groupId, topic, from, to));
        StringBuilder sql = new StringBuilder("SELECT partition_no, collect_time, lag FROM kafka_partition_lag "
            + "WHERE cluster_id = ? AND group_id = ? AND topic = ? AND collect_time >= ? AND collect_time < ?");
        if (!selected.isEmpty()) {
            sql.append(" AND partition_no IN (");
            sql.append(selected.stream().map(item -> "?").collect(Collectors.joining(",")));
            sql.append(")");
            args.addAll(selected);
        }
        sql.append(" ORDER BY partition_no, collect_time");
        List<Map<String, Object>> rows = jdbc().queryForList(sql.toString(), args.toArray());
        Map<Integer, List<Map<String, Object>>> grouped = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            int partition = (int) num(row.get("partition_no"));
            grouped.computeIfAbsent(partition, key -> new ArrayList<>()).add(row);
        }
        List<Integer> order = new ArrayList<>(grouped.keySet());
        order.sort(Comparator.naturalOrder());
        List<Map<String, Object>> series = new ArrayList<>();
        boolean downsampled = false;
        for (Integer partition : order) {
            List<Map<String, Object>> points = grouped.get(partition);
            int step = Math.max(1, (int) Math.ceil(points.size() / 2000.0));
            if (step > 1) downsampled = true;
            List<Map<String, Object>> sampled = new ArrayList<>();
            for (int i = 0; i < points.size(); i += step) {
                Map<String, Object> point = new LinkedHashMap<>();
                point.put("time", num(points.get(i).get("collect_time")));
                point.put("lag", num(points.get(i).get("lag")));
                sampled.add(point);
            }
            Map<String, Object> line = new LinkedHashMap<>();
            line.put("partition", partition);
            line.put("points", sampled);
            series.add(line);
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("clusterId", clusterId);
        data.put("topic", topic);
        data.put("group", groupId);
        data.put("live", kafkaAdminService.isLive(clusterId));
        data.put("from", from);
        data.put("to", to);
        data.put("downsampled", downsampled);
        data.put("empty", series.isEmpty());
        data.put("series", series);
        return data;
    }

    public Map<String, Object> status() {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("database", dataSource.statusText());
        data.put("clusterCount", jdbc().queryForObject("SELECT COUNT(*) FROM kafka_cluster", Long.class));
        // 监控 Topic 以业务快照清单为准；topic_meta 可能残留历史/演示集群，不能当真实 Topic 数
        data.put("topicCount", jdbc().queryForObject("SELECT COUNT(*) FROM kafka_monitor_topic", Long.class));
        data.put("minuteRows", jdbc().queryForObject("SELECT COUNT(*) FROM kafka_topic_minute", Long.class));
        data.put("lagRows", jdbc().queryForObject("SELECT COUNT(*) FROM kafka_partition_lag", Long.class));
        data.put("lastIngestAt", jdbc().queryForObject("SELECT MAX(updated_at) FROM kafka_topic_minute", Long.class));
        data.put("capacity", capacity());
        return data;
    }

    /**
     * 容量水位：当前行数 + 按“分区数 × 采集频率 × 保留天数”估算的稳态行数。
     * 估算与页面提示共用 {@link CapacityEstimator}，避免两套口径。
     */
    public Map<String, Object> capacity() {
        Map<String, Object> data = new LinkedHashMap<>();
        // 以「最近一轮实际写入的分区数」为基数，避免历史累积行数把估算顶得过高
        long partitions = jdbc().queryForObject(
            "SELECT COUNT(*) FROM kafka_partition_lag WHERE collect_time = "
                + "(SELECT MAX(collect_time) FROM kafka_partition_lag)", Long.class);
        long lagRows = jdbc().queryForObject("SELECT COUNT(*) FROM kafka_partition_lag", Long.class);
        long hourRows = 0;
        try {
            hourRows = jdbc().queryForObject("SELECT COUNT(*) FROM kafka_partition_lag_hour", Long.class);
        } catch (Exception ignored) {
            // 小时表尚未创建时按 0 处理
        }
        int intervalSeconds = 60;
        int retentionDays = 7;
        PluginConfig.Lag lag = configStore.get().lag;
        if (null != lag) {
            intervalSeconds = Math.max(10, lag.intervalSeconds);
            retentionDays = Math.max(1, lag.retentionDays);
        }
        long rowsPerDay = CapacityEstimator.rowsPerDay((int) partitions, intervalSeconds);
        long rowsInWindow = CapacityEstimator.rowsInWindow((int) partitions, intervalSeconds, retentionDays);
        data.put("partitions", partitions);
        data.put("intervalSeconds", intervalSeconds);
        data.put("retentionDays", retentionDays);
        data.put("lagRows", lagRows);
        data.put("lagHourRows", hourRows);
        data.put("rowsPerDay", rowsPerDay);
        data.put("rowsInWindow", rowsInWindow);
        data.put("level", CapacityEstimator.level(rowsInWindow));
        data.put("warnRows", CapacityEstimator.LEVEL_WARN_ROWS);
        data.put("dangerRows", CapacityEstimator.LEVEL_DANGER_ROWS);
        data.put("allActiveConfirmRows", CapacityEstimator.ALL_ACTIVE_CONFIRM_ROWS);
        return data;
    }

    public List<String> lookup(String listType) {
        return jdbc().queryForList(
            "SELECT item_value FROM kafka_lookup_item WHERE list_type = ? ORDER BY sort_no", String.class, listType);
    }

    public String meta(String key, String fallback) {
        List<String> values = jdbc().queryForList(
            "SELECT meta_value FROM kafka_plugin_meta WHERE meta_key = ?", String.class, key);
        return values.isEmpty() ? fallback : values.get(0);
    }

    private Map<String, Object> clusterMap(Map<String, Object> row, boolean full) {
        String clusterKey = str(row.get("cluster_key"));
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("key", clusterKey);
        data.put("name", row.get("name"));
        data.put("env", row.get("env"));
        data.put("status", row.get("status"));
        data.put("bootstrap", row.get("bootstrap_servers"));
        data.put("version", row.get("kafka_version"));
        data.put("clusterId", row.get("kafka_cluster_id"));
        data.put("controller", num(row.get("controller_id")));
        data.put("security", row.get("security_detail"));
        data.put("sourceType", row.get("source_type"));
        data.put("live", "LIVE".equalsIgnoreCase(str(row.get("source_type"))));
        data.put("rf", num(row.get("default_rf")));
        data.put("topicTotal", num(row.get("topic_total")));
        data.put("partitionTotal", num(row.get("partition_total")));
        data.put("groupTotal", num(row.get("group_total")));
        data.put("urp", num(row.get("under_replicated")));
        data.put("offline", num(row.get("offline_partitions")));
        data.put("disk", num(row.get("disk_percent")));

        List<Map<String, Object>> brokers = jdbc().queryForList(
            "SELECT * FROM kafka_cluster_broker WHERE cluster_key = ? ORDER BY broker_id", clusterKey).stream()
            .map(item -> {
                Map<String, Object> broker = new LinkedHashMap<>();
                broker.put("id", num(item.get("broker_id")));
                broker.put("host", item.get("host"));
                broker.put("port", item.get("port"));
                broker.put("rack", item.get("rack"));
                broker.put("leaders", num(item.get("leader_count")));
                broker.put("replicas", num(item.get("replica_count")));
                return broker;
            }).collect(Collectors.toList());
        data.put("brokers", brokers);
        if (full) {
            data.put("topics", jdbc().queryForList(
                "SELECT * FROM kafka_topic_meta WHERE cluster_key = ? ORDER BY sort_no, topic_name", clusterKey)
                .stream().map(this::topicMap).collect(Collectors.toList()));
            data.put("groups", jdbc().queryForList(
                "SELECT * FROM kafka_consumer_group WHERE cluster_key = ? ORDER BY sort_no, group_id", clusterKey)
                .stream().map(this::groupMap).collect(Collectors.toList()));
        }
        return data;
    }

    private Map<String, Object> topicMap(Map<String, Object> row) {
        Map<String, Object> topic = new LinkedHashMap<>();
        topic.put("name", row.get("topic_name"));
        topic.put("partitions", num(row.get("partitions")));
        topic.put("rf", num(row.get("replication_factor")));
        topic.put("retention", row.get("retention_text"));
        topic.put("size", row.get("size_text"));
        topic.put("policy", row.get("cleanup_policy"));
        if (num(row.get("internal")) > 0) topic.put("internal", true);
        if (row.get("status_text") != null) topic.put("status", row.get("status_text"));
        return topic;
    }

    private Map<String, Object> groupMap(Map<String, Object> row) {
        Map<String, Object> group = new LinkedHashMap<>();
        group.put("name", row.get("group_id"));
        group.put("state", row.get("state"));
        group.put("members", num(row.get("member_count")));
        group.put("topics", row.get("topics_text"));
        group.put("lag", num(row.get("total_lag")));
        group.put("coordinator", num(row.get("coordinator_id")));
        return group;
    }

    private Map<String, Object> page(List<Map<String, Object>> items, long total, int page, int pageSize) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("total", total);
        data.put("page", page);
        data.put("pageSize", pageSize);
        data.put("items", items);
        return data;
    }

    private String mainGroup(String clusterId, String topic) {
        List<String> groups = jdbc().queryForList(
            "SELECT g.group_id FROM kafka_consumer_group g JOIN kafka_group_subscription s "
                + "ON s.cluster_key = g.cluster_key AND s.group_id = g.group_id "
                + "WHERE g.cluster_key = ? AND s.topic_name = ? ORDER BY g.member_count DESC, g.group_id LIMIT 1",
            String.class, clusterId, topic);
        return groups.isEmpty() ? "" : groups.get(0);
    }

    /**
     * 页面未指定消费者组时选一个“主组”。
     *
     * <p>LIVE 集群直接看 Lag 表：同一 Topic 可能有多个组（高可用双机同组或迁移期的新旧组），
     * 取最近一次采集里总 Lag 最大的组作为默认展示，避免选到一个早已停用的空组。</p>
     */
    private String resolveGroup(String clusterId, String topic, String group) {
        if (group != null && !group.isBlank()) {
            return group;
        }
        if (kafkaAdminService.isLive(clusterId)) {
            List<String> groups = jdbc().queryForList(
                "SELECT group_id FROM kafka_partition_lag WHERE cluster_id = ? AND topic = ? AND collect_time = "
                    + "(SELECT MAX(collect_time) FROM kafka_partition_lag WHERE cluster_id = ? AND topic = ?) "
                    + "GROUP BY group_id ORDER BY SUM(lag) DESC, group_id LIMIT 1",
                String.class, clusterId, topic, clusterId, topic);
            return groups.isEmpty() ? "" : groups.get(0);
        }
        return mainGroup(clusterId, topic);
    }

    private List<Integer> topPartitions(String clusterId, String group, String topic, int topN) {
        int limit = Math.max(1, topN);
        return jdbc().queryForList(
            "SELECT l.partition_no FROM kafka_partition_lag l JOIN (SELECT partition_no, MAX(collect_time) mt "
                + "FROM kafka_partition_lag WHERE cluster_id = ? AND group_id = ? AND topic = ? GROUP BY partition_no) x "
                + "ON l.partition_no = x.partition_no AND l.collect_time = x.mt "
                + "WHERE l.cluster_id = ? AND l.group_id = ? AND l.topic = ? ORDER BY l.lag DESC LIMIT " + limit,
            Integer.class, clusterId, group, topic, clusterId, group, topic);
    }

    private List<Integer> parsePartitions(String value) {
        List<Integer> result = new ArrayList<>();
        if (value == null || value.isBlank()) return result;
        for (String item : value.split(",")) {
            String text = item.trim();
            if (text.startsWith("P") || text.startsWith("p")) text = text.substring(1);
            try {
                result.add(Integer.parseInt(text));
            } catch (NumberFormatException ignored) {
                // 忽略非法分区号
            }
        }
        return result;
    }

    private List<Integer> splitInts(String text) {
        List<Integer> result = new ArrayList<>();
        if (text == null || text.isBlank()) return result;
        for (String item : text.split(",")) {
            try {
                result.add(Integer.parseInt(item.trim()));
            } catch (NumberFormatException ignored) {
                // ignore
            }
        }
        return result;
    }

    private Double consumptionRate(String clusterId, String groupId, String topic, long partition,
                                   long collectTime, long committed) {
        if (collectTime <= 0) {
            return 0D;
        }
        List<Map<String, Object>> previous = jdbc().queryForList(
            "SELECT collect_time, committed_offset FROM kafka_partition_lag "
                + "WHERE cluster_id = ? AND group_id = ? AND topic = ? AND partition_no = ? "
                + "AND collect_time < ? ORDER BY collect_time DESC LIMIT 1",
            clusterId, groupId, topic, partition, collectTime);
        if (previous.isEmpty()) {
            return 0D;
        }
        long previousTime = num(previous.get(0).get("collect_time"));
        long previousCommitted = num(previous.get(0).get("committed_offset"));
        long seconds = Math.max(1L, (collectTime - previousTime) / 1000L);
        double rate = Math.max(0D, (committed - previousCommitted) / (double) seconds);
        return Math.round(rate * 10D) / 10D;
    }

    private long[] resolveLagRange(long from, long to) {
        if (from > 0 && to > 0) {
            return from < to ? new long[]{from, to} : new long[]{to, from};
        }
        long min = 0;
        long max = 0;
        try {
            Map<String, Object> row = jdbc().queryForMap(
                "SELECT MIN(collect_time) min_time, MAX(collect_time) max_time FROM kafka_partition_lag");
            min = num(row.get("min_time"));
            max = num(row.get("max_time"));
        } catch (Exception ignored) {
            // 空表时退回最近 3 小时
        }
        long end = to > 0 ? to : (max > 0 ? max + 60000L : System.currentTimeMillis());
        long start = from > 0 ? from : (min > 0 ? min : end - 3 * 3600_000L);
        if (start >= end) {
            start = end - 3600_000L;
        }
        return new long[]{start, end};
    }

    private String str(Object value) {
        return value == null ? null : String.valueOf(value);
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
