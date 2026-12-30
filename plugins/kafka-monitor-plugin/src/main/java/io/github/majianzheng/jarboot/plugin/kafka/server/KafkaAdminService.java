package io.github.majianzheng.jarboot.plugin.kafka.server;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.plugin.kafka.client.kafka.AdminClientPool;
import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.dao.KafkaAdminDao;
import io.github.majianzheng.jarboot.plugin.kafka.dao.MonitorMetricDao;
import io.github.majianzheng.jarboot.plugin.kafka.dao.PluginMetadataDao;
import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.Snapshot;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.CapacityModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.system.SystemStatusModel;
import io.github.majianzheng.jarboot.plugin.kafka.utils.CapacityEstimator;
import io.github.majianzheng.jarboot.plugin.kafka.utils.LagQueryGuards;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Kafka 集群配置、Admin 实时查询、历史快照与消费 Lag 查询的合并服务。
 */
@Service
public class KafkaAdminService {
    private static final long CACHE_TTL_MS = 60_000L;
    private static final int MAX_PAGE_SIZE = 500;

    private final KafkaDataSourceProvider dataSource;
    private final KafkaAdminDao adminDao;
    private final AdminClientPool clientPool;
    private final PluginConfigStore configStore;
    private final MonitorMetricDao monitorMetricDao;
    private final PluginMetadataDao metadataDao;
    private final Map<String, CachedModel> cache = new ConcurrentHashMap<>();
    private final Map<String, CompletableFuture<LiveModel>> inflight = new ConcurrentHashMap<>();

    /** KafkaAdminService 方法。 */
    public KafkaAdminService(KafkaDataSourceProvider dataSource, KafkaAdminDao adminDao,
                             AdminClientPool clientPool, PluginConfigStore configStore,
                             MonitorMetricDao monitorMetricDao, PluginMetadataDao metadataDao) {
        this.dataSource = dataSource;
        this.adminDao = adminDao;
        this.clientPool = clientPool;
        this.configStore = configStore;
        this.monitorMetricDao = monitorMetricDao;
        this.metadataDao = metadataDao;
    }

    /** 集群列表。 */
    public List<Map<String, Object>> clusters(boolean includeTopicsAndGroups) {
            return adminDao.findAllRows().stream()
                .map(row -> clusterMap(row, includeTopicsAndGroups))
                .collect(Collectors.toList());
        }

    /** 集群。 */
    public Map<String, Object> cluster(String clusterId) {
            Map<String, Object> row = adminDao.findById(clusterId);
            if (row == null) {
                throw new JarbootException(404, "集群不存在: " + clusterId);
            }
            return clusterMap(row, true);
        }

    /** 快照。 */
    public Map<String, Object> snapshot(String clusterId, boolean refresh) {
            if (isLive(clusterId)) {
                return liveSnapshot(clusterId, refresh);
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

    /** topics 方法。 */
    public Map<String, Object> topics(String clusterId, String keyword, boolean onlyUnhealthy,
                                          boolean includeInternal, int page, int pageSize) {
            if (isLive(clusterId)) {
                return liveTopics(clusterId, keyword, onlyUnhealthy, includeInternal, page, pageSize);
            }
            int safePage = Math.max(1, page);
            int safePageSize = Math.max(1, Math.min(500, pageSize));
            Long total = adminDao.countTopicMeta(clusterId, keyword, onlyUnhealthy, includeInternal);
            List<Map<String, Object>> rows = adminDao.findTopicPage(clusterId, keyword, onlyUnhealthy,
                includeInternal, safePageSize, (long) (safePage - 1) * safePageSize);
            List<Map<String, Object>> items = rows.stream().map(this::topicMap).collect(Collectors.toList());
            return page(items, total == null ? 0 : total, safePage, safePageSize);
        }

    /** Topic。 */
    public Map<String, Object> topic(String clusterId, String topicName) {
            if (isLive(clusterId)) {
                return liveTopic(clusterId, topicName);
            }
            Map<String, Object> meta = adminDao.findTopicMeta(clusterId, topicName);
            if (meta == null) {
                throw new JarbootException(404, "Topic 不存在: " + topicName);
            }
            Map<String, Object> configs = new LinkedHashMap<>();
            adminDao.findTopicConfigs(clusterId, topicName).forEach(row ->
                configs.put(str(row.get("config_key")), row.get("config_value")));
    
            List<Map<String, Object>> partitions = new ArrayList<>();
            for (Map<String, Object> row : adminDao.findTopicPartitions(clusterId, topicName)) {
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

    /** groups 方法。 */
    public Map<String, Object> groups(String clusterId, String keyword, String state, String topic,
                                          int page, int pageSize) {
            if (isLive(clusterId)) {
                return liveGroups(clusterId, keyword, state, topic, page, pageSize);
            }
            int safePage = Math.max(1, page);
            int safePageSize = Math.max(1, Math.min(500, pageSize));
            Long total = adminDao.countGroups(clusterId, keyword, state, topic);
            List<Map<String, Object>> rows = adminDao.findGroupPage(clusterId, keyword, state, topic,
                safePageSize, (long) (safePage - 1) * safePageSize);
            List<Map<String, Object>> items = rows.stream().map(this::groupMap).collect(Collectors.toList());
            return page(items, total == null ? 0 : total, safePage, safePageSize);
        }

    /** 消费者组。 */
    public Map<String, Object> group(String clusterId, String groupId, String topic) {
            if (isLive(clusterId)) {
                return liveGroup(clusterId, groupId, topic);
            }
            Map<String, Object> groupRow = adminDao.findGroup(clusterId, groupId);
            if (groupRow == null) {
                throw new JarbootException(404, "消费者组不存在: " + groupId);
            }
            Map<String, Object> group = groupMap(groupRow);
    
            Map<String, Map<String, Object>> memberMap = new LinkedHashMap<>();
            for (Map<String, Object> row : adminDao.findGroupMemberRows(clusterId, groupId, topic)) {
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
    
            List<String> subscriptions = adminDao.findSubscriptions(clusterId, groupId);
            List<Map<String, Object>> lags = new ArrayList<>();
            long filteredLag = 0;
            for (Map<String, Object> row : adminDao.findLatestGroupLag(clusterId, groupId, topic)) {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("topic", row.get("topic"));
                item.put("partition", num(row.get("partition_no")));
                item.put("committed", row.get("committed_offset"));
                item.put("logEnd", num(row.get("log_end_offset")));
                item.put("logOffset", num(row.get("log_offset")));
                filteredLag += num(row.get("log_offset"));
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

    /**
         * 最新采集批次的 Topic × Group × 分区明细。选项和级联关系取集群全局最新批次，
         * 明细再按 topic/group 条件过滤，避免下拉选项被结果集自身收窄。
         */
        public Map<String, Object> latestConsumption(String clusterId, String topic, String group, int limit) {
            String topicFilter = topic == null ? "" : topic.trim();
            String groupFilter = group == null ? "" : group.trim();
            int safeLimit = LagQueryGuards.normalizeLatestLimit(limit);
    
            Long latestTimeValue = adminDao.findLatestCollectTime(clusterId);
            long latestTime = latestTimeValue == null ? 0L : latestTimeValue;
    
            List<String> topicOptions = new ArrayList<>();
            List<String> groupOptions = new ArrayList<>();
            List<Map<String, Object>> pairs = new ArrayList<>();
            if (latestTime > 0) {
                for (Map<String, Object> row : adminDao.findLatestPairs(clusterId, latestTime)) {
                    String topicName = str(row.get("topic"));
                    String groupId = str(row.get("group_id"));
                    if (topicName != null && !topicName.isEmpty() && !topicOptions.contains(topicName)) {
                        topicOptions.add(topicName);
                    }
                    if (groupId != null && !groupId.isEmpty() && !groupOptions.contains(groupId)) {
                        groupOptions.add(groupId);
                    }
                    Map<String, Object> pair = new LinkedHashMap<>();
                    pair.put("topic", topicName);
                    pair.put("group", groupId);
                    pairs.add(pair);
                }
            }
    
            Map<String, Object> summary = adminDao.findLatestSummary(
                clusterId, latestTime, topicFilter, groupFilter);
            long maxLag = num(summary.get("max_lag"));
            Map<String, Object> maxRow = maxLag > 0
                ? adminDao.findMaxLagRow(clusterId, latestTime, topicFilter, groupFilter) : null;
    
            List<Map<String, Object>> rows = adminDao.findLatestLagPage(
                clusterId, latestTime, topicFilter, groupFilter, safeLimit + 1);
            boolean truncated = rows.size() > safeLimit;
            if (truncated) {
                rows.remove(rows.size() - 1);
            }
    
            List<Map<String, Object>> items = new ArrayList<>();
            for (Map<String, Object> row : rows) {
                String topicName = str(row.get("topic"));
                String groupId = str(row.get("group_id"));
                int partition = (int) num(row.get("partition_no"));
                long collectTime = num(row.get("collect_time"));
                long logOffset = num(row.get("log_offset"));
                Object committed = row.get("committed_offset");
                Double rate = consumptionRate(clusterId, groupId, topicName, partition,
                   /** num。 */
                    collectTime, num(committed));
    
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("topic", topicName);
                item.put("group", groupId);
                item.put("partition", partition);
                item.put("current", committed);
                item.put("logEnd", num(row.get("log_end_offset")));
                item.put("logOffset", logOffset);
                item.put("rate", rate);
                item.put("status", logOffset > 5000 ? "落后" : "正常");
                item.put("noCommit", committed == null);
                item.put("collectTime", collectTime);
                items.add(item);
            }
    
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("clusterId", clusterId);
            data.put("topic", topicFilter);
            data.put("group", groupFilter);
            data.put("live", isLive(clusterId));
            data.put("collectTime", latestTime);
            data.put("latestCollectTime", latestTime);
            data.put("empty", items.isEmpty());
            data.put("items", items);
            data.put("totalLag", num(summary.get("total_lag")));
            data.put("maxLag", maxLag);
            if (maxRow != null) {
                data.put("maxTopic", maxRow.get("topic"));
                data.put("maxGroup", maxRow.get("group_id"));
                data.put("maxPartition", num(maxRow.get("partition_no")));
            }
            data.put("topicCount", num(summary.get("topic_count")));
            data.put("groupCount", num(summary.get("group_count")));
            data.put("truncated", truncated);
            data.put("topicOptions", topicOptions);
            data.put("groupOptions", groupOptions);
            data.put("pairs", pairs);
            return data;
        }

    /** 消费情况分区列表。 */
    public Map<String, Object> consumptionPartitions(String clusterId, String topic, String group) {
            String groupId = resolveGroup(clusterId, topic, group);
            List<Map<String, Object>> rows = adminDao.findLatestPartitions(clusterId, groupId, topic);
            List<Map<String, Object>> partitions = new ArrayList<>();
            long totalLag = 0;
            long maxLag = 0;
            int maxPartition = -1;
            long collectTime = 0;
            for (Map<String, Object> row : rows) {
                long logOffset = num(row.get("log_offset"));
                collectTime = Math.max(collectTime, num(row.get("collect_time")));
                totalLag += logOffset;
                if (logOffset > maxLag) {
                    maxLag = logOffset;
                    maxPartition = (int) num(row.get("partition_no"));
                }
                Double rate = consumptionRate(clusterId, groupId, topic,
                    (int) num(row.get("partition_no")), num(row.get("collect_time")),
                    num(row.get("committed_offset")));
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("partition", num(row.get("partition_no")));
                item.put("current", row.get("committed_offset"));
                item.put("logEnd", num(row.get("log_end_offset")));
                item.put("logOffset", logOffset);
                item.put("rate", rate);
                item.put("status", logOffset > 5000 ? "落后" : "正常");
                item.put("noCommit", row.get("committed_offset") == null);
                partitions.add(item);
            }
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("clusterId", clusterId);
            data.put("topic", topic);
            data.put("group", groupId);
            data.put("live", isLive(clusterId));
            data.put("collectTime", collectTime);
            data.put("empty", partitions.isEmpty());
            data.put("partitions", partitions);
            data.put("totalLag", totalLag);
            data.put("maxLag", maxLag);
            data.put("maxPartition", maxPartition);
            return data;
        }

    /** trend 方法。 */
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
                selected = adminDao.findTopPartitions(clusterId, groupId, topic, topN);
            }
            try {
                LagQueryGuards.checkPartitionCount(selected.size());
            } catch (IllegalArgumentException e) {
                throw new JarbootException(4003, e.getMessage());
            }
            List<Map<String, Object>> rows = adminDao.findTrendRows(
                clusterId, groupId, topic, from, to, selected);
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
                    point.put("logOffset", num(points.get(i).get("log_offset")));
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
            data.put("live", isLive(clusterId));
            data.put("from", from);
            data.put("to", to);
            data.put("downsampled", downsampled);
            data.put("empty", series.isEmpty());
            data.put("series", series);
            return data;
        }

    /** 状态。 */
    public SystemStatusModel status() {
        SystemStatusModel data = new SystemStatusModel();
        data.database = dataSource.statusText();
        data.clusterCount = adminDao.countAll();
        data.topicCount = monitorMetricDao.countMonitorTopics();
        data.minuteRows = monitorMetricDao.countAllMinutes();
        data.lagRows = adminDao.countAllLag();
        data.lastIngestAt = monitorMetricDao.findMaxUpdatedAt();
        data.capacity = capacity();
        return data;
    }

    /** 容量水位：当前最近批次分区数 + 按采集频率/保留天数估算的稳态行数。 */
    public CapacityModel capacity() {
        CapacityModel data = new CapacityModel();
        long partitions = valueOrZero(adminDao.countLatestPartitionsGlobal());
        long lagRows = valueOrZero(adminDao.countAllLag());
        long hourRows = 0;
        try {
            hourRows = valueOrZero(adminDao.countLagHour());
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
        data.partitions = partitions;
        data.intervalSeconds = intervalSeconds;
        data.retentionDays = retentionDays;
        data.lagRows = lagRows;
        data.lagHourRows = hourRows;
        data.rowsPerDay = rowsPerDay;
        data.rowsInWindow = rowsInWindow;
        data.level = CapacityEstimator.level(rowsInWindow);
        data.warnRows = CapacityEstimator.LEVEL_WARN_ROWS;
        data.dangerRows = CapacityEstimator.LEVEL_DANGER_ROWS;
        data.allActiveConfirmRows = CapacityEstimator.ALL_ACTIVE_CONFIRM_ROWS;
        return data;
    }

    /** lookup。 */
    public List<String> lookup(String listType) {
            return metadataDao.findLookupItems(listType);
        }

    /** 元数据。 */
    public String meta(String key, String fallback) {
            String value = metadataDao.findMetaValue(key);
            return value == null ? fallback : value;
        }

    /** 集群Map。 */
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
    
            List<Map<String, Object>> brokers = adminDao.findBrokers(clusterKey).stream().map(item -> {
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
                data.put("topics", adminDao.findAllTopicMetas(clusterKey).stream()
                    .map(this::topicMap).collect(Collectors.toList()));
                data.put("groups", adminDao.findAllGroups(clusterKey).stream()
                    .map(this::groupMap).collect(Collectors.toList()));
            }
            return data;
        }

    /** TopicMap。 */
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

    /** 消费者组Map。 */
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

    /** 分页数据。 */
    private Map<String, Object> page(List<Map<String, Object>> items, long total, int page, int pageSize) {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("total", total);
            data.put("page", page);
            data.put("pageSize", pageSize);
            data.put("items", items);
            return data;
        }

    /**
         * 页面未指定消费者组时选默认组。LIVE 集群取最近采集批次总 Lag 最大的组；
         * 历史/演示数据取订阅关系中成员数最多的组。
         */
        private String resolveGroup(String clusterId, String topic, String group) {
            if (group != null && !group.isBlank()) {
                return group;
            }
            if (isLive(clusterId)) {
                List<String> groups = adminDao.findLatestLagGroupForTopic(clusterId, topic);
                return groups.isEmpty() ? "" : groups.get(0);
            }
            return adminDao.findMainGroup(clusterId, topic);
        }

    /** 解析分区列表。 */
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

    /** splitInts。 */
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

    /** consumptionRate 方法。 */
    private Double consumptionRate(String clusterId, String groupId, String topic, int partition,
                                       long collectTime, long committed) {
            if (collectTime <= 0) {
                return 0D;
            }
            Map<String, Object> previous = adminDao.findPreviousCommitted(
                clusterId, groupId, topic, partition, collectTime);
            if (previous == null) {
                return 0D;
            }
            long previousTime = num(previous.get("collect_time"));
            long previousCommitted = num(previous.get("committed_offset"));
            long seconds = Math.max(1L, (collectTime - previousTime) / 1000L);
            double rate = Math.max(0D, (committed - previousCommitted) / (double) seconds);
            return Math.round(rate * 10D) / 10D;
        }

    /** resolveLagRange。 */
    private long[] resolveLagRange(long from, long to) {
            if (from > 0 && to > 0) {
                return from < to ? new long[]{from, to} : new long[]{to, from};
            }
            long min = 0;
            long max = 0;
            try {
                Map<String, Object> row = adminDao.findLagTimeRange();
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

    /** 值OrZero。 */
    private long valueOrZero(Long value) {
            return value == null ? 0L : value;
        }

    /** str。 */
    private String str(Object value) {
            return value == null ? null : String.valueOf(value);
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

    /** 列表。 */
    public List<Map<String, Object>> list() {
            return adminDao.findListRows().stream().map(row -> {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("key", row.get("cluster_key"));
                item.put("name", row.get("name"));
                item.put("env", row.get("env"));
                item.put("status", row.get("status"));
                item.put("bootstrap", row.get("bootstrap_servers"));
                item.put("sourceType", row.get("source_type"));
                item.put("live", "LIVE".equalsIgnoreCase(String.valueOf(row.get("source_type"))));
                return item;
            }).collect(Collectors.toList());
        }

    /** 创建。 */
    public Map<String, Object> create(Map<String, Object> body) {
            String key = text(body, "key", text(body, "clusterKey", null));
            String name = text(body, "name", key);
            String bootstrap = text(body, "bootstrap", null);
            if (key == null || key.isBlank()) throw new JarbootException(400, "集群标识不能为空");
            if (bootstrap == null || bootstrap.isBlank()) throw new JarbootException(400, "bootstrap 不能为空");
            validateBootstrap(bootstrap);
            Integer exists = adminDao.countByKey(key);
            if (exists != null && exists > 0) throw new JarbootException(409, "集群标识已存在: " + key);
            long now = System.currentTimeMillis();
            String security = text(body, "security", text(body, "securityProtocol", "PLAINTEXT"));
            String protocol = text(body, "securityProtocol", protocolOf(security));
            List<Object> args = new ArrayList<>();
            args.add(key);
            args.add(name);
            args.add(text(body, "env", "生产"));
            args.add("健康");
            args.add(bootstrap);
            args.add(text(body, "version", null));
            args.add(text(body, "clusterId", null));
            args.add(intValue(body, "controller", 0));
            args.add(protocol);
            args.add(security);
            args.add(text(body, "username", null));
            args.add(configStore.encrypt(text(body, "password", null)));
            args.add(text(body, "truststore", null));
            args.add(configStore.encrypt(text(body, "truststorePassword", null)));
            args.add(intValue(body, "timeoutMs", 12000));
            args.add(intValue(body, "rf", 3));
            args.add(0);
            args.add(0);
            args.add(0);
            args.add(0);
            args.add(0);
            args.add(0);
            args.add(nextSort());
            args.add(now);
            args.add(now);
            args.add("LIVE");
            adminDao.insertCluster(args);
            invalidate(key);
            return detail(key);
        }

    /** 更新。 */
    public Map<String, Object> update(String key, Map<String, Object> body) {
            Integer exists = adminDao.countByKey(key);
            if (exists == null || exists == 0) throw new JarbootException(404, "集群不存在: " + key);
            if (body.containsKey("bootstrap")) {
                validateBootstrap(text(body, "bootstrap", null));
            }
            List<String> columns = new ArrayList<>();
            List<Object> args = new ArrayList<>();
            set(columns, args, body, "name", "name");
            set(columns, args, body, "bootstrap", "bootstrap_servers");
            set(columns, args, body, "env", "env");
            set(columns, args, body, "status", "status");
            set(columns, args, body, "security", "security_detail");
            set(columns, args, body, "securityProtocol", "security_protocol");
            set(columns, args, body, "username", "security_username");
            set(columns, args, body, "truststore", "truststore_path");
            set(columns, args, body, "timeoutMs", "request_timeout_ms");
            setSecret(columns, args, body, "password", "security_password");
            setSecret(columns, args, body, "truststorePassword", "truststore_password");
            columns.add("source_type");
            args.add("LIVE");
            columns.add("updated_at");
            args.add(System.currentTimeMillis());
            adminDao.updateCluster(key, columns, args);
            invalidate(key);
            return detail(key);
        }

    /** 删除。 */
    public void delete(String key) {
            invalidate(key);
            adminDao.deleteBrokers(key);
            adminDao.deleteTopicConfigs(key);
            adminDao.deleteTopicPartitions(key);
            adminDao.deleteGroupAssignments(key);
            adminDao.deleteGroupMembers(key);
            adminDao.deleteGroupSubscriptions(key);
            adminDao.deletePartitionLag(key);
            adminDao.deleteTopicMetas(key);
            adminDao.deleteConsumerGroups(key);
            adminDao.deleteCluster(key);
        }

    /** 详情。 */
    private Map<String, Object> detail(String key) {
            Map<String, Object> row = adminDao.findById(key);
            if (row == null) throw new JarbootException(404, "集群不存在: " + key);
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("key", row.get("cluster_key"));
            item.put("name", row.get("name"));
            item.put("env", row.get("env"));
            item.put("status", row.get("status"));
            item.put("bootstrap", row.get("bootstrap_servers"));
            item.put("version", row.get("kafka_version"));
            item.put("clusterId", row.get("kafka_cluster_id"));
            item.put("security", row.get("security_detail"));
            item.put("securityProtocol", row.get("security_protocol"));
            item.put("username", row.get("security_username"));
            item.put("password", row.get("security_password") == null ? "" : "******");
            item.put("truststore", row.get("truststore_path"));
            item.put("truststorePassword", row.get("truststore_password") == null ? "" : "******");
            item.put("timeoutMs", row.get("request_timeout_ms"));
            item.put("sourceType", row.get("source_type"));
            item.put("live", "LIVE".equalsIgnoreCase(String.valueOf(row.get("source_type"))));
            return item;
        }

    /**
         * bootstrap 由管理员配置，仍需限制成 host:port 列表，避免空 host、非法端口和换行注入。
         */
        static void validateBootstrap(String value) {
            if (value == null || value.isBlank()) {
                throw new JarbootException(400, "bootstrap 不能为空");
            }
            String[] entries = value.split(",");
            for (String entry : entries) {
                String item = entry.trim();
                if (item.isEmpty() || item.length() > 255) {
                    throw new JarbootException(400, "bootstrap 地址格式非法: " + item);
                }
                int colon = item.lastIndexOf(':');
                if (colon < 0 || colon == item.length() - 1) {
                    throw new JarbootException(400, "bootstrap 必须是 host:port 格式: " + item);
                }
                String host = item.substring(0, colon).trim();
                if (host.isEmpty() || host.indexOf('\n') >= 0 || host.indexOf('\r') >= 0) {
                    throw new JarbootException(400, "bootstrap 主机不能为空");
                }
                int port;
                try {
                    port = Integer.parseInt(item.substring(colon + 1).trim());
                } catch (NumberFormatException e) {
                    throw new JarbootException(400, "bootstrap 端口不是数字: " + item);
                }
                if (port < 1 || port > 65535) {
                    throw new JarbootException(400, "bootstrap 端口必须在 1-65535: " + item);
                }
            }
        }

    /** set 方法。 */
    private void set(List<String> columns, List<Object> args, Map<String, Object> body,
                         String key, String column) {
            if (body.containsKey(key)) {
                columns.add(column);
                args.add(text(body, key, null));
            }
        }

    /** setSecret 方法。 */
    private void setSecret(List<String> columns, List<Object> args, Map<String, Object> body,
                               String key, String column) {
            if (!body.containsKey(key)) {
                return;
            }
            String value = text(body, key, null);
            if (value == null || value.isBlank() || "******".equals(value)) {
                return;
            }
            columns.add(column);
            args.add(configStore.encrypt(value));
        }

    /** protocolOf。 */
    private String protocolOf(String security) {
            if (security == null || security.isBlank()) {
                return "PLAINTEXT";
            }
            int index = security.indexOf(" · ");
            return index > 0 ? security.substring(0, index).trim() : security.trim();
        }

    /** nextSort。 */
    private int nextSort() {
            Integer value = adminDao.nextSortNo();
            return value == null ? 1 : value;
        }

    /** 转换为文本。 */
    private String text(Map<String, Object> body, String key, String fallback) {
            Object value = body.get(key);
            return value == null ? fallback : String.valueOf(value);
        }

    /** 整数值。 */
    private int intValue(Map<String, Object> body, String key, int fallback) {
            Object value = body.get(key);
            if (value == null) return fallback;
            try {
                return Integer.parseInt(String.valueOf(value));
            } catch (NumberFormatException e) {
                return fallback;
            }
        }

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    /** is实时。 */
    public boolean isLive(String clusterId) {
            String sourceType = adminDao.findSourceType(clusterId);
            return "LIVE".equalsIgnoreCase(sourceType);
        }

    /** invalidate。 */
    public void invalidate(String clusterId) {
            cache.remove(clusterId);
            clientPool.invalidate(clusterId);
        }

    /** 实时快照。 */
    public Map<String, Object> liveSnapshot(String clusterId, boolean refresh) {
            LiveModel model = model(clusterId, refresh);
            Map<String, Object> data = new LinkedHashMap<>(model.snapshot);
            data.put("topicsLoaded", model.topics.size());
            data.put("groupsLoaded", model.groups.size());
            return data;
        }

    /** liveTopics 方法。 */
    public Map<String, Object> liveTopics(String clusterId, String keyword, boolean onlyUnhealthy,
                                          boolean includeInternal, int page, int pageSize) {
            LiveModel model = model(clusterId, false);
            String query = keyword == null ? "" : keyword.trim().toLowerCase();
            List<Map<String, Object>> filtered = model.topics.stream().filter(item -> {
                String name = text(item.get("name"));
                boolean internal = Boolean.TRUE.equals(item.get("internal"));
                if (!includeInternal && internal) {
                    return false;
                }
                if (!query.isEmpty() && !name.toLowerCase().contains(query)) {
                    return false;
                }
                return !onlyUnhealthy || !"正常".equals(text(item.get("status")));
            }).collect(Collectors.toList());
            return page(filtered, page, pageSize);
        }

    /** 实时Topic。 */
    public Map<String, Object> liveTopic(String clusterId, String topicName) {
            LiveModel model = model(clusterId, false);
            Map<String, Object> topic = model.topicDetails.get(topicName);
            if (topic == null) {
                throw new JarbootException(404, "Topic 不存在: " + topicName);
            }
            return topic;
        }

    /** liveGroups 方法。 */
    public Map<String, Object> liveGroups(String clusterId, String keyword, String state, String topic,
                                          int page, int pageSize) {
            LiveModel model = model(clusterId, false);
            String query = keyword == null ? "" : keyword.trim().toLowerCase();
            List<Map<String, Object>> filtered = model.groups.stream().filter(item -> {
                String name = text(item.get("name"));
                if (!query.isEmpty() && !name.toLowerCase().contains(query)) {
                    return false;
                }
                if (state != null && !state.isBlank() && !state.equals(text(item.get("state")))) {
                    return false;
                }
                if (topic != null && !topic.isBlank()) {
                    String topics = text(item.get("topics"));
                    if (topics == null || !topics.contains(topic.trim())) {
                        return false;
                    }
                }
                return true;
            }).collect(Collectors.toList());
            return page(filtered, page, pageSize);
        }

    /** 实时消费者组。 */
    public Map<String, Object> liveGroup(String clusterId, String groupId, String topic) {
            LiveModel model = model(clusterId, false);
            Map<String, Object> detail = model.groupDetails.get(groupId);
            if (detail == null) {
                throw new JarbootException(404, "消费者组不存在: " + groupId);
            }
            if (topic == null || topic.isBlank()) {
                return detail;
            }
            Map<String, Object> filtered = new LinkedHashMap<>(detail);
            List<Map<String, Object>> lag = list(detail.get("lag")).stream()
                .filter(item -> topic.equals(text(item.get("topic"))))
                .collect(Collectors.toList());
            List<Map<String, Object>> members = list(detail.get("members")).stream().map(member -> {
                Map<String, Object> copy = new LinkedHashMap<>(member);
                List<Map<String, Object>> assignments = list(member.get("assignments")).stream()
                    .filter(item -> topic.equals(text(item.get("topic"))))
                    .collect(Collectors.toList());
                copy.put("assignments", assignments);
                return copy;
            }).collect(Collectors.toList());
            List<String> subscriptions = stringList(detail.get("subscriptions")).stream()
                .filter(topic::equals).collect(Collectors.toList());
            long filteredLag = lag.stream().mapToLong(item -> num(item.get("logOffset"))).sum();
            filtered.put("lag", lag);
            filtered.put("members", members);
            filtered.put("subscriptions", subscriptions);
            filtered.put("filteredLag", filteredLag);
            return filtered;
        }

    /** 测试Connection。 */
    public Map<String, Object> testConnection(Map<String, Object> body) {
            String testKey = "connection-test-" + System.nanoTime();
            Map<String, Object> cluster = new HashMap<>();
            cluster.put("cluster_key", testKey);
            cluster.put("bootstrap_servers", text(body.get("bootstrap")));
            cluster.put("security_protocol", text(body.getOrDefault("securityProtocol", "PLAINTEXT")));
            cluster.put("security_detail", text(body.get("security")));
            cluster.put("security_username", text(body.get("username")));
            cluster.put("security_password", text(body.get("password")));
            cluster.put("truststore_path", text(body.get("truststore")));
            cluster.put("truststore_password", text(body.get("truststorePassword")));
            cluster.put("request_timeout_ms", body.get("timeoutMs"));
            AdminClient admin = null;
            try {
                admin = clientPool.get(cluster);
                DescribeClusterResult result = admin.describeCluster(new DescribeClusterOptions().timeoutMs(8000));
                String clusterId = result.clusterId().get(8, TimeUnit.SECONDS);
                Node controller = result.controller().get(8, TimeUnit.SECONDS);
                Collection<Node> nodes = result.nodes().get(8, TimeUnit.SECONDS);
                Map<String, Object> data = new LinkedHashMap<>();
                data.put("connected", true);
                data.put("clusterId", clusterId);
                data.put("controllerId", controller == null ? 0 : controller.id());
                data.put("brokers", nodes.size());
                data.put("bootstrap", text(body.get("bootstrap")));
                List<String> localBrokers = nodes.stream()
                    .filter(node -> "localhost".equalsIgnoreCase(node.host()) || "127.0.0.1".equals(node.host()))
                    .map(node -> "broker-" + node.id() + "(" + node.host() + ":" + node.port() + ")")
                    .collect(Collectors.toList());
                if (!localBrokers.isEmpty()) {
                    data.put("warning", "连接成功，但 " + String.join(", ", localBrokers)
                        + " 广播地址是本机 localhost，其他机器无法访问该 Broker，消费者组等接口可能超时。"
                        + "请将 Kafka 的 advertised.listeners 配置为可被外部访问的 host。");
                }
                data.put("message", "连接成功，Kafka " + clusterId + "，Broker " + nodes.size() + " 个");
                return data;
            } catch (Exception e) {
                throw new JarbootException(502, "连接失败: " + rootMessage(e));
            } finally {
                clientPool.invalidate(testKey);
                if (admin != null) {
                    try {
                        admin.close();
                    } catch (Exception ignored) {
                        // ignore
                    }
                }
            }
        }

    /** 模型。 */
    private LiveModel model(String clusterId, boolean refresh) {
            CachedModel cached = cache.get(clusterId);
            long now = System.currentTimeMillis();
            if (!refresh && cached != null && cached.expiresAt > now) {
                return cached.model;
            }
            CompletableFuture<LiveModel> future = new CompletableFuture<>();
            CompletableFuture<LiveModel> running = inflight.putIfAbsent(clusterId, future);
            if (running != null) {
                try {
                    return running.get(35, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new JarbootException(502, "等待 Kafka 快照失败: " + rootMessage(e));
                }
            }
            try {
                Map<String, Object> row = clusterRow(clusterId);
                LiveModel built = build(row);
                cache.put(clusterId, new CachedModel(built, System.currentTimeMillis() + CACHE_TTL_MS));
                future.complete(built);
                return built;
            } catch (Exception e) {
                JarbootException error = e instanceof JarbootException ? (JarbootException) e
                    : new JarbootException(502, "读取 Kafka 集群失败: " + rootMessage(e));
                future.completeExceptionally(error);
                throw error;
            } finally {
                inflight.remove(clusterId, future);
            }
        }

    /** 构建。 */
    private LiveModel build(Map<String, Object> row) throws Exception {
            String clusterKey = text(row.get("cluster_key"));
            AdminClient admin = clientPool.get(row);
            int timeout = intValue(row.get("request_timeout_ms"), 12000);
            long generatedAt = System.currentTimeMillis();
    
            DescribeClusterResult dc = admin.describeCluster(new DescribeClusterOptions().timeoutMs(timeout));
            String kafkaClusterId = dc.clusterId().get(timeout, TimeUnit.MILLISECONDS);
            Node controller = dc.controller().get(timeout, TimeUnit.MILLISECONDS);
            Collection<Node> nodes = dc.nodes().get(timeout, TimeUnit.MILLISECONDS);
    
            List<String> names = new ArrayList<>(admin.listTopics(
                new ListTopicsOptions().listInternal(true).timeoutMs(timeout)).names()
                .get(timeout, TimeUnit.MILLISECONDS));
            Collections.sort(names);
            Map<String, TopicDescription> descriptions = names.isEmpty() ? Collections.emptyMap()
                : admin.describeTopics(names, new DescribeTopicsOptions().timeoutMs(timeout)).allTopicNames()
                    .get(timeout, TimeUnit.MILLISECONDS);
    
            Map<ConfigResource, Config> configs = new HashMap<>();
            if (!names.isEmpty()) {
                List<ConfigResource> resources = names.stream()
                    .map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name))
                    .collect(Collectors.toList());
                try {
                    configs = admin.describeConfigs(resources).all().get(timeout, TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    log.warn("[kafka-monitor] 读取 Topic 配置失败 {}: {}", clusterKey, rootMessage(e));
                }
            }
    
            Map<Integer, int[]> brokerStats = new HashMap<>();
            Map<TopicPartition, Long> logEnds = new HashMap<>();
            List<Map<String, Object>> topics = new ArrayList<>();
            Map<String, Map<String, Object>> topicDetails = new LinkedHashMap<>();
            long partitionTotal = 0;
            long replicaTotal = 0;
            long urpTotal = 0;
            long offlineTotal = 0;
            int maxRf = 0;
    
            for (String name : names) {
                TopicDescription desc = descriptions.get(name);
                if (desc == null) {
                    continue;
                }
                int rf = 0;
                int urp = 0;
                int offline = 0;
                List<Map<String, Object>> partitionDetails = new ArrayList<>();
                for (TopicPartitionInfo partition : desc.partitions()) {
                    int replicas = partition.replicas() == null ? 0 : partition.replicas().size();
                    int isr = partition.isr() == null ? 0 : partition.isr().size();
                    rf = Math.max(rf, replicas);
                    if (isr < replicas) {
                        urp++;
                    }
                    if (partition.leader() == null) {
                        offline++;
                    }
                    int leaderId = partition.leader() == null ? -1 : partition.leader().id();
                    if (partition.leader() != null) {
                        brokerStats.computeIfAbsent(leaderId, id -> new int[2])[0]++;
                    }
                    if (partition.replicas() != null) {
                        for (Node replica : partition.replicas()) {
                            brokerStats.computeIfAbsent(replica.id(), id -> new int[2])[1]++;
                        }
                    }
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("partition", partition.partition());
                    item.put("leader", leaderId);
                    item.put("replicas", ids(partition.replicas()));
                    item.put("isr", ids(partition.isr()));
                    partitionDetails.add(item);
                    TopicPartition tp = new TopicPartition(name, partition.partition());
                    logEnds.put(tp, null);
                    partitionTotal++;
                    replicaTotal += replicas;
                }
                maxRf = Math.max(maxRf, rf);
                urpTotal += urp;
                offlineTotal += offline;
                Config config = configs.get(new ConfigResource(ConfigResource.Type.TOPIC, name));
                Map<String, Object> configMap = configMap(config);
                String policy = text(configMap.get("cleanup.policy"));
                String retention = retentionText(text(configMap.get("retention.ms")));
                boolean internal = name.startsWith("__");
    
                Map<String, Object> topic = new LinkedHashMap<>();
                topic.put("name", name);
                topic.put("partitions", desc.partitions().size());
                topic.put("rf", rf);
                topic.put("retention", retention == null ? "—" : retention);
                topic.put("size", "—");
                topic.put("policy", policy == null ? "—" : policy);
                topic.put("internal", internal);
                topic.put("status", offline > 0 ? "不可用" : (urp > 0 ? "副本不足" : "正常"));
                topic.put("urp", urp);
                topic.put("offline", offline);
                topic.put("earliestOffset", -1L);
                topic.put("latestOffset", -1L);
                topic.put("offsetPartial", offline > 0);
                topics.add(topic);
    
                Map<String, Object> detail = new LinkedHashMap<>(topic);
                detail.put("configs", configMap);
                detail.put("partitionDetails", partitionDetails);
                topicDetails.put(name, detail);
            }
    
            // 批次 2 只做元数据快照；Log End Offset 在部分存在离线分区的集群上会长时间阻塞，
            // 这里不参与快照主链路，Lag 数据留到批次 3 的按分区采集处理。
            fillTopicOffsets(admin, topics, topicDetails, (int) Math.min(timeout, 5000));
    
            List<Map<String, Object>> groups = new ArrayList<>();
            Map<String, Map<String, Object>> groupDetails = new LinkedHashMap<>();
            String groupWarning = null;
            try {
                // 组接口失败不应拖慢整张快照；测试集群有不可达 Broker 时最多等 5 秒。
                buildGroups(admin, logEnds, Math.min(timeout, 5000), groups, groupDetails);
            } catch (Exception e) {
                // 部分测试集群的 advertised.listeners 配成 localhost，导致 broker 元数据可读但组接口不可达。
                // 此时仍应返回 Topic/集群快照，消费者组降级为空并给出提示。
                String detail = e.getMessage();
                if (detail == null || detail.isBlank() || "TimeoutException".equals(detail)) {
                    detail = "消费者组接口超时，通常由 Broker 的 advertised.listeners 指向 localhost 或不可达地址导致";
                }
                detail = detail.replace("org.apache.kafka.common.errors.", "");
                if (detail.contains("Error listing groups")) {
                    detail = "无法连接消费者组接口（Broker 广播地址不可达）";
                }
                groupWarning = "消费者组数据不可用: " + detail;
                for (Node node : nodes) {
                    if ("localhost".equalsIgnoreCase(node.host()) || "127.0.0.1".equals(node.host())) {
                        groupWarning += "；broker-" + node.id() + " 广播地址为 " + node.host() + ":" + node.port();
                    }
                }
                log.warn("[kafka-monitor] 集群 {} {}", clusterKey, groupWarning);
            }
    
            List<Map<String, Object>> brokers = new ArrayList<>();
            for (Node node : nodes) {
                int[] stats = brokerStats.getOrDefault(node.id(), new int[2]);
                Map<String, Object> broker = new LinkedHashMap<>();
                broker.put("id", node.id());
                broker.put("host", node.host());
                broker.put("port", node.port());
                broker.put("rack", node.rack() == null ? "—" : node.rack());
                broker.put("leaders", stats[0]);
                broker.put("replicas", stats[1]);
                brokers.add(broker);
            }
            brokers.sort(Comparator.comparingInt(item -> (int) num(item.get("id"))));
    
            String status = urpTotal == 0 && offlineTotal == 0 ? "健康" : "告警";
            persistBrokers(clusterKey, brokers);
            updateMeta(clusterKey, kafkaClusterId, controller == null ? 0 : controller.id(),
                names.size(), partitionTotal, groups.size(), urpTotal, offlineTotal, status);
    
            Map<String, Object> info = new LinkedHashMap<>();
            info.put("kafkaClusterId", kafkaClusterId);
            info.put("controllerId", controller == null ? 0 : controller.id());
            info.put("brokers", brokers);
            info.put("version", row.get("kafka_version"));
            info.put("security", row.get("security_detail"));
            info.put("bootstrap", row.get("bootstrap_servers"));
    
            Map<String, Object> counts = new LinkedHashMap<>();
            counts.put("topics", names.size());
            counts.put("partitions", partitionTotal);
            counts.put("replicas", replicaTotal);
            counts.put("groups", groups.size());
            counts.put("underReplicated", urpTotal);
            counts.put("offline", offlineTotal);
            counts.put("defaultReplicationFactor", maxRf == 0 ? intValue(row.get("default_rf"), 3) : maxRf);
    
            Map<String, Object> snapshot = new LinkedHashMap<>();
            snapshot.put("clusterId", clusterKey);
            snapshot.put("generatedAt", generatedAt);
            snapshot.put("stale", false);
            snapshot.put("error", groupWarning);
            snapshot.put("live", true);
            snapshot.put("cluster", info);
            snapshot.put("counts", counts);
            snapshot.put("status", status);
            return new LiveModel(snapshot, topics, groups, topicDetails, groupDetails);
        }

    /**
         * 聚合 Topic 所有可用分区的最早/最新偏移量。只读取有 leader 的分区，
         * 离线分区会让整批 listOffsets 失败，因此不进入请求；页面用 offsetPartial 标识不完整。
         */
        private void fillTopicOffsets(AdminClient admin, List<Map<String, Object>> topics,
                                      Map<String, Map<String, Object>> topicDetails, int timeout) {
            Map<TopicPartition, OffsetSpec> request = new LinkedHashMap<>();
            for (Map<String, Object> topic : topics) {
                Map<String, Object> detail = topicDetails.get(text(topic.get("name")));
                if (detail == null) {
                    continue;
                }
                for (Map<String, Object> partition : list(detail.get("partitionDetails"))) {
                    if (num(partition.get("leader")) < 0) {
                        continue;
                    }
                    request.put(new TopicPartition(text(topic.get("name")), (int) num(partition.get("partition"))),
                        OffsetSpec.earliest());
                }
            }
            if (request.isEmpty()) {
                return;
            }
            try {
                Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> earliest =
                    admin.listOffsets(request, new ListOffsetsOptions().timeoutMs(timeout))
                        .all().get(timeout, TimeUnit.MILLISECONDS);
    
                Map<TopicPartition, OffsetSpec> latestRequest = new LinkedHashMap<>();
                request.keySet().forEach(tp -> latestRequest.put(tp, OffsetSpec.latest()));
                Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> latest =
                    admin.listOffsets(latestRequest, new ListOffsetsOptions().timeoutMs(timeout))
                        .all().get(timeout, TimeUnit.MILLISECONDS);
    
                Map<String, long[]> sums = new LinkedHashMap<>();
                Map<String, Integer> counts = new LinkedHashMap<>();
                earliest.forEach((tp, info) -> {
                    long[] sum = sums.computeIfAbsent(tp.topic(), k -> new long[2]);
                    sum[0] += info.offset();
                    counts.merge(tp.topic(), 1, Integer::sum);
                });
                latest.forEach((tp, info) -> sums.computeIfAbsent(tp.topic(), k -> new long[2])[1] += info.offset());
    
                for (Map<String, Object> topic : topics) {
                    String name = text(topic.get("name"));
                    int count = counts.getOrDefault(name, 0);
                    if (count <= 0) {
                        continue;
                    }
                    long[] sum = sums.get(name);
                    topic.put("earliestOffset", sum[0]);
                    topic.put("latestOffset", sum[1]);
                    topic.put("offsetPartitions", count);
                    Map<String, Object> detail = topicDetails.get(name);
                    if (detail != null) {
                        detail.put("earliestOffset", sum[0]);
                        detail.put("latestOffset", sum[1]);
                        detail.put("offsetPartitions", count);
                    }
                }
            } catch (Exception e) {
                log.warn("[kafka-monitor] 读取 Topic 最早/最新偏移量失败: {}", rootMessage(e));
                topics.forEach(topic -> topic.put("offsetError", true));
            }
        }

    /** fillLogEnds。 */
    private void fillLogEnds(AdminClient admin, Map<TopicPartition, Long> logEnds, int timeout) {        if (logEnds.isEmpty()) {
                return;
            }
            try {
                Map<TopicPartition, OffsetSpec> request = new HashMap<>();
                logEnds.keySet().forEach(tp -> request.put(tp, OffsetSpec.latest()));
                Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> result =
                    admin.listOffsets(request, new ListOffsetsOptions().timeoutMs(timeout))
                        .all().get(timeout, TimeUnit.MILLISECONDS);
                result.forEach((tp, info) -> logEnds.put(tp, info.offset()));
            } catch (Exception e) {
                log.warn("[kafka-monitor] 读取 Log End Offset 失败: {}", rootMessage(e));
            }
        }

    /** buildGroups 方法。 */
    private void buildGroups(AdminClient admin, Map<TopicPartition, Long> logEnds, int timeout,
                                 List<Map<String, Object>> groups, Map<String, Map<String, Object>> groupDetails)
            throws Exception {
            Collection<ConsumerGroupListing> listings = admin.listConsumerGroups(
                new ListConsumerGroupsOptions().timeoutMs(timeout)).all().get(timeout, TimeUnit.MILLISECONDS);
            List<String> groupIds = listings.stream().map(ConsumerGroupListing::groupId).sorted()
                .collect(Collectors.toList());
            if (groupIds.isEmpty()) {
                return;
            }
            Map<String, ConsumerGroupDescription> descriptions = new HashMap<>();
            try {
                DescribeConsumerGroupsResult described = admin.describeConsumerGroups(
                    groupIds, new DescribeConsumerGroupsOptions().timeoutMs(timeout));
                Map<String, KafkaFuture<ConsumerGroupDescription>> futures = described.describedGroups();
                for (String groupId : groupIds) {
                    KafkaFuture<ConsumerGroupDescription> future = futures.get(groupId);
                    if (future == null) {
                        continue;
                    }
                    try {
                        descriptions.put(groupId, future.get(Math.max(timeout, 5000L), TimeUnit.MILLISECONDS));
                    } catch (Exception e) {
                        log.warn("[kafka-monitor] 读取消费组 {} 详情失败: {}", groupId, rootMessage(e));
                    }
                }
            } catch (Exception e) {
                log.warn("[kafka-monitor] 批量读取消费者组详情失败: {}", rootMessage(e));
            }
            for (String groupId : groupIds) {
                ConsumerGroupDescription description = descriptions.get(groupId);
                Map<TopicPartition, OffsetAndMetadata> offsets = Collections.emptyMap();
                try {
                    offsets = admin.listConsumerGroupOffsets(groupId,
                        new ListConsumerGroupOffsetsOptions().timeoutMs(timeout))
                        .partitionsToOffsetAndMetadata().get(Math.max(timeout, 5000L), TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    log.warn("[kafka-monitor] 读取消费组 {} 位点失败: {}", groupId, rootMessage(e));
                }
                Set<String> topicNames = new LinkedHashSet<>();
                offsets.keySet().forEach(tp -> topicNames.add(tp.topic()));
                List<Map<String, Object>> members = new ArrayList<>();
                if (description != null && description.members() != null) {
                    for (MemberDescription member : description.members()) {
                        Map<String, Object> memberItem = new LinkedHashMap<>();
                        memberItem.put("memberId", member.consumerId());
                        memberItem.put("clientId", member.clientId());
                        // 消费端上报的 host 形如 "/192.168.52.1"，去掉前导斜杠方便阅读
                        String memberHost = member.host() == null ? "—" : member.host().replaceFirst("^/+", "");
                        memberItem.put("host", memberHost);
                        List<Map<String, Object>> assignments = new ArrayList<>();
                        if (member.assignment() != null) {
                            Map<String, List<Integer>> byTopic = new LinkedHashMap<>();
                            for (TopicPartition tp : member.assignment().topicPartitions()) {
                                byTopic.computeIfAbsent(tp.topic(), ignored -> new ArrayList<>()).add(tp.partition());
                                topicNames.add(tp.topic());
                            }
                            byTopic.forEach((topic, partitions) -> {
                                Map<String, Object> assignment = new LinkedHashMap<>();
                                assignment.put("topic", topic);
                                assignment.put("partitions", partitions);
                                assignments.add(assignment);
                            });
                        }
                        memberItem.put("assignments", assignments);
                        members.add(memberItem);
                    }
                }
    
                List<Map<String, Object>> lag = new ArrayList<>();
                // 快照里的 logEnds 只有分区键、值全为 null（批次 2 为了不被离线分区拖住，未取 LEO）。
                // P8：先对缺失分区做一次批量 ListOffsets（每组一次 RPC），失败再按分区回退，
                // 避免 24 组 × 每分区一次调用把首屏拖到分钟级。
                Map<TopicPartition, Long> missing = new HashMap<>();
                for (TopicPartition tp : offsets.keySet()) {
                    if (logEnds.get(tp) == null) {
                        missing.put(tp, null);
                    }
                }
                if (!missing.isEmpty()) {
                    try {
                        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
                        missing.keySet().forEach(tp -> request.put(tp, OffsetSpec.latest()));
                        long batchTimeout = Math.max(2000L, timeout);
                        int batchTimeoutMs = (int) Math.min(Integer.MAX_VALUE, batchTimeout);
                        Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> result =
                            admin.listOffsets(request, new ListOffsetsOptions().timeoutMs(batchTimeoutMs))
                                .all().get(batchTimeout, TimeUnit.MILLISECONDS);
                        result.forEach((tp, info) -> logEnds.put(tp, info.offset()));
                    } catch (Exception e) {
                        log.warn("[kafka-monitor] 批量读取 Log End Offset 失败，回退逐分区: {}", rootMessage(e));
                        for (TopicPartition tp : missing.keySet()) {
                            if (logEnds.get(tp) != null) {
                                continue;
                            }
                            try {
                                Long end = admin.listOffsets(Collections.singletonMap(tp, OffsetSpec.latest()),
                                        new ListOffsetsOptions().timeoutMs(Math.max(1000, timeout)))
                                    .partitionResult(tp).get(Math.max(1000, timeout), TimeUnit.MILLISECONDS).offset();
                                logEnds.put(tp, end);
                            } catch (Exception ignored) {
                                log.warn("[kafka-monitor] 读取 {} 的 Log End Offset 失败: {}", tp, rootMessage(ignored));
                            }
                        }
                    }
                }
                long totalLag = 0;
                for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
                    TopicPartition tp = entry.getKey();
                    long committed = entry.getValue() == null ? -1 : entry.getValue().offset();
                    Long end = logEnds.get(tp);
                    long partitionLag = committed >= 0 && end != null ? Math.max(0, end - committed) : 0;
                    totalLag += partitionLag;
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("topic", tp.topic());
                    item.put("partition", tp.partition());
                    item.put("committed", committed);
                    item.put("logEnd", end == null ? 0 : end);
                    item.put("logOffset", partitionLag);
                    lag.add(item);
                }
    
                String state = description == null || description.state() == null
                    ? (offsets.isEmpty() ? "Unknown" : "Empty")
                    : description.state().toString();
                int memberCount = description == null || description.members() == null
                    ? 0 : description.members().size();
                int coordinatorId = description == null || description.coordinator() == null
                    ? -1 : description.coordinator().id();
    
                Map<String, Object> group = new LinkedHashMap<>();
                group.put("name", groupId);
                group.put("state", state);
                group.put("members", memberCount);
                group.put("topics", topicNames.isEmpty() ? "—" : String.join(", ", topicNames));
                group.put("lag", totalLag);
                group.put("coordinator", coordinatorId);
                groups.add(group);
    
                Map<String, Object> detail = new LinkedHashMap<>();
                detail.put("name", groupId);
                detail.put("state", state);
                detail.put("coordinator", coordinatorId);
                detail.put("members", members);
                detail.put("subscriptions", new ArrayList<>(topicNames));
                detail.put("lag", lag);
                detail.put("filteredLag", totalLag);
                groupDetails.put(groupId, detail);
            }
        }

    /** persistBroker 列表。 */
    private void persistBrokers(String clusterKey, List<Map<String, Object>> brokers) {
            try {
                adminDao.deleteBrokers(clusterKey);
                for (Map<String, Object> broker : brokers) {
                    adminDao.insertBroker(clusterKey, num(broker.get("id")), text(broker.get("host")),
                        num(broker.get("port")), text(broker.get("rack")), num(broker.get("leaders")),
                        num(broker.get("replicas")));
                }
            } catch (Exception e) {
                log.warn("[kafka-monitor] 写入 Broker 摘要失败 {}: {}", clusterKey, rootMessage(e));
            }
        }

    /** updateMeta 方法。 */
    private void updateMeta(String clusterKey, String kafkaClusterId, int controllerId, int topics,
                                long partitions, int groups, long urp, long offline, String status) {
            try {
                adminDao.updateSnapshotMeta(clusterKey, kafkaClusterId, controllerId, topics, partitions,
                    groups, urp, offline, status, System.currentTimeMillis());
            } catch (Exception e) {
                log.warn("[kafka-monitor] 更新集群摘要失败 {}: {}", clusterKey, rootMessage(e));
            }
        }

    /** 集群Row。 */
    private Map<String, Object> clusterRow(String clusterId) {
            Map<String, Object> row = adminDao.findById(clusterId);
            if (row == null) {
                throw new JarbootException(404, "集群不存在: " + clusterId);
            }
            return row;
        }

    /** 配置Map。 */
    private Map<String, Object> configMap(Config config) {
            Map<String, Object> result = new LinkedHashMap<>();
            if (config == null) {
                return result;
            }
            for (ConfigEntry entry : config.entries()) {
                result.put(entry.name(), entry.value() == null ? "" : entry.value());
            }
            return result;
        }

    /** 保留期转换为文本。 */
    private String retentionText(String value) {
            if (value == null || value.isBlank()) {
                return null;
            }
            try {
                long ms = Long.parseLong(value);
                if (ms < 0) {
                    return "永久";
                }
                long days = Math.max(1, ms / 86_400_000L);
                return days + " 天";
            } catch (NumberFormatException e) {
                return value;
            }
        }

    /** 分页数据。 */
    private Map<String, Object> page(List<Map<String, Object>> items, int page, int pageSize) {
            int safePage = Math.max(1, page);
            int safeSize = Math.max(1, Math.min(MAX_PAGE_SIZE, pageSize));
            int from = Math.min(items.size(), (safePage - 1) * safeSize);
            int to = Math.min(items.size(), from + safeSize);
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("total", items.size());
            data.put("page", safePage);
            data.put("pageSize", safeSize);
            data.put("items", new ArrayList<>(items.subList(from, to)));
            return data;
        }

        /** 列表。 */
    @SuppressWarnings("unchecked")
        private List<Map<String, Object>> list(Object value) {
            return value instanceof List ? (List<Map<String, Object>>) value : new ArrayList<>();
        }

    /** string列表。 */
    private List<String> stringList(Object value) {
            if (!(value instanceof List)) {
                return new ArrayList<>();
            }
            List<String> result = new ArrayList<>();
            for (Object item : (List<Object>) value) {
                if (item != null) {
                    result.add(String.valueOf(item));
                }
            }
            return result;
        }

    /** ids。 */
    private List<Integer> ids(List<Node> nodes) {
            if (nodes == null) {
                return new ArrayList<>();
            }
            return nodes.stream().map(Node::id).collect(Collectors.toList());
        }

    /** 转换为文本。 */
    private String text(Object value) {
            return value == null ? null : String.valueOf(value);
        }

    /** 整数值。 */
    private int intValue(Object value, int fallback) {
            if (value == null) return fallback;
            try {
                return Integer.parseInt(String.valueOf(value));
            } catch (NumberFormatException e) {
                return fallback;
            }
        }

    /** rootMessage。 */
    private String rootMessage(Throwable error) {
            Throwable current = error;
            while (current.getCause() != null && current.getCause() != current) {
                current = current.getCause();
            }
            return current.getMessage() == null ? current.getClass().getSimpleName() : current.getMessage();
        }

    private static class CachedModel {
            private final LiveModel model;
            private final long expiresAt;
    
           /** Cached模型。 */
            private CachedModel(LiveModel model, long expiresAt) {
                this.model = model;
                this.expiresAt = expiresAt;
            }
        }

    private static class LiveModel {
            private final Map<String, Object> snapshot;
            private final List<Map<String, Object>> topics;
            private final List<Map<String, Object>> groups;
            private final Map<String, Map<String, Object>> topicDetails;
            private final Map<String, Map<String, Object>> groupDetails;
    
            /** LiveModel 方法。 */
            private LiveModel(Map<String, Object> snapshot, List<Map<String, Object>> topics,
                              List<Map<String, Object>> groups,
                              Map<String, Map<String, Object>> topicDetails,
                              Map<String, Map<String, Object>> groupDetails) {
                this.snapshot = snapshot;
                this.topics = topics;
                this.groups = groups;
                this.topicDetails = topicDetails;
                this.groupDetails = groupDetails;
            }
        }
}
