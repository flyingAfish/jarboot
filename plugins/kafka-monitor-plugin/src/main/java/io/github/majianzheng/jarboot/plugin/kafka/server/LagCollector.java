package io.github.majianzheng.jarboot.plugin.kafka.server;


import io.github.majianzheng.jarboot.plugin.kafka.client.kafka.AdminClientPool;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import io.github.majianzheng.jarboot.plugin.kafka.dao.KafkaAdminDao;
import io.github.majianzheng.jarboot.plugin.kafka.dao.LagRepository;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 分区消费位点采集：读消费者组已提交位点与分区 Log End Offset，把每分区的位点差写入
 * {@code log_offset} 列后批量入库。
 *
 * <p>只采 {@code source_type=LIVE} 的集群；演示集群的 Lag 由种子数据提供。采集过程对
 * “部分 Broker 不可达”的集群做了隔离：组接口超时只降级该集群，Log End Offset 按分区
 * 逐个取结果，单个分区失败不影响其他分区。</p>
 */
@Service
public class LagCollector {
    private static final Logger log = LoggerFactory.getLogger(LagCollector.class);
    private static final String MODE_ALL_ACTIVE = "ALL_ACTIVE";
    private static final String MODE_PRIMARY = "PRIMARY_PER_TOPIC";

    private final KafkaDataSourceProvider dataSource;
    private final KafkaAdminDao kafkaAdminDao;
    private final AdminClientPool clientPool;
    private final PluginConfigStore configStore;
    private final LagRepository repository;

    /** LagCollector 方法。 */
    public LagCollector(KafkaDataSourceProvider dataSource, KafkaAdminDao kafkaAdminDao, AdminClientPool clientPool,
                        PluginConfigStore configStore, LagRepository repository) {
        this.dataSource = dataSource;
        this.kafkaAdminDao = kafkaAdminDao;
        this.clientPool = clientPool;
        this.configStore = configStore;
        this.repository = repository;
    }

    /** 配置。 */
    public PluginConfig.Lag config() {
        PluginConfig.Lag lag = configStore.get().lag;
        return lag == null ? new PluginConfig.Lag() : lag;
    }

    /**
     * 跑一轮全量采集。
     *
     * @return 本轮结果摘要，供接口与页面展示
     */
    public synchronized Map<String, Object> collectAll() {
        long startedAt = System.currentTimeMillis();
        PluginConfig.Lag cfg = config();
        int interval = Math.max(10, Math.min(3600, cfg.intervalSeconds));
        long slot = startedAt - (startedAt % (interval * 1000L));
        String mode = mode(cfg);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("runAt", startedAt);
        result.put("collectTime", slot);
        result.put("mode", mode);
        result.put("intervalSeconds", interval);
        result.put("writeTable", "kafka_partition_lag");

        List<Map<String, Object>> rows = new ArrayList<>();
        List<String> errors = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        int clusters = 0;
        int groups = 0;
        int subjects = 0;
        int skipped = 0;

        if (!dataSource.isReady()) {
            result.put("error", "MySQL 未连接，跳过本轮 Lag 采集");
            result.put("rows", 0);
            result.put("durationMs", System.currentTimeMillis() - startedAt);
            repository.saveLastRun(result);
            return result;
        }

        List<Map<String, Object>> clusterRows;
        try {
            clusterRows = kafkaAdminDao.findLiveRowsForLag();
        } catch (Exception e) {
            result.put("error", "读取集群配置失败: " + message(e));
            result.put("rows", 0);
            result.put("durationMs", System.currentTimeMillis() - startedAt);
            repository.saveLastRun(result);
            return result;
        }

        for (Map<String, Object> clusterRow : clusterRows) {
            String clusterKey = text(clusterRow.get("cluster_key"));
            try {
                ClusterResult stat = collectCluster(clusterRow, slot, mode, rows);
                clusters++;
                groups += stat.groups;
                subjects += stat.partitions;
                skipped += stat.skipped;
                if (stat.warning != null) {
                    errors.add(clusterKey + ": " + stat.warning);
                }
                for (String warning : stat.warnings) {
                    warnings.add(clusterKey + ": " + warning);
                }
            } catch (Exception e) {
                String reason = message(e);
                errors.add(clusterKey + ": " + reason);
                log.warn("[kafka-monitor] Lag 采集失败 {}: {}", clusterKey, reason);
            }
        }

        int inserted = 0;
        try {
            inserted = repository.insert(rows);
        } catch (Exception e) {
            errors.add("写入 kafka_partition_lag 失败: " + message(e));
            log.warn("[kafka-monitor] Lag 落库失败: {}", message(e));
        }

        long finishedAt = System.currentTimeMillis();
        result.put("clusters", clusters);
        result.put("groups", groups);
        result.put("partitions", subjects);
        result.put("samples", rows.size());
        result.put("rows", inserted);
        result.put("skipped", skipped);
        result.put("durationMs", finishedAt - startedAt);
        result.put("errors", errors);
        result.put("warnings", warnings);
        if (!errors.isEmpty()) {
            result.put("error", String.join("；", errors));
        }
        repository.saveLastRun(result);
        log.info("[kafka-monitor] Lag 采集完成 mode={} clusters={} groups={} partitions={} rows={} cost={}ms",
            mode, clusters, groups, subjects, inserted, finishedAt - startedAt);
        return result;
    }

    /** collectCluster 方法。 */
    private ClusterResult collectCluster(Map<String, Object> clusterRow, long slot, String mode,
                                         List<Map<String, Object>> rows) throws Exception {
        ClusterResult stat = new ClusterResult();
        String clusterKey = text(clusterRow.get("cluster_key"));
        AdminClient admin = clientPool.get(clusterRow);
        int configured = intValue(clusterRow.get("request_timeout_ms"), 12000);
        int timeout = Math.max(3000, Math.min(configured, 8000));

        List<String> topics = new ArrayList<>(admin.listTopics(
                new ListTopicsOptions().listInternal(false).timeoutMs(timeout))
            .names().get(timeout, TimeUnit.MILLISECONDS));
        if (topics.isEmpty()) {
            stat.warning = "集群没有业务 Topic，跳过";
            return stat;
        }

        Collection<ConsumerGroupListing> listings;
        try {
            listings = admin.listConsumerGroups(new ListConsumerGroupsOptions().timeoutMs(Math.min(timeout, 5000)))
                .all().get(Math.max(timeout, 5000), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            stat.warning = "消费者组接口不可用（通常是 Broker 广播地址指向 localhost）: " + message(e);
            return stat;
        }
        List<String> groupIds = listings.stream().map(ConsumerGroupListing::groupId)
                .distinct().sorted().collect(java.util.stream.Collectors.toList());
        if (groupIds.isEmpty()) {
            stat.warning = "集群当前没有消费者组，暂无可采集的提交位点";
            return stat;
        }

        Map<String, ConsumerGroupDescription> descriptions = new HashMap<>();
        try {
            DescribeConsumerGroupsResult described = admin.describeConsumerGroups(groupIds,
                    new DescribeConsumerGroupsOptions().timeoutMs(Math.min(timeout, 5000)));
            Map<String, KafkaFuture<ConsumerGroupDescription>> futures = described.describedGroups();
            for (String groupId : groupIds) {
                KafkaFuture<ConsumerGroupDescription> future = futures.get(groupId);
                if (future == null) {
                    continue;
                }
                try {
                    descriptions.put(groupId, future.get(Math.max(timeout, 5000), TimeUnit.MILLISECONDS));
                } catch (Exception e) {
                    stat.warnings.add("部分消费者组详情读取失败: " + groupId + " " + message(e));
                }
            }
        } catch (Exception e) {
            stat.warnings.add("消费者组详情读取失败: " + message(e));
        }

        Set<String> topicSet = new HashSet<>(topics);
        Map<String, Set<String>> groupTopics = new HashMap<>();
        Map<String, Integer> memberCount = new HashMap<>();
        for (String groupId : groupIds) {
            ConsumerGroupDescription description = descriptions.get(groupId);
            groupTopics.put(groupId, subscribedTopics(description));
            memberCount.put(groupId, description == null || description.members() == null
                ? 0 : description.members().size());
        }

        List<String> selectedGroups = new ArrayList<>();
        Map<String, Set<String>> groupAllowedTopics = new HashMap<>();
        Map<String, Map<TopicPartition, OffsetAndMetadata>> offsetCache = new HashMap<>();
        if (MODE_ALL_ACTIVE.equals(mode)) {
            // 全量模式同时覆盖活跃组和 Empty 组；Empty 组仍可能保留需要展示和告警的 committed offset。
            selectedGroups.addAll(groupIds);
            for (String groupId : groupIds) {
                groupAllowedTopics.put(groupId, topicSet);
            }
        } else {
            // Empty 组没有成员分配关系，先从已提交位点恢复订阅 Topic，避免主组选择漏掉离线消费者。
            for (String groupId : groupIds) {
                if (!groupTopics.getOrDefault(groupId, Collections.emptySet()).isEmpty()) {
                    continue;
                }
                try {
                    Map<TopicPartition, OffsetAndMetadata> committed = fetchGroupOffsets(admin, groupId, timeout);
                    offsetCache.put(groupId, committed);
                    Set<String> subscribed = new LinkedHashSet<>();
                    for (TopicPartition tp : committed.keySet()) {
                        if (topicSet.contains(tp.topic())) {
                            subscribed.add(tp.topic());
                        }
                    }
                    groupTopics.put(groupId, subscribed);
                } catch (Exception e) {
                    stat.warnings.add("读取消费者组 " + groupId + " 位点失败: " + message(e));
                }
            }

            Map<String, String> primaryByTopic = new LinkedHashMap<>();
            for (String topic : topics) {
                if (topic.startsWith("__")) {
                    continue;
                }
                String best = null;
                for (String groupId : groupIds) {
                    if (!groupTopics.getOrDefault(groupId, Collections.emptySet()).contains(topic)) {
                        continue;
                    }
                    if (best == null) {
                        best = groupId;
                        continue;
                    }
                    int current = memberCount.getOrDefault(groupId, 0);
                    int bestCount = memberCount.getOrDefault(best, 0);
                    if (current > bestCount || (current == bestCount && groupId.compareTo(best) < 0)) {
                        best = groupId;
                    }
                }
                if (best != null) {
                    primaryByTopic.put(topic, best);
                }
            }
            for (Map.Entry<String, String> entry : primaryByTopic.entrySet()) {
                groupAllowedTopics.computeIfAbsent(entry.getValue(), key -> new HashSet<>()).add(entry.getKey());
                if (!selectedGroups.contains(entry.getValue())) {
                    selectedGroups.add(entry.getValue());
                }
            }
            if (selectedGroups.isEmpty()) {
                if (stat.warning == null) {
                    stat.warning = "没有消费者组订阅该集群的业务 Topic";
                }
                return stat;
            }
        }

        Map<String, Map<TopicPartition, OffsetAndMetadata>> offsetsByGroup = new LinkedHashMap<>();
        for (String groupId : selectedGroups) {
            Set<String> allowed = groupAllowedTopics.getOrDefault(groupId, Collections.emptySet());
            if (allowed.isEmpty()) {
                continue;
            }
            try {
                Map<TopicPartition, OffsetAndMetadata> offsets = offsetCache.containsKey(groupId)
                        ? offsetCache.get(groupId)
                        : fetchGroupOffsets(admin, groupId, timeout);
                Map<TopicPartition, OffsetAndMetadata> filtered = new LinkedHashMap<>();
                for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
                    if (allowed.contains(entry.getKey().topic())) {
                        filtered.put(entry.getKey(), entry.getValue());
                    }
                }
                if (!filtered.isEmpty()) {
                    offsetsByGroup.put(groupId, filtered);
                }
            } catch (Exception e) {
                stat.warnings.add("读取消费者组 " + groupId + " 位点失败: " + message(e));
            }
        }
        if (offsetsByGroup.isEmpty()) {
            if (stat.warning == null) {
                stat.warning = "消费者组没有已提交的分区位点";
            }
            return stat;
        }

        Set<TopicPartition> partitions = new HashSet<>();
        offsetsByGroup.values().forEach(offsets -> partitions.addAll(offsets.keySet()));
        Map<TopicPartition, Long> logEnds = readLogEndOffsets(admin, partitions, timeout);

        long collectedAt = System.currentTimeMillis();
        for (Map.Entry<String, Map<TopicPartition, OffsetAndMetadata>> groupEntry : offsetsByGroup.entrySet()) {
            String groupId = groupEntry.getKey();
            stat.groups++;
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : groupEntry.getValue().entrySet()) {
                TopicPartition tp = entry.getKey();
                Long logEnd = logEnds.get(tp);
                if (logEnd == null) {
                    stat.skipped++;
                    continue;
                }
                long committed = entry.getValue() == null ? -1L : entry.getValue().offset();
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("clusterId", clusterKey);
                row.put("groupId", groupId);
                row.put("topic", tp.topic());
                row.put("partition", tp.partition());
                row.put("collectTime", slot);
                row.put("logEnd", logEnd);
                if (committed < 0) {
                    row.put("committed", null);
                    // 无已提交位点：整段日志都未消费，位点差按当前日志末端位点记满
                    row.put("logOffset", logEnd);
                } else {
                    row.put("committed", committed);
                    row.put("logOffset", Math.max(0L, logEnd - committed));
                }
                row.put("collectedAt", collectedAt);
                rows.add(row);
                stat.partitions++;
            }
        }
        return stat;
    }

    /** fetchGroupOffsets 方法。 */
    private Map<TopicPartition, OffsetAndMetadata> fetchGroupOffsets(AdminClient admin, String groupId, int timeout)
            throws Exception {
        return admin.listConsumerGroupOffsets(groupId,
                        new ListConsumerGroupOffsetsOptions().timeoutMs(Math.min(timeout, 5000)))
                .partitionsToOffsetAndMetadata()
                .get(Math.max(timeout, 5000), TimeUnit.MILLISECONDS);
    }

    /**
     * 逐个分区取 Log End Offset。离线分区会让 {@code all()} 整体超时，因此按分区 future 拿结果，
     * 单个分区失败只丢这一行，不拖垮整轮采集。
     */
    private Map<TopicPartition, Long> readLogEndOffsets(AdminClient admin, Set<TopicPartition> partitions,
                                                        int timeout) {
        Map<TopicPartition, Long> ends = new HashMap<>();
        if (partitions.isEmpty()) {
            return ends;
        }
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(tp -> request.put(tp, OffsetSpec.latest()));
        ListOffsetsResult result;
        try {
            result = admin.listOffsets(request, new ListOffsetsOptions().timeoutMs(Math.min(timeout, 4000)));
        } catch (Exception e) {
            log.warn("[kafka-monitor] 请求 Log End Offset 失败: {}", message(e));
            return ends;
        }
        long deadline = System.currentTimeMillis() + Math.max(6000, timeout);
        for (TopicPartition tp : request.keySet()) {
            long remaining = deadline - System.currentTimeMillis();
            if (remaining <= 0) {
                break;
            }
            try {
                ends.put(tp, result.partitionResult(tp).get(remaining, TimeUnit.MILLISECONDS).offset());
            } catch (Exception ignored) {
                // 分区 Leader 不可达时丢弃该分区，下一轮继续尝试
            }
        }
        return ends;
    }

    /** subscribedTopic 列表。 */
    private Set<String> subscribedTopics(ConsumerGroupDescription description) {
        Set<String> topics = new HashSet<>();
        if (description == null) {
            return topics;
        }
        if (description.members() != null) {
            for (MemberDescription member : description.members()) {
                if (member.assignment() == null || member.assignment().topicPartitions() == null) {
                    continue;
                }
                member.assignment().topicPartitions().forEach(tp -> topics.add(tp.topic()));
            }
        }
        return topics;
    }

    /** 模式。 */
    private String mode(PluginConfig.Lag cfg) {
        String mode = cfg == null ? null : cfg.mode;
        return MODE_ALL_ACTIVE.equalsIgnoreCase(mode) ? MODE_ALL_ACTIVE : MODE_PRIMARY;
    }

    /** 转换为文本。 */
    private String text(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    /** 整数值。 */
    private int intValue(Object value, int fallback) {
        if (value == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** message。 */
    private String message(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        String text = current.getMessage();
        return text == null ? current.getClass().getSimpleName()
            : text.replace("org.apache.kafka.common.errors.", "");
    }

    private static class ClusterResult {
        private int groups;
        private int partitions;
        private int skipped;
        private String warning;
        private final List<String> warnings = new ArrayList<>();
    }
}
