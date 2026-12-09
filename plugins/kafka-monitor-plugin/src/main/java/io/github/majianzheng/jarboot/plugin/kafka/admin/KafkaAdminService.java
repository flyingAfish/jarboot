package io.github.majianzheng.jarboot.plugin.kafka.admin;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.plugin.kafka.store.KafkaDataSourceProvider;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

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

/**
 * 真实 Kafka Admin 快照与只读查询。快照按集群缓存 60 秒，首次/切换集群时拉取。
 */
@Service
public class KafkaAdminService {
    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);
    private static final long CACHE_TTL_MS = 60_000L;
    private static final int MAX_PAGE_SIZE = 500;

    private final KafkaDataSourceProvider dataSource;
    private final AdminClientPool clientPool;
    private final Map<String, CachedModel> cache = new ConcurrentHashMap<>();
    private final Map<String, CompletableFuture<LiveModel>> inflight = new ConcurrentHashMap<>();

    public KafkaAdminService(KafkaDataSourceProvider dataSource, AdminClientPool clientPool) {
        this.dataSource = dataSource;
        this.clientPool = clientPool;
    }

    public boolean isLive(String clusterId) {
        List<String> types = jdbc().queryForList(
            "SELECT source_type FROM kafka_cluster WHERE cluster_key = ?", String.class, clusterId);
        return !types.isEmpty() && "LIVE".equalsIgnoreCase(types.get(0));
    }

    public void invalidate(String clusterId) {
        cache.remove(clusterId);
        clientPool.invalidate(clusterId);
    }

    public Map<String, Object> snapshot(String clusterId, boolean refresh) {
        LiveModel model = model(clusterId, refresh);
        Map<String, Object> data = new LinkedHashMap<>(model.snapshot);
        data.put("topicsLoaded", model.topics.size());
        data.put("groupsLoaded", model.groups.size());
        return data;
    }

    public Map<String, Object> topics(String clusterId, String keyword, boolean onlyUnhealthy,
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

    public Map<String, Object> topic(String clusterId, String topicName) {
        LiveModel model = model(clusterId, false);
        Map<String, Object> topic = model.topicDetails.get(topicName);
        if (topic == null) {
            throw new JarbootException(404, "Topic 不存在: " + topicName);
        }
        return topic;
    }

    public Map<String, Object> groups(String clusterId, String keyword, String state, String topic,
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

    public Map<String, Object> group(String clusterId, String groupId, String topic) {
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
        long filteredLag = lag.stream().mapToLong(item -> num(item.get("lag"))).sum();
        filtered.put("lag", lag);
        filtered.put("members", members);
        filtered.put("subscriptions", subscriptions);
        filtered.put("filteredLag", filteredLag);
        return filtered;
    }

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
        Map<String, ConsumerGroupDescription> descriptions = admin.describeConsumerGroups(
            groupIds, new DescribeConsumerGroupsOptions().timeoutMs(timeout)).all()
            .get(timeout, TimeUnit.MILLISECONDS);
        for (String groupId : groupIds) {
            ConsumerGroupDescription description = descriptions.get(groupId);
            if (description == null) {
                continue;
            }
            Map<TopicPartition, OffsetAndMetadata> offsets = Collections.emptyMap();
            try {
                offsets = admin.listConsumerGroupOffsets(groupId,
                    new ListConsumerGroupOffsetsOptions().timeoutMs(timeout))
                    .partitionsToOffsetAndMetadata().get(timeout, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                log.warn("[kafka-monitor] 读取消费组 {} 位点失败: {}", groupId, rootMessage(e));
            }
            Set<String> topicNames = new LinkedHashSet<>();
            offsets.keySet().forEach(tp -> topicNames.add(tp.topic()));
            List<Map<String, Object>> members = new ArrayList<>();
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
                item.put("lag", partitionLag);
                lag.add(item);
            }

            Map<String, Object> group = new LinkedHashMap<>();
            group.put("name", groupId);
            group.put("state", description.state() == null ? "Unknown" : description.state().toString());
            group.put("members", description.members().size());
            group.put("topics", topicNames.isEmpty() ? "—" : String.join(", ", topicNames));
            group.put("lag", totalLag);
            group.put("coordinator", description.coordinator() == null ? 0 : description.coordinator().id());
            groups.add(group);

            Map<String, Object> detail = new LinkedHashMap<>();
            detail.put("name", groupId);
            detail.put("state", group.get("state"));
            detail.put("coordinator", group.get("coordinator"));
            detail.put("members", members);
            detail.put("subscriptions", new ArrayList<>(topicNames));
            detail.put("lag", lag);
            detail.put("filteredLag", totalLag);
            groupDetails.put(groupId, detail);
        }
    }

    private void persistBrokers(String clusterKey, List<Map<String, Object>> brokers) {
        try {
            jdbc().update("DELETE FROM kafka_cluster_broker WHERE cluster_key = ?", clusterKey);
            for (Map<String, Object> broker : brokers) {
                jdbc().update("INSERT INTO kafka_cluster_broker (cluster_key, broker_id, host, port, rack, "
                        + "leader_count, replica_count, status) VALUES (?,?,?,?,?,?,?,?)",
                    clusterKey, num(broker.get("id")), text(broker.get("host")), num(broker.get("port")),
                    text(broker.get("rack")), num(broker.get("leaders")), num(broker.get("replicas")), "UP");
            }
        } catch (Exception e) {
            log.warn("[kafka-monitor] 写入 Broker 摘要失败 {}: {}", clusterKey, rootMessage(e));
        }
    }

    private void updateMeta(String clusterKey, String kafkaClusterId, int controllerId, int topics,
                            long partitions, int groups, long urp, long offline, String status) {
        try {
            jdbc().update("UPDATE kafka_cluster SET kafka_cluster_id = ?, controller_id = ?, topic_total = ?, "
                    + "partition_total = ?, group_total = ?, under_replicated = ?, offline_partitions = ?, "
                    + "status = ?, updated_at = ? WHERE cluster_key = ?",
                kafkaClusterId, controllerId, topics, partitions, groups, urp, offline, status,
                System.currentTimeMillis(), clusterKey);
        } catch (Exception e) {
            log.warn("[kafka-monitor] 更新集群摘要失败 {}: {}", clusterKey, rootMessage(e));
        }
    }

    private Map<String, Object> clusterRow(String clusterId) {
        List<Map<String, Object>> rows = jdbc().queryForList(
            "SELECT * FROM kafka_cluster WHERE cluster_key = ?", clusterId);
        if (rows.isEmpty()) {
            throw new JarbootException(404, "集群不存在: " + clusterId);
        }
        return rows.get(0);
    }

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

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> list(Object value) {
        return value instanceof List ? (List<Map<String, Object>>) value : new ArrayList<>();
    }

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

    private List<Integer> ids(List<Node> nodes) {
        if (nodes == null) {
            return new ArrayList<>();
        }
        return nodes.stream().map(Node::id).collect(Collectors.toList());
    }

    private JdbcTemplate jdbc() {
        return dataSource.jdbc();
    }

    private String text(Object value) {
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

    private int intValue(Object value, int fallback) {
        if (value == null) return fallback;
        try {
            return Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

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
