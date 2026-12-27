import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Kafka Lag 页面联调数据生成器（只创建测试 Topic、生产消息并提交消费位点，不写插件 MySQL）。
 *
 * <p>用法：
 * <pre>
 * java KafkaLagTestDataGenerator.java &lt;bootstrapServers&gt; &lt;round&gt; &lt;messagesPerTopic&gt; [topicPrefix] [replicaBrokerId]
 * </pre>
 *
 * <p>示例：
 * <pre>
 * java KafkaLagTestDataGenerator.java hadoop03:9092 1 120 km-lag30-topic- 2
 * </pre>
 *
 * <p>固定生成 30 个 km-lag30-topic-* Topic 和 10 个 km-lag30-cg-* 消费者组。
 * 第 1 个 Topic 被 3 个组消费，第 2、3 个 Topic 被 2 个组消费，其余 Topic 一对一；
 * 每个组订阅 2-4 个 Topic。多轮执行会继续生产消息并推进已提交位点，用于产生趋势和消费速率。
 */
public class KafkaLagTestDataGenerator {
    private static final int GROUP_COUNT = 10;
    private static final int TOPIC_COUNT = 30;
    private static final String DEFAULT_TOPIC_PREFIX = "km-lag30-topic-";
    private static final String GROUP_PREFIX = "km-lag30-cg-";
    private static String topicPrefix = DEFAULT_TOPIC_PREFIX;
    private static int replicaBrokerId = -1;
    private static int onlyGroupIndex = -1;
    private static String groupIdOverride = "";

    public static void main(String[] args) throws Exception {
        String bootstrap = args.length > 0 && !args[0].isBlank() ? args[0] : "hadoop02:9092";
        int round = args.length > 1 ? Integer.parseInt(args[1]) : 1;
        int messagesPerTopic = args.length > 2 ? Integer.parseInt(args[2]) : 120;
        topicPrefix = args.length > 3 && !args[3].isBlank() ? args[3] : DEFAULT_TOPIC_PREFIX;
        replicaBrokerId = args.length > 4 ? Integer.parseInt(args[4]) : -1;
        onlyGroupIndex = args.length > 5 ? Integer.parseInt(args[5]) : -1;
        groupIdOverride = args.length > 6 ? args[6] : "";

        List<String> topics = topicNames();
        List<String> groups = groupNames();
        List<Set<Integer>> subscriptions = buildSubscriptions();

        Properties adminProps = baseProps(bootstrap);
        try (AdminClient admin = AdminClient.create(adminProps)) {
            createTopicsIfAbsent(admin, topics);
        }

        produceMessages(bootstrap, topics, messagesPerTopic, round);

        long totalLag = commitOffsets(bootstrap, topics, groups, subscriptions, round);

        System.out.println("RESULT bootstrap=" + bootstrap + " round=" + round
            + " topics=" + TOPIC_COUNT + " groups=" + GROUP_COUNT
            + " pairs=" + subscriptions.stream().mapToInt(Set::size).sum()
            + " totalCommittedLag=" + totalLag);
        printMatrix(topics, groups, subscriptions);
    }

    private static List<String> topicNames() {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < TOPIC_COUNT; i++) {
            names.add(String.format("%s%02d", topicPrefix, i + 1));
        }
        return names;
    }

    private static List<String> groupNames() {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < GROUP_COUNT; i++) {
            names.add(String.format("%s%02d", GROUP_PREFIX, i + 1));
        }
        return names;
    }

    /**
     * 构造固定且均衡的订阅矩阵：
     * 组订阅数为 2-4；Topic 维度包含 3 组、2 组和一对一。
     */
    private static List<Set<Integer>> buildSubscriptions() {
        int[] groupCapacity = {4, 4, 4, 4, 4, 3, 3, 3, 3, 2};
        int[] topicDegree = new int[TOPIC_COUNT];
        Arrays.fill(topicDegree, 1);
        topicDegree[0] = 3;
        topicDegree[1] = 2;
        topicDegree[2] = 2;

        int capacitySum = Arrays.stream(groupCapacity).sum();
        int degreeSum = Arrays.stream(topicDegree).sum();
        if (capacitySum != degreeSum) {
            throw new IllegalStateException("订阅矩阵容量不一致: " + capacitySum + " != " + degreeSum);
        }

        List<Set<Integer>> result = new ArrayList<>();
        for (int g = 0; g < GROUP_COUNT; g++) {
            result.add(new LinkedHashSet<>());
        }
        int[] remaining = groupCapacity.clone();

        for (int t = 0; t < TOPIC_COUNT; t++) {
            List<Integer> candidates = new ArrayList<>();
            for (int g = 0; g < GROUP_COUNT; g++) {
                if (remaining[g] > 0 && !result.get(g).contains(t)) {
                    candidates.add(g);
                }
            }
            candidates.sort((a, b) -> {
                int byCapacity = Integer.compare(remaining[b], remaining[a]);
                return byCapacity != 0 ? byCapacity : Integer.compare(a, b);
            });
            if (candidates.size() < topicDegree[t]) {
                throw new IllegalStateException("Topic " + t + " 无法分配足够消费者组");
            }
            for (int i = 0; i < topicDegree[t]; i++) {
                int g = candidates.get(i);
                result.get(g).add(t);
                remaining[g]--;
            }
        }

        for (int g = 0; g < GROUP_COUNT; g++) {
            int size = result.get(g).size();
            if (size < 2 || size > 4) {
                throw new IllegalStateException("组 " + g + " 订阅数超出 2-4: " + size);
            }
        }
        return result;
    }

    private static void createTopicsIfAbsent(AdminClient admin, List<String> topics)
            throws InterruptedException, ExecutionException, TimeoutException {
        Set<String> existing = admin.listTopics().names().get(20, TimeUnit.SECONDS);
        List<NewTopic> toCreate = new ArrayList<>();
        for (int i = 0; i < topics.size(); i++) {
            if (!existing.contains(topics.get(i))) {
                int partitions = i < 5 ? 2 : 1;
                if (replicaBrokerId >= 0) {
                    Map<Integer, List<Integer>> assignment = new HashMap<>();
                    for (int p = 0; p < partitions; p++) {
                        assignment.put(p, Collections.singletonList(replicaBrokerId));
                    }
                    toCreate.add(new NewTopic(topics.get(i), assignment));
                } else {
                    toCreate.add(new NewTopic(topics.get(i), partitions, (short) 1));
                }
            }
        }
        if (toCreate.isEmpty()) {
            System.out.println("TOPICS all exist, skip create");
            return;
        }
        admin.createTopics(toCreate).all().get(30, TimeUnit.SECONDS);
        System.out.println("TOPICS created=" + toCreate.size());
    }

    private static void produceMessages(String bootstrap, List<String> topics, int messagesPerTopic, int round)
            throws Exception {
        Properties props = baseProps(bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int t = 0; t < topics.size(); t++) {
                String topic = topics.get(t);
                int partitions = t < 5 ? 2 : 1;
                for (int i = 0; i < messagesPerTopic; i++) {
                    int partition = (i + round) % partitions;
                    String key = "r" + round + "-k" + i;
                    String value = "{\"round\":" + round + ",\"seq\":" + i + ",\"ts\":" + System.currentTimeMillis() + "}";
                    producer.send(new ProducerRecord<>(topic, partition, key, value)).get();
                }
            }
            producer.flush();
        }
        System.out.println("PRODUCED round=" + round + " messagesPerTopic=" + messagesPerTopic);
    }

    private static long commitOffsets(String bootstrap, List<String> topics, List<String> groups,
                                      List<Set<Integer>> subscriptions, int round) {
        long totalLag = 0;
        List<String> failedGroups = new ArrayList<>();
        Properties props = baseProps(bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "30000");

        for (int g = 0; g < groups.size(); g++) {
            if (onlyGroupIndex >= 0 && g != onlyGroupIndex - 1) {
                continue;
            }
            String groupId = !groupIdOverride.isBlank() ? groupIdOverride : groups.get(g);
            try {
            Properties consumerProps = new Properties();
            consumerProps.putAll(props);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
                List<TopicPartition> partitions = new ArrayList<>();
                for (Integer topicIndex : subscriptions.get(g)) {
                    String topic = topics.get(topicIndex);
                    consumer.partitionsFor(topic, Duration.ofSeconds(15))
                        .forEach(info -> partitions.add(new TopicPartition(topic, info.partition())));
                }
                consumer.assign(partitions);

                Map<TopicPartition, Long> beginning = consumer.beginningOffsets(partitions, Duration.ofSeconds(20));
                Map<TopicPartition, Long> end = consumer.endOffsets(partitions, Duration.ofSeconds(20));
                Map<TopicPartition, OffsetAndMetadata> current;
                try {
                    current = consumer.committed(new LinkedHashSet<>(partitions), Duration.ofSeconds(10));
                } catch (Exception readError) {
                    current = Collections.emptyMap();
                    System.out.println("COMMITTED_READ_WARN " + groupId + " " + rootMessage(readError));
                }
                Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>();

                long groupLag = 0;
                for (TopicPartition tp : partitions) {
                    long begin = beginning.getOrDefault(tp, 0L);
                    long logEnd = end.getOrDefault(tp, begin);
                    long range = Math.max(0L, logEnd - begin);
                    double ratio = targetRatio(round, g, tp.topic(), tp.partition());
                    long target = begin + (long) Math.floor(range * ratio);

                    OffsetAndMetadata committed = current.get(tp);
                    if (committed != null) {
                        target = Math.max(target, committed.offset());
                    }
                    // 始终保留未消费尾部，确保页面有正 Lag。
                    if (logEnd > 1) {
                        target = Math.min(target, logEnd - 1);
                    }
                    target = Math.max(begin, target);
                    next.put(tp, new OffsetAndMetadata(target));
                    groupLag += Math.max(0L, logEnd - target);
                }
                Exception commitError = null;
                for (int attempt = 1; attempt <= 2; attempt++) {
                    try {
                        consumer.commitSync(next, Duration.ofSeconds(20));
                        commitError = null;
                        break;
                    } catch (Exception e) {
                        commitError = e;
                        System.out.println("COMMIT_RETRY " + groupId + " attempt=" + attempt
                            + " error=" + rootMessage(e));
                        Thread.sleep(1000L);
                    }
                }
                if (commitError != null) {
                    throw commitError;
                }
                totalLag += groupLag;
                System.out.println("COMMITTED " + groupId + " partitions=" + partitions.size()
                    + " lag=" + groupLag);
            }
            } catch (Exception e) {
                failedGroups.add(groupId);
                System.out.println("GROUP_FAIL " + groupId + " " + rootMessage(e));
            }
        }
        System.out.println("FAILED_GROUPS=" + failedGroups.size() + " " + String.join(",", failedGroups));
        return totalLag;
    }

    private static String rootMessage(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        String message = current.getMessage();
        return message == null ? current.getClass().getSimpleName() : message;
    }

    private static double targetRatio(int round, int group, String topic, int partition) {
        int topicHash = Math.abs(topic.hashCode());
        double base = 0.42 + 0.10 * Math.max(1, round);
        double jitter = (((group * 7L + topicHash + partition * 3L) % 11L) - 5L) / 100.0;
        return Math.max(0.25, Math.min(0.86, base + jitter));
    }

    private static Properties baseProps(String bootstrap) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "30000");
        props.put(AdminClientConfig.CLIENT_ID_CONFIG, "kafka-lag30-generator");
        return props;
    }

    private static void printMatrix(List<String> topics, List<String> groups, List<Set<Integer>> subscriptions) {
        for (int g = 0; g < groups.size(); g++) {
            List<String> names = new ArrayList<>();
            for (Integer t : new TreeSet<>(subscriptions.get(g))) {
                names.add(topics.get(t));
            }
            System.out.println("MATRIX " + groups.get(g) + " (" + names.size() + ") = " + String.join(",", names));
        }
        for (int t = 0; t < topics.size(); t++) {
            List<String> owners = new ArrayList<>();
            for (int g = 0; g < groups.size(); g++) {
                if (subscriptions.get(g).contains(t)) {
                    owners.add(groups.get(g));
                }
            }
            if (owners.size() > 1) {
                System.out.println("SHARED " + topics.get(t) + " (" + owners.size() + ") = " + String.join(",", owners));
            }
        }
    }
}
