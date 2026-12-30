package io.github.majianzheng.jarboot.plugin.kafka.dao;

import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * Kafka 集群、Topic、消费者组和消费 Lag 的统一数据访问层。
 */
@Repository
public class KafkaAdminDao {
    private final KafkaDataSourceProvider dataSource;

   /** 创建 {@link KafkaAdminDao} 实例。 */
    public KafkaAdminDao(KafkaDataSourceProvider dataSource) {
        this.dataSource = dataSource;
    }

    /** 查找列表Rows。 */
    public List<Map<String, Object>> findListRows() {
            return jdbc().queryForList(
                "SELECT cluster_key, name, env, status, bootstrap_servers, source_type FROM kafka_cluster "
                    + "ORDER BY sort_no, cluster_key");
        }

    /** 查找AllRows。 */
    public List<Map<String, Object>> findAllRows() {
            return jdbc().queryForList("SELECT * FROM kafka_cluster ORDER BY sort_no, cluster_key");
        }

    /** 查找实时RowsForLag。 */
    public List<Map<String, Object>> findLiveRowsForLag() {
            return jdbc().queryForList(
                "SELECT * FROM kafka_cluster WHERE source_type = 'LIVE' ORDER BY sort_no, cluster_key");
        }

    /** 查找实时可选项。 */
    public List<Map<String, Object>> findLiveOptions() {
            return jdbc().queryForList(
                "SELECT cluster_key, name FROM kafka_cluster WHERE source_type = 'LIVE' ORDER BY sort_no");
        }

    /** 查找ById。 */
    public Map<String, Object> findById(String clusterKey) {
            List<Map<String, Object>> rows = jdbc().queryForList(
                "SELECT * FROM kafka_cluster WHERE cluster_key = ?", clusterKey);
            return rows.isEmpty() ? null : rows.get(0);
        }

    /** 计数By密钥。 */
    public Integer countByKey(String clusterKey) {
            return jdbc().queryForObject(
                "SELECT COUNT(*) FROM kafka_cluster WHERE cluster_key = ?", Integer.class, clusterKey);
        }

    /** 查找采集源Type。 */
    public String findSourceType(String clusterKey) {
            List<String> types = jdbc().queryForList(
                "SELECT source_type FROM kafka_cluster WHERE cluster_key = ?", String.class, clusterKey);
            return types.isEmpty() ? null : types.get(0);
        }

    /** nextSortNo。 */
    public Integer nextSortNo() {
            return jdbc().queryForObject(
                "SELECT COALESCE(MAX(sort_no), 0) + 1 FROM kafka_cluster", Integer.class);
        }

    /** 计数All。 */
    public Long countAll() {
            return jdbc().queryForObject("SELECT COUNT(*) FROM kafka_cluster", Long.class);
        }

    /** 写入集群。 */
    public void insertCluster(List<Object> args) {
            jdbc().update(
                "INSERT INTO kafka_cluster (cluster_key, name, env, status, bootstrap_servers, kafka_version, "
                    + "kafka_cluster_id, controller_id, security_protocol, security_detail, security_username, "
                    + "security_password, truststore_path, truststore_password, request_timeout_ms, default_rf, "
                    + "topic_total, partition_total, group_total, under_replicated, offline_partitions, disk_percent, "
                    + "sort_no, created_at, updated_at, source_type) "
                    + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                args.toArray());
        }

    /**
         * 按服务层已经校验过的数据库列名动态更新。列名不来自请求原文，值仍全部使用占位参数。
         */
        public void updateCluster(String clusterKey, List<String> columns, List<Object> values) {
            if (columns.isEmpty()) {
                return;
            }
            StringBuilder sql = new StringBuilder("UPDATE kafka_cluster SET ");
            for (int i = 0; i < columns.size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                sql.append(columns.get(i)).append(" = ?");
            }
            sql.append(" WHERE cluster_key = ?");
            values.add(clusterKey);
            jdbc().update(sql.toString(), values.toArray());
        }

    /** 删除Broker 列表。 */
    public void deleteBrokers(String clusterKey) {
            jdbc().update("DELETE FROM kafka_cluster_broker WHERE cluster_key = ?", clusterKey);
        }

    /** 删除TopicConfigs。 */
    public void deleteTopicConfigs(String clusterKey) {
            jdbc().update("DELETE FROM kafka_topic_config WHERE cluster_key = ?", clusterKey);
        }

    /** 删除Topic分区列表。 */
    public void deleteTopicPartitions(String clusterKey) {
            jdbc().update("DELETE FROM kafka_topic_partition WHERE cluster_key = ?", clusterKey);
        }

    /** 删除消费者组Assignments。 */
    public void deleteGroupAssignments(String clusterKey) {
            jdbc().update("DELETE FROM kafka_group_assignment WHERE cluster_key = ?", clusterKey);
        }

    /** 删除消费者组Members。 */
    public void deleteGroupMembers(String clusterKey) {
            jdbc().update("DELETE FROM kafka_group_member WHERE cluster_key = ?", clusterKey);
        }

    /** 删除消费者组Subscriptions。 */
    public void deleteGroupSubscriptions(String clusterKey) {
            jdbc().update("DELETE FROM kafka_group_subscription WHERE cluster_key = ?", clusterKey);
        }

    /** 删除分区Lag。 */
    public void deletePartitionLag(String clusterKey) {
            jdbc().update("DELETE FROM kafka_partition_lag WHERE cluster_id = ?", clusterKey);
        }

    /** 删除TopicMetas。 */
    public void deleteTopicMetas(String clusterKey) {
            jdbc().update("DELETE FROM kafka_topic_meta WHERE cluster_key = ?", clusterKey);
        }

    /** 删除消费者消费者组列表。 */
    public void deleteConsumerGroups(String clusterKey) {
            jdbc().update("DELETE FROM kafka_consumer_group WHERE cluster_key = ?", clusterKey);
        }

    /** 删除集群。 */
    public void deleteCluster(String clusterKey) {
            jdbc().update("DELETE FROM kafka_cluster WHERE cluster_key = ?", clusterKey);
        }

    /** 查找Broker 列表。 */
    public List<Map<String, Object>> findBrokers(String clusterKey) {
            return jdbc().queryForList(
                "SELECT * FROM kafka_cluster_broker WHERE cluster_key = ? ORDER BY broker_id", clusterKey);
        }

    /** insertBroker 方法。 */
    public void insertBroker(String clusterKey, long brokerId, String host, long port, String rack,
                                long leaders, long replicas) {
            jdbc().update("INSERT INTO kafka_cluster_broker (cluster_key, broker_id, host, port, rack, "
                    + "leader_count, replica_count, status) VALUES (?,?,?,?,?,?,?,?)",
                clusterKey, brokerId, host, port, rack, leaders, replicas, "UP");
        }

    /** updateSnapshotMeta 方法。 */
    public void updateSnapshotMeta(String clusterKey, String kafkaClusterId, int controllerId, int topics,
                                       long partitions, int groups, long underReplicated, long offlinePartitions,
                                       String status, long updatedAt) {
            jdbc().update("UPDATE kafka_cluster SET kafka_cluster_id = ?, controller_id = ?, topic_total = ?, "
                    + "partition_total = ?, group_total = ?, under_replicated = ?, offline_partitions = ?, "
                    + "status = ?, updated_at = ? WHERE cluster_key = ?",
                kafkaClusterId, controllerId, topics, partitions, groups, underReplicated, offlinePartitions,
                status, updatedAt, clusterKey);
        }

    /** jdbc。 */
    private org.springframework.jdbc.core.JdbcTemplate jdbc() {
            return dataSource.jdbc();
        }

    /** 计数Topic元数据。 */
    public Long countTopicMeta(String clusterId, String keyword, boolean onlyUnhealthy, boolean includeInternal) {
            StringBuilder where = new StringBuilder(" WHERE cluster_key = ?");
            List<Object> args = new ArrayList<>();
            args.add(clusterId);
            appendTopicFilters(where, args, keyword, onlyUnhealthy, includeInternal);
            return jdbc().queryForObject("SELECT COUNT(*) FROM kafka_topic_meta" + where, Long.class, args.toArray());
        }

    /** findTopicPage 方法。 */
    public List<Map<String, Object>> findTopicPage(String clusterId, String keyword, boolean onlyUnhealthy,
                                                       boolean includeInternal, int limit, long offset) {
            StringBuilder where = new StringBuilder(" WHERE cluster_key = ?");
            List<Object> args = new ArrayList<>();
            args.add(clusterId);
            appendTopicFilters(where, args, keyword, onlyUnhealthy, includeInternal);
            args.add(limit);
            args.add(offset);
            return jdbc().queryForList(
                "SELECT * FROM kafka_topic_meta" + where + " ORDER BY sort_no, topic_name LIMIT ? OFFSET ?",
                args.toArray());
        }

    /** 查找Topic元数据。 */
    public Map<String, Object> findTopicMeta(String clusterId, String topicName) {
            List<Map<String, Object>> rows = jdbc().queryForList(
                "SELECT * FROM kafka_topic_meta WHERE cluster_key = ? AND topic_name = ?", clusterId, topicName);
            return rows.isEmpty() ? null : rows.get(0);
        }

    /** 查找TopicConfigs。 */
    public List<Map<String, Object>> findTopicConfigs(String clusterId, String topicName) {
            return jdbc().queryForList(
                "SELECT config_key, config_value, config_source FROM kafka_topic_config "
                    + "WHERE cluster_key = ? AND topic_name = ? ORDER BY config_key", clusterId, topicName);
        }

    /** 查找Topic分区列表。 */
    public List<Map<String, Object>> findTopicPartitions(String clusterId, String topicName) {
            return jdbc().queryForList(
                "SELECT * FROM kafka_topic_partition WHERE cluster_key = ? AND topic_name = ? ORDER BY partition_no",
                clusterId, topicName);
        }

    /** 查找AllTopicMetas。 */
    public List<Map<String, Object>> findAllTopicMetas(String clusterId) {
            return jdbc().queryForList(
                "SELECT * FROM kafka_topic_meta WHERE cluster_key = ? ORDER BY sort_no, topic_name", clusterId);
        }

    /** 计数消费者组列表。 */
    public Long countGroups(String clusterId, String keyword, String state, String topic) {
            QueryWhere where = buildGroupWhere(clusterId, keyword, state, topic);
            return jdbc().queryForObject(
                "SELECT COUNT(*) FROM kafka_consumer_group g" + where.sql, Long.class, where.args.toArray());
        }

    /** findGroupPage 方法。 */
    public List<Map<String, Object>> findGroupPage(String clusterId, String keyword, String state,
                                                       String topic, int limit, long offset) {
            QueryWhere where = buildGroupWhere(clusterId, keyword, state, topic);
            where.args.add(limit);
            where.args.add(offset);
            return jdbc().queryForList(
                "SELECT g.* FROM kafka_consumer_group g" + where.sql
                    + " ORDER BY g.sort_no, g.group_id LIMIT ? OFFSET ?",
                where.args.toArray());
        }

    /** 查找消费者组。 */
    public Map<String, Object> findGroup(String clusterId, String groupId) {
            List<Map<String, Object>> rows = jdbc().queryForList(
                "SELECT * FROM kafka_consumer_group WHERE cluster_key = ? AND group_id = ?", clusterId, groupId);
            return rows.isEmpty() ? null : rows.get(0);
        }

    /** 查找消费者组MemberRows。 */
    public List<Map<String, Object>> findGroupMemberRows(String clusterId, String groupId, String topic) {
            List<Object> args = new ArrayList<>();
            args.add(clusterId);
            args.add(groupId);
            StringBuilder sql = new StringBuilder("SELECT m.member_id, m.client_id, m.host, a.topic_name, a.partition_no "
                + "FROM kafka_group_member m LEFT JOIN kafka_group_assignment a "
                + "ON a.cluster_key = m.cluster_key AND a.group_id = m.group_id AND a.member_id = m.member_id "
                + "WHERE m.cluster_key = ? AND m.group_id = ?");
            if (topic != null && !topic.isBlank()) {
                sql.append(" AND a.topic_name = ?");
                args.add(topic.trim());
            }
            sql.append(" ORDER BY m.member_id, a.topic_name, a.partition_no");
            return jdbc().queryForList(sql.toString(), args.toArray());
        }

    /** 查找Subscriptions。 */
    public List<String> findSubscriptions(String clusterId, String groupId) {
            return jdbc().queryForList(
                "SELECT topic_name FROM kafka_group_subscription WHERE cluster_key = ? AND group_id = ? ORDER BY topic_name",
                String.class, clusterId, groupId);
        }

    /** 查找Latest消费者组Lag。 */
    public List<Map<String, Object>> findLatestGroupLag(String clusterId, String groupId, String topic) {
            StringBuilder sql = new StringBuilder("SELECT l.topic, l.partition_no, l.committed_offset, "
                + "l.log_end_offset, l.log_offset FROM kafka_partition_lag l "
                + "JOIN (SELECT topic, partition_no, MAX(collect_time) mt "
                + "FROM kafka_partition_lag WHERE cluster_id = ? AND group_id = ? GROUP BY topic, partition_no) x "
                + "ON l.topic = x.topic AND l.partition_no = x.partition_no AND l.collect_time = x.mt "
                + "WHERE l.cluster_id = ? AND l.group_id = ?");
            List<Object> args = new ArrayList<>(Arrays.asList(clusterId, groupId, clusterId, groupId));
            if (topic != null && !topic.isBlank()) {
                sql.append(" AND l.topic = ?");
                args.add(topic.trim());
            }
            sql.append(" ORDER BY l.topic, l.partition_no");
            return jdbc().queryForList(sql.toString(), args.toArray());
        }

    /** 查找All消费者组列表。 */
    public List<Map<String, Object>> findAllGroups(String clusterId) {
            return jdbc().queryForList(
                "SELECT * FROM kafka_consumer_group WHERE cluster_key = ? ORDER BY sort_no, group_id", clusterId);
        }

    /** 查找Main消费者组。 */
    public String findMainGroup(String clusterId, String topic) {
            List<String> groups = jdbc().queryForList(
                "SELECT g.group_id FROM kafka_consumer_group g JOIN kafka_group_subscription s "
                    + "ON s.cluster_key = g.cluster_key AND s.group_id = g.group_id "
                    + "WHERE g.cluster_key = ? AND s.topic_name = ? "
                    + "ORDER BY g.member_count DESC, g.group_id LIMIT 1",
                String.class, clusterId, topic);
            return groups.isEmpty() ? "" : groups.get(0);
        }

    /** 查找Latest采集Time。 */
    public Long findLatestCollectTime(String clusterId) {
            return jdbc().queryForObject(
                "SELECT MAX(collect_time) FROM kafka_partition_lag WHERE cluster_id = ?", Long.class, clusterId);
        }

    /** 查找LatestPairs。 */
    public List<Map<String, Object>> findLatestPairs(String clusterId, long collectTime) {
            return jdbc().queryForList(
                "SELECT DISTINCT topic, group_id FROM kafka_partition_lag "
                    + "WHERE cluster_id = ? AND collect_time = ? ORDER BY topic, group_id",
                clusterId, collectTime);
        }

    /** findLatestSummary 方法。 */
    public Map<String, Object> findLatestSummary(String clusterId, long collectTime,
                                                     String topic, String group) {
            QueryWhere where = buildLatestWhere(clusterId, collectTime, topic, group);
            return jdbc().queryForMap(
                "SELECT COUNT(DISTINCT topic) AS topic_count, "
                    + "COUNT(DISTINCT group_id) AS group_count, "
                    + "COALESCE(SUM(log_offset), 0) AS total_lag, "
                    + "COALESCE(MAX(log_offset), 0) AS max_lag "
                    + "FROM kafka_partition_lag" + where.sql,
                where.args.toArray());
        }

    /** findMaxLagRow 方法。 */
    public Map<String, Object> findMaxLagRow(String clusterId, long collectTime,
                                                 String topic, String group) {
            QueryWhere where = buildLatestWhere(clusterId, collectTime, topic, group);
            List<Map<String, Object>> rows = jdbc().queryForList(
                "SELECT topic, group_id, partition_no FROM kafka_partition_lag" + where.sql
                    + " ORDER BY log_offset DESC, topic, group_id, partition_no LIMIT 1",
                where.args.toArray());
            return rows.isEmpty() ? null : rows.get(0);
        }

    /** findLatestLagPage 方法。 */
    public List<Map<String, Object>> findLatestLagPage(String clusterId, long collectTime,
                                                           String topic, String group, int limit) {
            QueryWhere where = buildLatestWhere(clusterId, collectTime, topic, group);
            where.args.add(limit);
            return jdbc().queryForList(
                "SELECT * FROM kafka_partition_lag" + where.sql
                    + " ORDER BY topic, group_id, partition_no LIMIT ?",
                where.args.toArray());
        }

    /** 查找Latest分区列表。 */
    public List<Map<String, Object>> findLatestPartitions(String clusterId, String groupId, String topic) {
            return jdbc().queryForList(
                "SELECT l.* FROM kafka_partition_lag l JOIN (SELECT partition_no, MAX(collect_time) mt "
                    + "FROM kafka_partition_lag WHERE cluster_id = ? AND group_id = ? AND topic = ? "
                    + "GROUP BY partition_no) x "
                    + "ON l.partition_no = x.partition_no AND l.collect_time = x.mt "
                    + "WHERE l.cluster_id = ? AND l.group_id = ? AND l.topic = ? ORDER BY l.partition_no",
                clusterId, groupId, topic, clusterId, groupId, topic);
        }

    /** findTrendRows 方法。 */
    public List<Map<String, Object>> findTrendRows(String clusterId, String groupId, String topic,
                                                       long from, long to, List<Integer> partitions) {
            List<Object> args = new ArrayList<>(Arrays.asList(clusterId, groupId, topic, from, to));
            StringBuilder sql = new StringBuilder("SELECT partition_no, collect_time, log_offset FROM kafka_partition_lag "
                + "WHERE cluster_id = ? AND group_id = ? AND topic = ? AND collect_time >= ? AND collect_time < ?");
            if (partitions != null && !partitions.isEmpty()) {
                sql.append(" AND partition_no IN (");
                sql.append(partitions.stream().map(item -> "?").collect(Collectors.joining(",")));
                sql.append(")");
                args.addAll(partitions);
            }
            sql.append(" ORDER BY partition_no, collect_time");
            return jdbc().queryForList(sql.toString(), args.toArray());
        }

    /** 查找Top分区列表。 */
    public List<Integer> findTopPartitions(String clusterId, String groupId, String topic, int topN) {
            int limit = Math.max(1, topN);
            return jdbc().queryForList(
                "SELECT l.partition_no FROM kafka_partition_lag l JOIN (SELECT partition_no, MAX(collect_time) mt "
                    + "FROM kafka_partition_lag WHERE cluster_id = ? AND group_id = ? AND topic = ? "
                    + "GROUP BY partition_no) x "
                    + "ON l.partition_no = x.partition_no AND l.collect_time = x.mt "
                    + "WHERE l.cluster_id = ? AND l.group_id = ? AND l.topic = ? ORDER BY l.log_offset DESC LIMIT " + limit,
                Integer.class, clusterId, groupId, topic, clusterId, groupId, topic);
        }

    /** 查找LatestLag消费者组ForTopic。 */
    public List<String> findLatestLagGroupForTopic(String clusterId, String topic) {
            return jdbc().queryForList(
                "SELECT group_id FROM kafka_partition_lag WHERE cluster_id = ? AND topic = ? AND collect_time = "
                    + "(SELECT MAX(collect_time) FROM kafka_partition_lag WHERE cluster_id = ? AND topic = ?) "
                    + "GROUP BY group_id ORDER BY SUM(log_offset) DESC, group_id LIMIT 1",
                String.class, clusterId, topic, clusterId, topic);
        }

    /** findPreviousCommitted 方法。 */
    public Map<String, Object> findPreviousCommitted(String clusterId, String groupId, String topic,
                                                         int partition, long collectTime) {
            List<Map<String, Object>> rows = jdbc().queryForList(
                "SELECT collect_time, committed_offset FROM kafka_partition_lag "
                    + "WHERE cluster_id = ? AND group_id = ? AND topic = ? AND partition_no = ? "
                    + "AND collect_time < ? ORDER BY collect_time DESC LIMIT 1",
                clusterId, groupId, topic, partition, collectTime);
            return rows.isEmpty() ? null : rows.get(0);
        }

    /** 查找LagTimeRange。 */
    public Map<String, Object> findLagTimeRange() {
            return jdbc().queryForMap(
                "SELECT MIN(collect_time) min_time, MAX(collect_time) max_time FROM kafka_partition_lag");
        }

    /** 计数AllLag。 */
    public Long countAllLag() {
            return jdbc().queryForObject("SELECT COUNT(*) FROM kafka_partition_lag", Long.class);
        }

    /** 计数Lag小时。 */
    public Long countLagHour() {
            return jdbc().queryForObject("SELECT COUNT(*) FROM kafka_partition_lag_hour", Long.class);
        }

    /** 计数Latest分区列表Global。 */
    public Long countLatestPartitionsGlobal() {
            return jdbc().queryForObject(
                "SELECT COUNT(*) FROM kafka_partition_lag WHERE collect_time = "
                    + "(SELECT MAX(collect_time) FROM kafka_partition_lag)", Long.class);
        }

    /** appendTopicFilters 方法。 */
    private void appendTopicFilters(StringBuilder where, List<Object> args, String keyword,
                                        boolean onlyUnhealthy, boolean includeInternal) {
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
        }

    /** 构建消费者组Where。 */
    private QueryWhere buildGroupWhere(String clusterId, String keyword, String state, String topic) {
            QueryWhere where = new QueryWhere();
            where.sql = new StringBuilder(" WHERE g.cluster_key = ?");
            where.args.add(clusterId);
            if (keyword != null && !keyword.isBlank()) {
                where.sql.append(" AND g.group_id LIKE ?");
                where.args.add("%" + keyword.trim() + "%");
            }
            if (state != null && !state.isBlank()) {
                where.sql.append(" AND g.state = ?");
                where.args.add(state.trim());
            }
            if (topic != null && !topic.isBlank()) {
                where.sql.append(" AND EXISTS (SELECT 1 FROM kafka_group_subscription s "
                    + "WHERE s.cluster_key = g.cluster_key AND s.group_id = g.group_id AND s.topic_name = ?)");
                where.args.add(topic.trim());
            }
            return where;
        }

    /** 构建LatestWhere。 */
    private QueryWhere buildLatestWhere(String clusterId, long collectTime, String topic, String group) {
            QueryWhere where = new QueryWhere();
            where.sql = new StringBuilder(" WHERE cluster_id = ? AND collect_time = ?");
            where.args.add(clusterId);
            where.args.add(collectTime);
            if (topic != null && !topic.isEmpty()) {
                where.sql.append(" AND topic = ?");
                where.args.add(topic);
            }
            if (group != null && !group.isEmpty()) {
                where.sql.append(" AND group_id = ?");
                where.args.add(group);
            }
            return where;
        }

    private static class QueryWhere {
            private StringBuilder sql;
            private final List<Object> args = new ArrayList<>();
        }
}
