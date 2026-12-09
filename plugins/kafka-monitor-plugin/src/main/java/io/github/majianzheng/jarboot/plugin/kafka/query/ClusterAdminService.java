package io.github.majianzheng.jarboot.plugin.kafka.query;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.common.utils.AesUtils;
import io.github.majianzheng.jarboot.plugin.kafka.admin.KafkaAdminService;
import io.github.majianzheng.jarboot.plugin.kafka.store.KafkaDataSourceProvider;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 集群本地配置 CRUD。只改插件 MySQL 中的连接配置，不对 Kafka 执行任何写操作。
 */
@Service
public class ClusterAdminService {
    private static final String AES_PREFIX = "AES:";

    private final KafkaDataSourceProvider dataSource;
    private final KafkaAdminService kafkaAdminService;

    public ClusterAdminService(KafkaDataSourceProvider dataSource, KafkaAdminService kafkaAdminService) {
        this.dataSource = dataSource;
        this.kafkaAdminService = kafkaAdminService;
    }

    public List<Map<String, Object>> list() {
        return dataSource.jdbc().queryForList(
            "SELECT cluster_key, name, env, status, bootstrap_servers, source_type FROM kafka_cluster "
                + "ORDER BY sort_no, cluster_key")
            .stream().map(row -> {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("key", row.get("cluster_key"));
                item.put("name", row.get("name"));
                item.put("env", row.get("env"));
                item.put("status", row.get("status"));
                item.put("bootstrap", row.get("bootstrap_servers"));
                item.put("sourceType", row.get("source_type"));
                item.put("live", "LIVE".equalsIgnoreCase(String.valueOf(row.get("source_type"))));
                return item;
            }).collect(java.util.stream.Collectors.toList());
    }

    public Map<String, Object> create(Map<String, Object> body) {
        String key = text(body, "key", text(body, "clusterKey", null));
        String name = text(body, "name", key);
        String bootstrap = text(body, "bootstrap", null);
        if (key == null || key.isBlank()) throw new JarbootException(400, "集群标识不能为空");
        if (bootstrap == null || bootstrap.isBlank()) throw new JarbootException(400, "bootstrap 不能为空");
        validateBootstrap(bootstrap);
        Integer exists = dataSource.jdbc().queryForObject(
            "SELECT COUNT(*) FROM kafka_cluster WHERE cluster_key = ?", Integer.class, key);
        if (exists != null && exists > 0) throw new JarbootException(409, "集群标识已存在: " + key);
        long now = System.currentTimeMillis();
        String security = text(body, "security", text(body, "securityProtocol", "PLAINTEXT"));
        String protocol = text(body, "securityProtocol", protocolOf(security));
        dataSource.jdbc().update(
            "INSERT INTO kafka_cluster (cluster_key, name, env, status, bootstrap_servers, kafka_version, "
                + "kafka_cluster_id, controller_id, security_protocol, security_detail, security_username, "
                + "security_password, truststore_path, truststore_password, request_timeout_ms, default_rf, "
                + "topic_total, partition_total, group_total, under_replicated, offline_partitions, disk_percent, "
                + "sort_no, created_at, updated_at, source_type) "
                + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            key, name, text(body, "env", "生产"), "健康", bootstrap, text(body, "version", null),
            text(body, "clusterId", null), intValue(body, "controller", 0), protocol, security,
            text(body, "username", null), encrypt(text(body, "password", null)),
            text(body, "truststore", null), encrypt(text(body, "truststorePassword", null)),
            intValue(body, "timeoutMs", 12000), intValue(body, "rf", 3), 0, 0, 0, 0, 0, 0,
            nextSort(), now, now, "LIVE");
        kafkaAdminService.invalidate(key);
        return detail(key);
    }

    public Map<String, Object> update(String key, Map<String, Object> body) {
        Integer exists = dataSource.jdbc().queryForObject(
            "SELECT COUNT(*) FROM kafka_cluster WHERE cluster_key = ?", Integer.class, key);
        if (exists == null || exists == 0) throw new JarbootException(404, "集群不存在: " + key);
        if (body.containsKey("bootstrap")) {
            validateBootstrap(text(body, "bootstrap", null));
        }
        List<String> sets = new ArrayList<>();
        List<Object> args = new ArrayList<>();
        set(sets, args, body, "name", "name");
        set(sets, args, body, "bootstrap", "bootstrap_servers");
        set(sets, args, body, "env", "env");
        set(sets, args, body, "status", "status");
        set(sets, args, body, "security", "security_detail");
        set(sets, args, body, "securityProtocol", "security_protocol");
        set(sets, args, body, "username", "security_username");
        set(sets, args, body, "truststore", "truststore_path");
        set(sets, args, body, "timeoutMs", "request_timeout_ms");
        setSecret(sets, args, body, "password", "security_password");
        setSecret(sets, args, body, "truststorePassword", "truststore_password");
        sets.add("source_type = ?");
        args.add("LIVE");
        if (!sets.isEmpty()) {
            sets.add("updated_at = ?");
            args.add(System.currentTimeMillis());
            args.add(key);
            dataSource.jdbc().update("UPDATE kafka_cluster SET " + String.join(", ", sets)
                + " WHERE cluster_key = ?", args.toArray());
        }
        kafkaAdminService.invalidate(key);
        return detail(key);
    }

    public void delete(String key) {
        kafkaAdminService.invalidate(key);
        dataSource.jdbc().update("DELETE FROM kafka_cluster_broker WHERE cluster_key = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_topic_config WHERE cluster_key = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_topic_partition WHERE cluster_key = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_group_assignment WHERE cluster_key = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_group_member WHERE cluster_key = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_group_subscription WHERE cluster_key = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_partition_lag WHERE cluster_id = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_topic_meta WHERE cluster_key = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_consumer_group WHERE cluster_key = ?", key);
        dataSource.jdbc().update("DELETE FROM kafka_cluster WHERE cluster_key = ?", key);
    }

    private Map<String, Object> detail(String key) {
        List<Map<String, Object>> rows = dataSource.jdbc().queryForList(
            "SELECT * FROM kafka_cluster WHERE cluster_key = ?", key);
        if (rows.isEmpty()) throw new JarbootException(404, "集群不存在: " + key);
        Map<String, Object> row = rows.get(0);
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

    private void set(List<String> sets, List<Object> args, Map<String, Object> body, String key, String column) {
        if (body.containsKey(key)) {
            sets.add(column + " = ?");
            args.add(text(body, key, null));
        }
    }

    private void setSecret(List<String> sets, List<Object> args, Map<String, Object> body,
                           String key, String column) {
        if (!body.containsKey(key)) {
            return;
        }
        String value = text(body, key, null);
        if (value == null || value.isBlank() || "******".equals(value)) {
            return;
        }
        sets.add(column + " = ?");
        args.add(encrypt(value));
    }

    private String encrypt(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        if (value.startsWith(AES_PREFIX)) {
            return value;
        }
        try {
            return AES_PREFIX + AesUtils.encrypt(value);
        } catch (Exception e) {
            throw new JarbootException(500, "凭据加密失败: " + e.getMessage());
        }
    }

    private String protocolOf(String security) {
        if (security == null || security.isBlank()) {
            return "PLAINTEXT";
        }
        int index = security.indexOf(" · ");
        return index > 0 ? security.substring(0, index).trim() : security.trim();
    }

    private int nextSort() {
        Integer value = dataSource.jdbc().queryForObject(
            "SELECT COALESCE(MAX(sort_no), 0) + 1 FROM kafka_cluster", Integer.class);
        return value == null ? 1 : value;
    }

    private String text(Map<String, Object> body, String key, String fallback) {
        Object value = body.get(key);
        return value == null ? fallback : String.valueOf(value);
    }

    private int intValue(Map<String, Object> body, String key, int fallback) {
        Object value = body.get(key);
        if (value == null) return fallback;
        try {
            return Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
