package io.github.majianzheng.jarboot.plugin.kafka.admin;

import io.github.majianzheng.jarboot.common.utils.AesUtils;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Kafka AdminClient 连接池。按集群缓存客户端，配置变更或删除时主动关闭。
 */
@Component
public class AdminClientPool {
    private static final long IDLE_TTL_MS = 5 * 60_000L;
    private static final String AES_PREFIX = "AES:";

    private final Map<String, Entry> clients = new ConcurrentHashMap<>();

    public AdminClient get(Map<String, Object> cluster) {
        String key = text(cluster.get("cluster_key"));
        long now = System.currentTimeMillis();
        Entry existing = clients.get(key);
        if (existing != null && existing.expiresAt > now) {
            return existing.client;
        }
        if (existing != null) {
            close(existing.client);
        }
        Entry created = new Entry(build(cluster), now + IDLE_TTL_MS);
        clients.put(key, created);
        return created.client;
    }

    public void invalidate(String clusterKey) {
        Entry entry = clients.remove(clusterKey);
        if (entry != null) {
            close(entry.client);
        }
    }

    private AdminClient build(Map<String, Object> cluster) {
        Map<String, Object> props = new java.util.HashMap<>();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, text(cluster.get("bootstrap_servers")));
        props.put(AdminClientConfig.CLIENT_ID_CONFIG, "kafka-monitor-admin-" + text(cluster.get("cluster_key")));
        int timeout = intValue(cluster.get("request_timeout_ms"), 12000);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, timeout);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, timeout);
        props.put("connections.max.idle.ms", 60_000);
        props.put(AdminClientConfig.RETRIES_CONFIG, 1);

        String protocol = text(cluster.get("security_protocol"));
        if (protocol == null || protocol.isBlank()) {
            protocol = "PLAINTEXT";
        }
        props.put("security.protocol", protocol);

        if (protocol.startsWith("SASL")) {
            String mechanism = "PLAIN";
            String detail = text(cluster.get("security_detail"));
            if (detail != null && detail.contains(" · ")) {
                mechanism = detail.substring(detail.indexOf(" · ") + 3).trim();
            }
            String username = text(cluster.get("security_username"));
            String password = decrypt(text(cluster.get("security_password")));
            props.put(SaslConfigs.SASL_MECHANISM, mechanism);
            props.put(SaslConfigs.SASL_JAAS_CONFIG, jaas(username, password));
        }

        if (protocol.endsWith("SSL")) {
            String truststore = text(cluster.get("truststore_path"));
            if (truststore != null && !truststore.isBlank()) {
                props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststore);
                String truststorePassword = decrypt(text(cluster.get("truststore_password")));
                if (truststorePassword != null && !truststorePassword.isBlank()) {
                    props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, truststorePassword);
                }
            }
        }
        return AdminClient.create(props);
    }

    private String jaas(String username, String password) {
        String user = username == null ? "" : username.replace("\\", "\\\\").replace("\"", "\\\"");
        String pass = password == null ? "" : password.replace("\\", "\\\\").replace("\"", "\\\"");
        return "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"" + user
            + "\" password=\"" + pass + "\";";
    }

    private String decrypt(String value) {
        if (value == null || value.isBlank()) {
            return "";
        }
        if (!value.startsWith(AES_PREFIX)) {
            return value;
        }
        try {
            return AesUtils.decrypt(value.substring(AES_PREFIX.length()));
        } catch (Exception e) {
            return "";
        }
    }

    private String text(Object value) {
        return value == null ? null : String.valueOf(value);
    }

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

    private void close(AdminClient client) {
        try {
            client.close();
        } catch (Exception ignored) {
            // 关闭失败不影响后续连接
        }
    }

    private static class Entry {
        private final AdminClient client;
        private final long expiresAt;

        private Entry(AdminClient client, long expiresAt) {
            this.client = client;
            this.expiresAt = expiresAt;
        }
    }
}
