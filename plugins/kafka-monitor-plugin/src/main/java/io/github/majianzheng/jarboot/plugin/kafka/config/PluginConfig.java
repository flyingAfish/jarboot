package io.github.majianzheng.jarboot.plugin.kafka.config;

import java.util.ArrayList;
import java.util.List;

/**
 * 插件本地配置，保存在 {@code ${JARBOOT_HOME}/conf/kafka-monitor/config.json}。
 *
 * <p>包含：MySQL 连接、文件采集目录（{@link Source}）、分区 Lag 采集参数，以及联调用的种子开关。
 * Kafka 集群连接信息保存在 MySQL 的 {@code kafka_cluster} 表，便于页面增删改。</p>
 */
public class PluginConfig {
    public int schemaVersion = 1;

    public Database database = new Database();

    /** 插件凭据加密参数；aesKey 首次启动生成后固定，不能随 Jarboot 的 .cache/secretKey16 轮换。 */
    public Security security = new Security();

    /** 仅在显式开启时，库为空才灌入联调种子；生产默认关闭，页面不再出现演示数据。 */
    public boolean seedMockOnEmpty = false;

    /** 文件扫描间隔（秒），3–300；单个目录可覆盖。 */
    public int scanIntervalSec = 5;

    /** 监控目录列表，默认空 —— 不配置就只展示库里已有的历史数据。 */
    public List<Source> sources = new ArrayList<>();

    /** 分区 Lag 采集参数，运行时由 {@code kafka-lag-1} 线程读取，修改后立即重排下一次执行。 */
    public Lag lag = new Lag();

    /** 只返回启用且配置了目录的项，扫描线程与状态接口共用。 */
    public List<Source> effectiveSources() {
        List<Source> list = new ArrayList<>();
        if (null == sources) {
            return list;
        }
        for (Source source : sources) {
            if (source.enabled && source.remoteDir != null && !source.remoteDir.isBlank()) {
                list.add(source);
            }
        }
        return list;
    }

    public Source findSource(String id) {
        if (id == null) {
            return null;
        }
        for (Source source : sources) {
            if (id.equals(source.id)) {
                return source;
            }
        }
        return null;
    }

    /**
     * 监控目录配置。业务快照文件里没有 node 字段，节点身份只能由目录配置的 {@code nodeId} 决定，
     * 因此两台 HA 机器必须各配一个目录、绑定不同 nodeId。
     */
    public static class Source {
        public String id;
        public String name;
        /** SFTP / LOCAL / MOUNT；LOCAL 与 MOUNT 都按本机路径读取。 */
        public String type = "SFTP";
        public boolean enabled = true;
        /** 必填：该目录上报数据归属的节点标识。 */
        public String nodeId;
        public String host;
        public int port = 22;
        public String username;
        /** PASSWORD / PRIVATE_KEY。 */
        public String authType = "PASSWORD";
        public String password = "";
        public String privateKeyPath = "";
        public String privateKeyPassphrase = "";
        /** 远程或本地目录，绝对路径。 */
        public String remoteDir = "";
        /** 文件匹配，默认 *.json，支持 *.jsonl。 */
        public String glob = "*.json";
        public boolean recursive = false;
        /** AUTO / SNAPSHOT_JSON / JSONL。 */
        public String format = "AUTO";
        /** CUMULATIVE（当天累计，默认）/ DELTA（区间增量）。 */
        public String counterMode = "CUMULATIVE";
        public String charset = "UTF-8";
        /** 0 表示继承全局 scanIntervalSec。 */
        public int scanIntervalSec = 0;
        /** STRICT / ACCEPT_NEW / OFF。 */
        public String hostKeyCheck = "ACCEPT_NEW";
        public String knownHostsPath = "";
        public String hostKeyFingerprint = "";

        @com.fasterxml.jackson.annotation.JsonIgnore
        public boolean isLocal() {
            return !"SFTP".equalsIgnoreCase(type);
        }

        public int effectiveInterval(int globalInterval) {
            int value = scanIntervalSec > 0 ? scanIntervalSec : globalInterval;
            return Math.max(3, Math.min(300, value));
        }
    }

    public static class Lag {
        /** 关闭后不再抓取，已有数据仍可查询。 */
        public boolean enabled = true;
        /** 抓取频率，设计允许 30/60/120/300 秒。 */
        public int intervalSeconds = 60;
        /** PRIMARY_PER_TOPIC：每个 Topic 只采主组；ALL_ACTIVE：采全部有活跃成员的组。 */
        public String mode = "PRIMARY_PER_TOPIC";
        /** 明细保留天数，超期由每日清理任务删除。 */
        public int retentionDays = 7;
        /** 小时聚合保留天数。 */
        public int hourRetentionDays = 30;
    }

    public static class Security {
        /** 16 字符 AES 密钥，首次启动生成并写入 config.json，之后不再变化。 */
        public String aesKey = "";
    }

    public static class Database {
        public String host = "127.0.0.1";
        public int port = 3306;
        public String name = "jarboot_kafka_monitor";
        public String username = "kafka_monitor";
        public String password = "";
        public String params = "useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true";

        public String jdbcUrl() {
            return "jdbc:mysql://" + host + ":" + port + "/" + name + "?" + params;
        }
    }
}
