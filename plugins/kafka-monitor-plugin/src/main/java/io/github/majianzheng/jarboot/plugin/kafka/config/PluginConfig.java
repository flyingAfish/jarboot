package io.github.majianzheng.jarboot.plugin.kafka.config;

/**
 * 插件本地配置，保存在 {@code ${JARBOOT_HOME}/conf/kafka-monitor/config.json}。
 *
 * <p>当前版本先落 MySQL 与联调开关；Kafka 集群连接信息、目录配置继续沿用设计文档的
 * 结构，在后续采集/Admin 真实接入时扩展。</p>
 */
public class PluginConfig {
    public int schemaVersion = 1;

    public Database database = new Database();

    /** 启动时若库为空，自动执行 mock 种子；联调环境默认开启，生产可关闭。 */
    public boolean seedMockOnEmpty = true;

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
