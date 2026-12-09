-- Kafka 监控插件表结构（MySQL 8.0，兼容 utf8mb4_bin 区分大小写）
-- 插件只建表/索引，不建库；库名默认 jarboot_kafka_monitor。

CREATE TABLE IF NOT EXISTS kafka_cluster (
    cluster_key        VARCHAR(64)  NOT NULL,
    name               VARCHAR(128) NOT NULL,
    env                VARCHAR(32)  NOT NULL DEFAULT '生产',
    status             VARCHAR(32)  NOT NULL DEFAULT '健康',
    bootstrap_servers  VARCHAR(1024) NOT NULL,
    kafka_version      VARCHAR(32),
    kafka_cluster_id   VARCHAR(128),
    controller_id      INT,
    security_protocol  VARCHAR(64)  NOT NULL DEFAULT 'PLAINTEXT',
    security_detail    VARCHAR(255),
    security_username  VARCHAR(128),
    security_password  VARCHAR(512),
    truststore_path    VARCHAR(512),
    truststore_password VARCHAR(512),
    request_timeout_ms INT          NOT NULL DEFAULT 12000,
    source_type        VARCHAR(16)  NOT NULL DEFAULT 'DEMO',
    default_rf         INT          NOT NULL DEFAULT 3,
    topic_total        INT          NOT NULL DEFAULT 0,
    partition_total    INT          NOT NULL DEFAULT 0,
    group_total        INT          NOT NULL DEFAULT 0,
    under_replicated   INT          NOT NULL DEFAULT 0,
    offline_partitions INT          NOT NULL DEFAULT 0,
    disk_percent       INT          NOT NULL DEFAULT 0,
    sort_no            INT          NOT NULL DEFAULT 0,
    created_at         BIGINT       NOT NULL,
    updated_at         BIGINT       NOT NULL,
    PRIMARY KEY (cluster_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_cluster_broker (
    cluster_key   VARCHAR(64) NOT NULL,
    broker_id     INT         NOT NULL,
    host          VARCHAR(255) NOT NULL,
    port          INT         NOT NULL DEFAULT 9092,
    rack          VARCHAR(64),
    leader_count  INT         NOT NULL DEFAULT 0,
    replica_count INT         NOT NULL DEFAULT 0,
    status        VARCHAR(16) NOT NULL DEFAULT 'UP',
    PRIMARY KEY (cluster_key, broker_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_topic_meta (
    cluster_key    VARCHAR(64)  NOT NULL,
    topic_name     VARCHAR(249) NOT NULL,
    partitions     INT          NOT NULL DEFAULT 0,
    replication_factor INT      NOT NULL DEFAULT 3,
    retention_text VARCHAR(32),
    size_text      VARCHAR(32),
    cleanup_policy VARCHAR(32)  NOT NULL DEFAULT 'delete',
    internal       TINYINT      NOT NULL DEFAULT 0,
    under_replicated INT        NOT NULL DEFAULT 0,
    offline_partitions INT      NOT NULL DEFAULT 0,
    status_text    VARCHAR(32),
    sort_no        INT          NOT NULL DEFAULT 0,
    PRIMARY KEY (cluster_key, topic_name),
    KEY idx_ktm_cluster (cluster_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_topic_config (
    cluster_key  VARCHAR(64)  NOT NULL,
    topic_name   VARCHAR(249) NOT NULL,
    config_key   VARCHAR(128) NOT NULL,
    config_value VARCHAR(1024),
    config_source VARCHAR(16) NOT NULL DEFAULT 'DEFAULT',
    PRIMARY KEY (cluster_key, topic_name, config_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_topic_partition (
    cluster_key  VARCHAR(64)  NOT NULL,
    topic_name   VARCHAR(249) NOT NULL,
    partition_no INT          NOT NULL,
    leader_id    INT,
    replicas     VARCHAR(512) NOT NULL,
    isr          VARCHAR(512) NOT NULL,
    begin_offset BIGINT       NOT NULL DEFAULT 0,
    end_offset   BIGINT       NOT NULL DEFAULT 0,
    PRIMARY KEY (cluster_key, topic_name, partition_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_consumer_group (
    cluster_key    VARCHAR(64)  NOT NULL,
    group_id       VARCHAR(255) NOT NULL,
    state          VARCHAR(32)  NOT NULL,
    member_count   INT          NOT NULL DEFAULT 0,
    topics_text    VARCHAR(2048) NOT NULL DEFAULT '—',
    total_lag      BIGINT       NOT NULL DEFAULT 0,
    coordinator_id INT,
    sort_no        INT          NOT NULL DEFAULT 0,
    PRIMARY KEY (cluster_key, group_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_group_subscription (
    cluster_key  VARCHAR(64)  NOT NULL,
    group_id     VARCHAR(255) NOT NULL,
    topic_name   VARCHAR(249) NOT NULL,
    partition_count INT       NOT NULL DEFAULT 0,
    PRIMARY KEY (cluster_key, group_id, topic_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_group_member (
    cluster_key  VARCHAR(64)  NOT NULL,
    group_id     VARCHAR(255) NOT NULL,
    member_id    VARCHAR(255) NOT NULL,
    client_id    VARCHAR(255),
    host         VARCHAR(255),
    assignment_summary VARCHAR(1024),
    PRIMARY KEY (cluster_key, group_id, member_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_group_assignment (
    cluster_key  VARCHAR(64)  NOT NULL,
    group_id     VARCHAR(191) NOT NULL,
    member_id    VARCHAR(191) NOT NULL,
    topic_name   VARCHAR(249) NOT NULL,
    partition_no INT          NOT NULL,
    PRIMARY KEY (cluster_key, group_id, member_id, topic_name, partition_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

-- 监控页的业务快照 Topic 配置（业务程序上报哪些 Topic、节点占比）
CREATE TABLE IF NOT EXISTS kafka_monitor_topic (
    topic_key  VARCHAR(249) NOT NULL,
    parts      INT          NOT NULL DEFAULT 0,
    share      DECIMAL(10,6) NOT NULL DEFAULT 0,
    fail_day   BIGINT       NOT NULL DEFAULT 0,
    seed       DECIMAL(10,3) NOT NULL DEFAULT 0,
    sort_no    INT          NOT NULL DEFAULT 0,
    PRIMARY KEY (topic_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_monitor_node (
    node_id       VARCHAR(64) NOT NULL,
    label         VARCHAR(128) NOT NULL,
    long_label    VARCHAR(255),
    host          VARCHAR(255),
    produce_ratio DECIMAL(10,4) NOT NULL DEFAULT 0,
    sort_no       INT NOT NULL DEFAULT 0,
    PRIMARY KEY (node_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_monitor_topic_node (
    topic_key VARCHAR(249) NOT NULL,
    node_id   VARCHAR(64)  NOT NULL,
    weight    INT          NOT NULL DEFAULT 0,
    PRIMARY KEY (topic_key, node_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_lookup_item (
    list_type VARCHAR(32)  NOT NULL,
    item_value VARCHAR(255) NOT NULL,
    sort_no   INT          NOT NULL DEFAULT 0,
    PRIMARY KEY (list_type, item_value)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_topic_minute (
    node_id       VARCHAR(64)  NOT NULL,
    topic         VARCHAR(249) NOT NULL,
    stat_minute   BIGINT       NOT NULL,
    produced      BIGINT       NOT NULL DEFAULT 0,
    consumed      BIGINT       NOT NULL DEFAULT 0,
    failed        BIGINT       NOT NULL DEFAULT 0,
    interval_sec  INT          NOT NULL DEFAULT 60,
    updated_at    BIGINT       NOT NULL,
    PRIMARY KEY (node_id, topic, stat_minute),
    KEY idx_ktm_minute (stat_minute),
    KEY idx_ktm_topic_minute (topic, stat_minute),
    KEY idx_ktm_node_minute (node_id, stat_minute)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_counter_state (
    node_id         VARCHAR(64)  NOT NULL,
    topic           VARCHAR(249) NOT NULL,
    stat_date       CHAR(10)     NOT NULL,
    last_update_ts  BIGINT       NOT NULL,
    last_produced   BIGINT       NOT NULL DEFAULT 0,
    last_consumed   BIGINT       NOT NULL DEFAULT 0,
    last_failed     BIGINT       NOT NULL DEFAULT 0,
    updated_at      BIGINT       NOT NULL,
    PRIMARY KEY (node_id, topic, stat_date),
    KEY idx_kcs_date (stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_file_cursor (
    source_id    VARCHAR(64)   NOT NULL,
    path_hash    CHAR(64)      NOT NULL,
    file_path    VARCHAR(1024) NOT NULL,
    byte_offset  BIGINT        NOT NULL DEFAULT 0,
    file_size    BIGINT        NOT NULL DEFAULT 0,
    file_mtime   BIGINT        NOT NULL DEFAULT 0,
    fingerprint  VARCHAR(64),
    status       VARCHAR(16)   NOT NULL,
    last_error   VARCHAR(512),
    missing_since BIGINT       NULL,
    updated_at   BIGINT        NOT NULL,
    PRIMARY KEY (source_id, path_hash),
    KEY idx_kfc_path (source_id, file_path(191))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_partition_lag (
    cluster_id       VARCHAR(64)  NOT NULL,
    group_id         VARCHAR(255) NOT NULL,
    topic            VARCHAR(249) NOT NULL,
    partition_no     INT          NOT NULL,
    collect_time     BIGINT       NOT NULL,
    log_end_offset   BIGINT       NOT NULL,
    committed_offset BIGINT,
    lag              BIGINT       NOT NULL,
    collected_at     BIGINT       NOT NULL,
    PRIMARY KEY (cluster_id, group_id, topic, partition_no, collect_time),
    KEY idx_kpl_topic_time (cluster_id, topic, collect_time),
    KEY idx_kpl_group_time (cluster_id, group_id, collect_time),
    KEY idx_kpl_time (collect_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_partition_lag_hour (
    cluster_id   VARCHAR(64)  NOT NULL,
    group_id     VARCHAR(255) NOT NULL,
    topic        VARCHAR(249) NOT NULL,
    partition_no INT          NOT NULL,
    hour_time    BIGINT       NOT NULL,
    avg_lag      BIGINT       NOT NULL,
    max_lag      BIGINT       NOT NULL,
    sample_count INT          NOT NULL,
    PRIMARY KEY (cluster_id, group_id, topic, partition_no, hour_time),
    KEY idx_kplh_time (hour_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_collect_run (
    run_id      BIGINT       NOT NULL AUTO_INCREMENT,
    source_id   VARCHAR(64),
    started_at  BIGINT       NOT NULL,
    finished_at BIGINT,
    files       INT,
    line_count  BIGINT,
    inserted    BIGINT,
    failed      BIGINT,
    error       VARCHAR(512),
    PRIMARY KEY (run_id),
    KEY idx_kcr_started (started_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_schema_version (
    version INT NOT NULL,
    PRIMARY KEY (version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_plugin_meta (
    meta_key   VARCHAR(64)  NOT NULL,
    meta_value VARCHAR(1024) NOT NULL,
    updated_at BIGINT       NOT NULL,
    PRIMARY KEY (meta_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS kafka_plugin_config (
    config_key   VARCHAR(64)  NOT NULL,
    config_value VARCHAR(2048) NOT NULL,
    updated_at   BIGINT       NOT NULL,
    PRIMARY KEY (config_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC;

INSERT INTO kafka_schema_version (version) VALUES (4)
ON DUPLICATE KEY UPDATE version = VALUES(version);
