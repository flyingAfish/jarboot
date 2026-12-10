package io.github.majianzheng.jarboot.plugin.kafka.store;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 插件独立 MySQL 连接池。不能使用宿主的数据源，也不注册 {@code @Primary}。
 */
@Component
public class KafkaDataSourceProvider implements DisposableBean {
    private static final Logger log = LoggerFactory.getLogger(KafkaDataSourceProvider.class);

    private final PluginConfigStore configStore;
    private final SchemaInitializer schemaInitializer;
    private final java.util.concurrent.ScheduledExecutorService retryExecutor =
        java.util.concurrent.Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "kafka-monitor-db-retry");
            thread.setDaemon(true);
            return thread;
        });
    private volatile HikariDataSource dataSource;
    private volatile JdbcTemplate jdbcTemplate;
    private volatile String lastError;

    public KafkaDataSourceProvider(PluginConfigStore configStore, SchemaInitializer schemaInitializer) {
        this.configStore = configStore;
        this.schemaInitializer = schemaInitializer;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        connect();
        // 降级态自愈：连不上时每 30 秒重试一次，不阻断 Jarboot 启动
        retryExecutor.scheduleWithFixedDelay(this::retryIfDown, 30, 30, java.util.concurrent.TimeUnit.SECONDS);
    }

    private void retryIfDown() {
        if (isReady()) {
            return;
        }
        log.info("[kafka-monitor-plugin] MySQL 仍不可用（{}），重试连接", lastError);
        connect();
    }

    public synchronized void connect() {
        close();
        PluginConfig.Database db = configStore.get().database;
        HikariConfig hikari = new HikariConfig();
        hikari.setPoolName("kafka-monitor-pool");
        hikari.setJdbcUrl(db.jdbcUrl());
        hikari.setUsername(db.username);
        try {
            hikari.setPassword(configStore.plainPassword());
        } catch (Exception e) {
            lastError = e.getMessage();
            close();
            log.error("[kafka-monitor-plugin] 数据库密码解密失败，无法连接 MySQL: {}", e.getMessage());
            return;
        }
        hikari.setDriverClassName("com.mysql.cj.jdbc.Driver");
        hikari.setMaximumPoolSize(8);
        hikari.setMinimumIdle(1);
        hikari.setConnectionTimeout(10000L);
        hikari.setIdleTimeout(600000L);
        hikari.setMaxLifetime(1800000L);
        hikari.setConnectionTestQuery("SELECT 1");
        try {
            dataSource = new HikariDataSource(hikari);
            jdbcTemplate = new JdbcTemplate(dataSource);
            if (configStore.get().seedMockOnEmpty) {
                schemaInitializer.initialize(jdbcTemplate, true);
            } else {
                schemaInitializer.initialize(jdbcTemplate, false);
            }
            lastError = null;
            log.info("[kafka-monitor-plugin] MySQL 已连接: {}", db.host + ":" + db.port + "/" + db.name);
        } catch (Exception e) {
            lastError = e.getMessage();
            close();
            log.error("[kafka-monitor-plugin] MySQL 连接/初始化失败: {}", e.getMessage());
        }
    }

    public JdbcTemplate jdbc() {
        JdbcTemplate current = jdbcTemplate;
        if (null == current) {
            throw new JarbootException(5107, "MySQL 未连接，请检查插件数据库配置");
        }
        return current;
    }

    public boolean isReady() {
        return null != jdbcTemplate;
    }

    /** 当前连接池；降级态返回 null，供事务模板按需取用。 */
    public HikariDataSource dataSource() {
        return dataSource;
    }

    public String lastError() {
        return lastError;
    }

    public String statusText() {
        return isReady() ? "已连接" : "未连接";
    }

    public Map<String, Object> poolStats() {
        HikariDataSource current = dataSource;
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("total", 0);
        stats.put("active", 0);
        stats.put("idle", 0);
        if (current == null) {
            return stats;
        }
        try {
            stats.put("total", current.getHikariPoolMXBean().getTotalConnections());
            stats.put("active", current.getHikariPoolMXBean().getActiveConnections());
            stats.put("idle", current.getHikariPoolMXBean().getIdleConnections());
        } catch (Exception ignored) {
            // 连接池未启动时返回 0，页面继续可用
        }
        return stats;
    }

    public synchronized boolean rebuild() {
        boolean seed = configStore.get().seedMockOnEmpty;
        schemaInitializer.rebuild(jdbc(), seed);
        return seed;
    }

    @Override
    public synchronized void destroy() {
        retryExecutor.shutdownNow();
        close();
    }

    public synchronized void close() {
        HikariDataSource current = dataSource;
        dataSource = null;
        jdbcTemplate = null;
        if (null != current) {
            try {
                current.close();
            } catch (Exception e) {
                log.debug("[kafka-monitor-plugin] 关闭连接池失败: {}", e.getMessage());
            }
        }
    }
}
