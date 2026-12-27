package io.github.majianzheng.jarboot.plugin.kafka.server;


import io.github.majianzheng.jarboot.plugin.kafka.dao.LagRepository;
import io.github.majianzheng.jarboot.plugin.kafka.dao.IngestRepository;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import io.github.majianzheng.jarboot.plugin.kafka.dao.KafkaAdminDao;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.LagStatusModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Lag 采集调度：单线程 {@code kafka-lag-1} 按配置频率跑采集，并顺带做小时聚合与过期清理。
 *
 * <p>频率修改后调用 {@link #reschedule()} 立即重排下一次执行；“立即采集”走 {@link #collectNow()}。
 * 采集与聚合互不阻塞页面接口：它们只读写插件 MySQL。</p>
 */
@Component
public class LagScheduler implements DisposableBean {
    private static final Logger log = LoggerFactory.getLogger(LagScheduler.class);
    private static final long HOURLY_AGGREGATE_AFTER_MS = 5 * 60_000L;
    private static final int CLEANUP_HOUR = 3;
    private static final int CLEANUP_MINUTE = 10;

    private final LagCollector collector;
    private final LagRepository repository;
    private final IngestRepository ingestRepository;
    private final PluginConfigStore configStore;
    private final KafkaDataSourceProvider dataSource;
    private final KafkaAdminDao kafkaAdminDao;

    /** newSingleThreadScheduledExecutor 方法。 */
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "kafka-lag-1");
        thread.setDaemon(true);
        return thread;
    });

    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile ScheduledFuture<?> future;
    private volatile long nextRunAt;
    private volatile long lastRunAt;
    private volatile long lastAggregateAt;
    private volatile long lastCleanupAt;
    private volatile String lastError;

    /** LagScheduler 方法。 */
    public LagScheduler(LagCollector collector, LagRepository repository, IngestRepository ingestRepository,
                        PluginConfigStore configStore, KafkaDataSourceProvider dataSource,
                        KafkaAdminDao kafkaAdminDao) {
        this.collector = collector;
        this.repository = repository;
        this.ingestRepository = ingestRepository;
        this.configStore = configStore;
        this.dataSource = dataSource;
        this.kafkaAdminDao = kafkaAdminDao;
    }

    /** 启动。 */
    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        // 数据库连接由 KafkaDataSourceProvider 在同一个事件里完成，首轮延后几秒避开初始化。
        schedule(5_000L);
    }

    /** 配置变更后立即按新频率重排下一次执行。 */
    public synchronized void reschedule() {
        PluginConfig.Lag cfg = config();
        if (!cfg.enabled) {
            cancel();
            log.info("[kafka-monitor] Lag 采集已关闭");
            return;
        }
        schedule(Math.min(2_000L, cfg.intervalSeconds * 1000L));
        log.info("[kafka-monitor] Lag 采集频率调整为 {} 秒，模式 {}", cfg.intervalSeconds, cfg.mode);
    }

    /** 手动触发一次采集，供“立即采集”按钮使用。 */
    public Map<String, Object> collectNow() {
        if (!running.compareAndSet(false, true)) {
            Map<String, Object> busy = new LinkedHashMap<>();
            busy.put("busy", true);
            busy.put("message", "上一轮采集仍在执行，请稍后再试");
            busy.put("lastRunAt", lastRunAt);
            return busy;
        }
        try {
            return runOnce();
        } finally {
            running.set(false);
        }
    }

    /** 状态。 */
    public LagStatusModel status() {
        PluginConfig.Lag cfg = config();
        LagStatusModel data = new LagStatusModel();
        data.enabled = cfg.enabled;
        data.intervalSeconds = cfg.intervalSeconds;
        data.mode = cfg.mode;
        data.retentionDays = cfg.retentionDays;
        data.hourRetentionDays = cfg.hourRetentionDays;
        data.running = running.get();
        data.nextRunAt = nextRunAt;
        data.lastRunAt = lastRunAt;
        data.lastAggregateAt = lastAggregateAt;
        data.lastCleanupAt = lastCleanupAt;
        data.lastError = lastError;
        data.writeTable = "kafka_partition_lag";
        data.hourTable = "kafka_partition_lag_hour";
        data.lastRun = repository.loadLastRun();
        if (dataSource.isReady()) {
            try {
                data.table = repository.tableStats();
            } catch (Exception e) {
                data.tableError = e.getMessage();
            }
            try {
                data.liveClusters = kafkaAdminDao.findLiveOptions();
            } catch (Exception ignored) {
                // 集群表未初始化时忽略
            }
        }
        return data;
    }

    /** 执行Once。 */
    private Map<String, Object> runOnce() {
        PluginConfig.Lag cfg = config();
        lastRunAt = System.currentTimeMillis();
        Map<String, Object> result;
        try {
            result = collector.collectAll();
            lastError = result.get("error") == null ? null : String.valueOf(result.get("error"));
        } catch (Exception e) {
            lastError = e.getMessage();
            result = new LinkedHashMap<>();
            result.put("error", "采集异常: " + e.getMessage());
            result.put("rows", 0);
            log.warn("[kafka-monitor] Lag 采集异常: {}", e.getMessage());
        }
        try {
            aggregateIfDue();
        } catch (Exception e) {
            log.warn("[kafka-monitor] Lag 小时聚合失败: {}", e.getMessage());
        }
        try {
            cleanupIfDue();
        } catch (Exception e) {
            log.warn("[kafka-monitor] Lag 清理失败: {}", e.getMessage());
        }
        return result;
    }

    /** schedule。 */
    private void schedule(long delayMs) {
        PluginConfig.Lag cfg = config();
        if (!cfg.enabled) {
            cancel();
            return;
        }
        synchronized (this) {
            if (future != null) {
                future.cancel(false);
            }
            nextRunAt = System.currentTimeMillis() + delayMs;
            future = executor.schedule(this::tick, delayMs, TimeUnit.MILLISECONDS);
        }
    }

    /** 取消。 */
    private void cancel() {
        synchronized (this) {
            if (future != null) {
                future.cancel(false);
                future = null;
            }
            nextRunAt = 0;
        }
    }

    /** tick。 */
    private void tick() {
        if (!running.compareAndSet(false, true)) {
            scheduleNext();
            return;
        }
        long startedAt = System.currentTimeMillis();
        try {
            runOnce();
        } finally {
            running.set(false);
        }
        scheduleNext();
        log.debug("[kafka-monitor] Lag 采集单轮耗时 {}ms", System.currentTimeMillis() - startedAt);
    }

    /** scheduleNext。 */
    private void scheduleNext() {
        PluginConfig.Lag cfg = config();
        long interval = Math.max(10L, cfg.intervalSeconds) * 1000L;
        long elapsed = System.currentTimeMillis() - lastRunAt;
        schedule(Math.max(1000L, interval - elapsed));
    }

    /** 每小时第 5 分钟后聚合上一小时；进程重启后按最后聚合时间补跑一次。 */
    private void aggregateIfDue() {
        long now = System.currentTimeMillis();
        long hourStart = now - (now % 3_600_000L);
        if (now - hourStart < HOURLY_AGGREGATE_AFTER_MS) {
            return;
        }
        long previousHour = hourStart - 3_600_000L;
        if (previousHour <= lastAggregateAt) {
            return;
        }
        int rows = repository.aggregateHour(previousHour, hourStart);
        lastAggregateAt = previousHour;
        log.info("[kafka-monitor] Lag 小时聚合完成 {}，写入 {} 行", previousHour, rows);
    }

    /** 每天 03:10 清理超期明细与小时数据。 */
    private void cleanupIfDue() {
        long now = System.currentTimeMillis();
        LocalDate today = nowInstant(now);
        int hour = java.time.LocalTime.now().getHour();
        int minute = java.time.LocalTime.now().getMinute();
        if (hour < CLEANUP_HOUR || (hour == CLEANUP_HOUR && minute < CLEANUP_MINUTE)) {
            return;
        }
        long dayStart = today.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();
        if (dayStart <= lastCleanupAt) {
            return;
        }
        PluginConfig.Lag cfg = config();
        long detailCutoff = now - Math.max(1, cfg.retentionDays) * 86_400_000L;
        long hourCutoff = now - Math.max(1, cfg.hourRetentionDays) * 86_400_000L;
        long detailDeleted = repository.deleteDetailBefore(detailCutoff);
        long hourDeleted = repository.deleteHourBefore(hourCutoff);
        // 文件已从目录消失超过保留期的游标一并清理，避免目录改名/删文件后游标无限累积
        long cursorDeleted = ingestRepository.deleteMissingCursorsBefore(detailCutoff);
        lastCleanupAt = dayStart;
        log.info("[kafka-monitor] Lag 清理完成 明细 {} 行，小时 {} 行，游标 {} 行",
            detailDeleted, hourDeleted, cursorDeleted);
    }

    /** nowInstant。 */
    private LocalDate nowInstant(long millis) {
        return java.time.Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault()).toLocalDate();
    }

    /** 配置。 */
    private PluginConfig.Lag config() {
        PluginConfig.Lag cfg = configStore.get().lag;
        if (cfg == null) {
            cfg = new PluginConfig.Lag();
        }
        cfg.intervalSeconds = Math.max(10, Math.min(3600, cfg.intervalSeconds));
        return cfg;
    }

    /** {@inheritDoc} */
    @Override
    public void destroy() {
        cancel();
        executor.shutdownNow();
    }
}
