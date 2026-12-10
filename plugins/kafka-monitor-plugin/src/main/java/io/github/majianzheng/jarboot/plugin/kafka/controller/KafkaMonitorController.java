package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.common.annotation.EnableAuditLog;
import io.github.majianzheng.jarboot.common.annotation.PrivilegeCheck;
import io.github.majianzheng.jarboot.common.pojo.ResponseVo;
import io.github.majianzheng.jarboot.common.utils.HttpResponseUtils;
import io.github.majianzheng.jarboot.plugin.kafka.admin.KafkaAdminService;
import io.github.majianzheng.jarboot.plugin.kafka.collect.CapacityEstimator;
import io.github.majianzheng.jarboot.plugin.kafka.collect.DirectoryService;
import io.github.majianzheng.jarboot.plugin.kafka.collect.LagScheduler;
import io.github.majianzheng.jarboot.plugin.kafka.collect.SourceScanner;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.query.AdminQueryService;
import io.github.majianzheng.jarboot.plugin.kafka.query.ClusterAdminService;
import io.github.majianzheng.jarboot.plugin.kafka.query.MonitorQueryService;
import io.github.majianzheng.jarboot.plugin.kafka.store.KafkaDataSourceProvider;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Kafka 监控插件接口，统一前缀 {@code /api/jarboot/plugin-kafka}。
 *
 * <p>当前阶段数据来自插件 MySQL（真实采集与 Kafka Admin 数据）；Admin 集群元数据由 AdminClient 实时读取。
 * 所有接口返回 {@code ResponseVo{code,msg,success,data}}。</p>
 */
@RestController
@RequestMapping("/api/jarboot/plugin-kafka")
public class KafkaMonitorController {
    private final MonitorQueryService monitorQueryService;
    private final AdminQueryService adminQueryService;
    private final ClusterAdminService clusterAdminService;
    private final KafkaDataSourceProvider dataSource;
    private final PluginConfigStore configStore;
    private final KafkaAdminService kafkaAdminService;
    private final LagScheduler lagScheduler;
    private final DirectoryService directoryService;
    private static final java.util.Set<Integer> LAG_INTERVALS = java.util.Set.of(30, 60, 120, 300);
    private static final java.util.Set<Integer> SCAN_INTERVALS = java.util.Set.of(3, 5, 15, 30, 60);

    public KafkaMonitorController(MonitorQueryService monitorQueryService, AdminQueryService adminQueryService,
                                  ClusterAdminService clusterAdminService, KafkaDataSourceProvider dataSource,
                                  PluginConfigStore configStore, KafkaAdminService kafkaAdminService,
                                  LagScheduler lagScheduler, DirectoryService directoryService) {
        this.monitorQueryService = monitorQueryService;
        this.adminQueryService = adminQueryService;
        this.clusterAdminService = clusterAdminService;
        this.dataSource = dataSource;
        this.configStore = configStore;
        this.kafkaAdminService = kafkaAdminService;
        this.lagScheduler = lagScheduler;
        this.directoryService = directoryService;
    }

    @GetMapping("/bootstrap")
    public ResponseVo<Map<String, Object>> bootstrap() {
        return HttpResponseUtils.success(monitorQueryService.bootstrap());
    }

    @GetMapping("/status")
    public ResponseVo<Map<String, Object>> status() {
        Map<String, Object> data = adminQueryService.status();
        data.put("sources", directoryService.summary());
        return HttpResponseUtils.success(data);
    }

    @GetMapping("/stats/overview")
    public ResponseVo<Map<String, Object>> overview(@RequestParam(defaultValue = "0") long from,
                                                    @RequestParam(defaultValue = "0") long to,
                                                    @RequestParam(defaultValue = "all") String node) {
        return HttpResponseUtils.success(monitorQueryService.overview(from, to, node));
    }

    @GetMapping("/stats/topics/{topic}")
    public ResponseVo<Map<String, Object>> topic(@PathVariable String topic,
                                                 @RequestParam(defaultValue = "0") long from,
                                                 @RequestParam(defaultValue = "0") long to,
                                                 @RequestParam(defaultValue = "all") String node) {
        return HttpResponseUtils.success(monitorQueryService.topic(topic, from, to, node));
    }

    @GetMapping("/stats/topics/{topic}/minutes")
    public ResponseVo<Map<String, Object>> minutes(@PathVariable String topic,
                                                   @RequestParam(defaultValue = "0") long from,
                                                   @RequestParam(defaultValue = "0") long to,
                                                   @RequestParam(defaultValue = "all") String node,
                                                   @RequestParam(defaultValue = "1") int page,
                                                   @RequestParam(defaultValue = "50") int pageSize) {
        return HttpResponseUtils.success(monitorQueryService.minutes(topic, from, to, node, page, pageSize));
    }

    @GetMapping("/admin/clusters")
    public ResponseVo<Object> clusters() {
        return HttpResponseUtils.success(adminQueryService.clusters(false));
    }

    @PostMapping("/admin/clusters")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "新增Kafka集群")
    public ResponseVo<Map<String, Object>> createCluster(@RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(clusterAdminService.create(body));
    }

    @PutMapping("/admin/clusters/{clusterId}")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "编辑Kafka集群")
    public ResponseVo<Map<String, Object>> updateCluster(@PathVariable String clusterId,
                                                         @RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(clusterAdminService.update(clusterId, body));
    }

    @DeleteMapping("/admin/clusters/{clusterId}")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "删除Kafka集群")
    public ResponseVo<Void> deleteCluster(@PathVariable String clusterId) {
        clusterAdminService.delete(clusterId);
        return HttpResponseUtils.success(null);
    }

    @PostMapping("/admin/clusters/test")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "测试Kafka集群连接", show_param = false)
    public ResponseVo<Map<String, Object>> testCluster(@RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(kafkaAdminService.testConnection(body));
    }

    @GetMapping("/admin/clusters/{clusterId}/snapshot")
    public ResponseVo<Map<String, Object>> snapshot(@PathVariable String clusterId,
                                                    @RequestParam(defaultValue = "false") boolean refresh) {
        return HttpResponseUtils.success(adminQueryService.snapshot(clusterId, refresh));
    }

    @GetMapping("/admin/clusters/{clusterId}/topics")
    public ResponseVo<Map<String, Object>> topics(@PathVariable String clusterId,
                                                  @RequestParam(defaultValue = "") String keyword,
                                                  @RequestParam(defaultValue = "false") boolean onlyUnhealthy,
                                                  @RequestParam(defaultValue = "false") boolean includeInternal,
                                                  @RequestParam(defaultValue = "1") int page,
                                                  @RequestParam(defaultValue = "50") int pageSize) {
        return HttpResponseUtils.success(
            adminQueryService.topics(clusterId, keyword, onlyUnhealthy, includeInternal, page, pageSize));
    }

    @GetMapping("/admin/clusters/{clusterId}/topics/{topic}")
    public ResponseVo<Map<String, Object>> topicDetail(@PathVariable String clusterId, @PathVariable String topic) {
        return HttpResponseUtils.success(adminQueryService.topic(clusterId, topic));
    }

    @GetMapping("/admin/clusters/{clusterId}/groups")
    public ResponseVo<Map<String, Object>> groups(@PathVariable String clusterId,
                                                  @RequestParam(defaultValue = "") String keyword,
                                                  @RequestParam(defaultValue = "") String state,
                                                  @RequestParam(defaultValue = "") String topic,
                                                  @RequestParam(defaultValue = "1") int page,
                                                  @RequestParam(defaultValue = "50") int pageSize) {
        return HttpResponseUtils.success(
            adminQueryService.groups(clusterId, keyword, state, topic, page, pageSize));
    }

    @GetMapping("/admin/clusters/{clusterId}/groups/{group}")
    public ResponseVo<Map<String, Object>> groupDetail(@PathVariable String clusterId, @PathVariable String group,
                                                       @RequestParam(defaultValue = "") String topic) {
        return HttpResponseUtils.success(adminQueryService.group(clusterId, group, topic));
    }

    @GetMapping("/admin/clusters/{clusterId}/consumption/{topic}/partitions")
    public ResponseVo<Map<String, Object>> consumptionPartitions(@PathVariable String clusterId,
                                                                 @PathVariable String topic,
                                                                 @RequestParam(defaultValue = "") String group) {
        return HttpResponseUtils.success(adminQueryService.consumptionPartitions(clusterId, topic, group));
    }

    @GetMapping("/admin/clusters/{clusterId}/consumption/{topic}/trend")
    public ResponseVo<Map<String, Object>> consumptionTrend(@PathVariable String clusterId,
                                                            @PathVariable String topic,
                                                            @RequestParam(defaultValue = "") String group,
                                                            @RequestParam(defaultValue = "0") long from,
                                                            @RequestParam(defaultValue = "0") long to,
                                                            @RequestParam(defaultValue = "") String partitions,
                                                            @RequestParam(defaultValue = "8") int topN,
                                                            @RequestParam(defaultValue = "false") boolean showAll) {
        return HttpResponseUtils.success(
            adminQueryService.trend(clusterId, topic, group, from, to, partitions, topN, showAll));
    }

    @GetMapping("/config")
    public ResponseVo<Map<String, Object>> config() {
        PluginConfig config = configStore.get();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("seedMockOnEmpty", config.seedMockOnEmpty);
        data.put("scanIntervalSec", config.scanIntervalSec);
        data.put("database", databaseView());
        data.put("lag", lagView());
        return HttpResponseUtils.success(data);
    }

    @PutMapping("/config")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("修改采集全局配置")
    public ResponseVo<Map<String, Object>> updateConfig(@RequestBody Map<String, Object> body) {
        PluginConfig config = configStore.get();
        if (body.containsKey("scanIntervalSec")) {
            int interval = intValue(body.get("scanIntervalSec"), config.scanIntervalSec);
            if (!SCAN_INTERVALS.contains(interval)) {
                throw new JarbootException(4001, "扫描间隔只支持 3/5/15/30/60 秒");
            }
            config.scanIntervalSec = interval;
        }
        if (body.containsKey("seedMockOnEmpty")) {
            config.seedMockOnEmpty = Boolean.parseBoolean(String.valueOf(body.get("seedMockOnEmpty")));
        }
        configStore.save(config);
        return config();
    }

    @GetMapping("/directories")
    public ResponseVo<Map<String, Object>> directories() {
        return HttpResponseUtils.success(directoryService.list());
    }

    @PostMapping("/directories")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "新增采集目录", show_param = false)
    public ResponseVo<Map<String, Object>> createDirectory(@RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(directoryService.create(body));
    }

    @PutMapping("/directories/{id}")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "修改采集目录", show_param = false)
    public ResponseVo<Map<String, Object>> updateDirectory(@PathVariable String id,
                                                           @RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(directoryService.update(id, body));
    }

    @DeleteMapping("/directories/{id}")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("删除采集目录")
    public ResponseVo<Void> deleteDirectory(@PathVariable String id) {
        directoryService.delete(id);
        return HttpResponseUtils.success(null);
    }

    @PostMapping("/directories/{id}/enable")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("启停采集目录")
    public ResponseVo<Map<String, Object>> enableDirectory(@PathVariable String id,
                                                           @RequestBody Map<String, Object> body) {
        boolean enabled = Boolean.parseBoolean(String.valueOf(body.getOrDefault("enabled", true)));
        return HttpResponseUtils.success(directoryService.setEnabled(id, enabled));
    }

    /** 连接测试：登录 + 列目录 + 解析最近一个文件，三步都通过才算成功。 */
    @PostMapping("/directories/{id}/test")
    @EnableAuditLog(value = "测试采集目录连接", show_param = false)
    public ResponseVo<Map<String, Object>> testDirectory(@PathVariable String id) {
        return HttpResponseUtils.success(directoryService.test(id));
    }

    @PostMapping("/directories/{id}/sync")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("手动同步采集目录")
    public ResponseVo<Map<String, Object>> syncDirectory(@PathVariable String id) throws Exception {
        return HttpResponseUtils.success(directoryService.sync(id));
    }

    @GetMapping("/stats/sources")
    public ResponseVo<Map<String, Object>> sourceStats() {
        Map<String, Object> data = directoryService.summary();
        data.put("items", directoryService.list().get("items"));
        return HttpResponseUtils.success(data);
    }

    /** 立即重扫全部启用的目录，用于"立即刷新"按钮。 */
    @PostMapping("/stats/refresh")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "立即刷新采集数据", show_param = false)
    public ResponseVo<Map<String, Object>> refreshSources() {
        java.util.List<Map<String, Object>> items = new java.util.ArrayList<>();
        for (PluginConfig.Source source : configStore.get().effectiveSources()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("sourceId", source.id);
            item.put("name", source.name);
            try {
                item.putAll(directoryService.sync(source.id));
            } catch (Exception e) {
                item.put("state", "ERROR");
                item.put("error", e.getMessage());
            }
            items.add(item);
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("items", items);
        data.put("summary", directoryService.summary());
        return HttpResponseUtils.success(data);
    }

    @GetMapping("/config/lag")
    public ResponseVo<Map<String, Object>> lagConfig() {
        Map<String, Object> data = lagScheduler.status();
        data.put("options", lagOptions());
        data.put("capacity", adminQueryService.capacity());
        return HttpResponseUtils.success(data);
    }

    @PutMapping("/config/lag")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("修改Lag采集配置")
    public ResponseVo<Map<String, Object>> updateLag(@RequestBody Map<String, Object> body) {
        PluginConfig config = configStore.get();
        PluginConfig.Lag lag = config.lag;
        if (body.containsKey("intervalSeconds")) {
            int interval = intValue(body.get("intervalSeconds"), lag.intervalSeconds);
            if (LAG_INTERVALS.contains(interval)) {
                lag.intervalSeconds = interval;
            }
        }
        String mode = stringValue(body.get("mode"));
        if (mode != null && "ALL_ACTIVE".equalsIgnoreCase(mode)
            && !"true".equalsIgnoreCase(stringValue(body.get("confirm")))) {
            // ALL_ACTIVE 会按“组 × 分区”放大写入量，超过阈值要求显式确认，不静默截断
            int partitions = distinctPartitions();
            if (CapacityEstimator.allActiveNeedsConfirm(partitions, lag.intervalSeconds)) {
                throw new JarbootException(4005, "开启 ALL_ACTIVE 后 7 天预计写入 " + fmtRows(
                    CapacityEstimator.rowsInWindow(partitions, lag.intervalSeconds, 7))
                    + " 行（超过 1 亿行阈值），请确认后再开启");
            }
        }
        if (mode != null && ("ALL_ACTIVE".equalsIgnoreCase(mode) || "PRIMARY_PER_TOPIC".equalsIgnoreCase(mode))) {
            lag.mode = mode.toUpperCase();
        }
        if (body.containsKey("retentionDays")) {
            lag.retentionDays = Math.max(1, Math.min(90, intValue(body.get("retentionDays"), lag.retentionDays)));
        }
        if (body.containsKey("hourRetentionDays")) {
            lag.hourRetentionDays = Math.max(7, Math.min(3650,
                intValue(body.get("hourRetentionDays"), lag.hourRetentionDays)));
        }
        if (body.containsKey("enabled")) {
            lag.enabled = Boolean.parseBoolean(String.valueOf(body.get("enabled")));
        }
        configStore.save(config);
        lagScheduler.reschedule();
        Map<String, Object> data = lagScheduler.status();
        data.put("options", lagOptions());
        return HttpResponseUtils.success(data);
    }

    @GetMapping("/lag/status")
    public ResponseVo<Map<String, Object>> lagStatus() {
        return HttpResponseUtils.success(lagScheduler.status());
    }

    /** 手动执行一轮采集，用于验证连通性与“立即采集”。 */
    @PostMapping("/lag/collect")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "手动执行Lag采集", show_param = false)
    public ResponseVo<Map<String, Object>> collectLag() {
        return HttpResponseUtils.success(lagScheduler.collectNow());
    }

    @GetMapping("/config/database")
    public ResponseVo<Map<String, Object>> databaseConfig() {
        return HttpResponseUtils.success(databaseView());
    }

    @PutMapping("/config/database")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "修改插件MySQL连接", show_param = false)
    public ResponseVo<Map<String, Object>> updateDatabase(@RequestBody Map<String, Object> body) {
        PluginConfig config = configStore.get();
        PluginConfig.Database db = config.database;
        String oldHost = db.host;
        int oldPort = db.port;
        String oldName = db.name;
        String oldUsername = db.username;
        String oldPassword = db.password;
        if (body.containsKey("host")) db.host = String.valueOf(body.get("host"));
        if (body.containsKey("port")) db.port = intValue(body.get("port"), db.port);
        if (body.containsKey("name")) db.name = String.valueOf(body.get("name"));
        if (body.containsKey("username")) db.username = String.valueOf(body.get("username"));
        String password = stringValue(body.get("password"));
        if (password != null && !password.isEmpty() && !"******".equals(password)) db.password = password;
        configStore.save(config);
        dataSource.connect();
        if (!dataSource.isReady()) {
            String reason = dataSource.lastError();
            db.host = oldHost;
            db.port = oldPort;
            db.name = oldName;
            db.username = oldUsername;
            db.password = oldPassword;
            configStore.save(config);
            dataSource.connect();
            throw new JarbootException(5108, "连接失败，已恢复原配置：" + reason);
        }
        return HttpResponseUtils.success(databaseView());
    }

    @PostMapping("/config/database/test")
    public ResponseVo<Map<String, Object>> testDatabase() {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("connected", dataSource.isReady());
        data.put("message", dataSource.isReady() ? "连接成功" : dataSource.lastError());
        return HttpResponseUtils.success(data);
    }

    @PostMapping("/config/database/rebuild")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "重建插件数据表", show_param = false)
    public ResponseVo<Map<String, Object>> rebuildDatabase() {
        boolean seeded = dataSource.rebuild();
        Map<String, Object> data = databaseView();
        data.put("seeded", seeded);
        return HttpResponseUtils.success(data);
    }

    private Map<String, Object> lagView() {
        PluginConfig.Lag lag = configStore.get().lag;
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("enabled", lag.enabled);
        data.put("intervalSeconds", lag.intervalSeconds);
        data.put("mode", lag.mode);
        data.put("retentionDays", lag.retentionDays);
        data.put("hourRetentionDays", lag.hourRetentionDays);
        return data;
    }

    private Map<String, Object> lagOptions() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("intervals", java.util.Arrays.asList(30, 60, 120, 300));
        options.put("modes", java.util.Arrays.asList("PRIMARY_PER_TOPIC", "ALL_ACTIVE"));
        options.put("retentionDays", java.util.Arrays.asList(3, 7, 14));
        options.put("hourRetentionDays", java.util.Arrays.asList(30, 90, 180));
        return options;
    }

    private Map<String, Object> databaseView() {
        PluginConfig.Database db = configStore.get().database;
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("host", db.host);
        data.put("port", db.port);
        data.put("name", db.name);
        data.put("username", db.username);
        data.put("password", "******");
        data.put("status", dataSource.statusText());
        data.put("path", configStore.path().toString());
        data.put("version", "");
        data.put("schemaVersion", 0);
        data.put("tableCount", 0);
        data.put("pool", dataSource.poolStats());
        if (dataSource.isReady()) {
            try {
                data.put("version", dataSource.jdbc().queryForObject("SELECT VERSION()", String.class));
                Integer schemaVersion = dataSource.jdbc().queryForObject(
                    "SELECT COALESCE(MAX(version), 0) FROM kafka_schema_version", Integer.class);
                data.put("schemaVersion", schemaVersion == null ? 0 : schemaVersion);
                Long tableCount = dataSource.jdbc().queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() "
                        + "AND LEFT(table_name, 6) = 'kafka_'", Long.class);
                data.put("tableCount", tableCount == null ? 0 : tableCount);
            } catch (Exception ignored) {
                // 表尚未初始化时保留默认值，页面仍可展示连接状态
            }
        }
        return data;
    }

    private int intValue(Object value, int fallback) {
        try {
            return value == null ? fallback : Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** 最近一轮实际采集的分区数，用于 ALL_ACTIVE 容量估算（与 status.capacity 口径一致）。 */
    private int distinctPartitions() {
        try {
            Long count = dataSource.jdbc().queryForObject(
                "SELECT COUNT(*) FROM kafka_partition_lag WHERE collect_time = "
                    + "(SELECT MAX(collect_time) FROM kafka_partition_lag)", Long.class);
            return count == null ? 0 : count.intValue();
        } catch (Exception e) {
            return 0;
        }
    }

    private String fmtRows(long rows) {
        if (rows >= 100_000_000L) {
            return String.format("%.1f 亿", rows / 100_000_000.0);
        }
        if (rows >= 10_000L) {
            return String.format("%.1f 万", rows / 10_000.0);
        }
        return String.valueOf(rows);
    }

    private String stringValue(Object value) {
        return value == null ? null : String.valueOf(value);
    }
}
