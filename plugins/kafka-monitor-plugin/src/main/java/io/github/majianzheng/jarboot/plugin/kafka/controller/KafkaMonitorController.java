package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.common.pojo.ResponseVo;
import io.github.majianzheng.jarboot.common.utils.HttpResponseUtils;
import io.github.majianzheng.jarboot.plugin.kafka.admin.KafkaAdminService;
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
 * <p>当前阶段数据来自插件 MySQL（mock 种子）；Kafka AdminClient 的真实接入放在后续版本。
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

    public KafkaMonitorController(MonitorQueryService monitorQueryService, AdminQueryService adminQueryService,
                                  ClusterAdminService clusterAdminService, KafkaDataSourceProvider dataSource,
                                  PluginConfigStore configStore, KafkaAdminService kafkaAdminService) {
        this.monitorQueryService = monitorQueryService;
        this.adminQueryService = adminQueryService;
        this.clusterAdminService = clusterAdminService;
        this.dataSource = dataSource;
        this.configStore = configStore;
        this.kafkaAdminService = kafkaAdminService;
    }

    @GetMapping("/bootstrap")
    public ResponseVo<Map<String, Object>> bootstrap() {
        return HttpResponseUtils.success(monitorQueryService.bootstrap());
    }

    @GetMapping("/status")
    public ResponseVo<Map<String, Object>> status() {
        return HttpResponseUtils.success(adminQueryService.status());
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
    public ResponseVo<Map<String, Object>> createCluster(@RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(clusterAdminService.create(body));
    }

    @PutMapping("/admin/clusters/{clusterId}")
    public ResponseVo<Map<String, Object>> updateCluster(@PathVariable String clusterId,
                                                         @RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(clusterAdminService.update(clusterId, body));
    }

    @DeleteMapping("/admin/clusters/{clusterId}")
    public ResponseVo<Void> deleteCluster(@PathVariable String clusterId) {
        clusterAdminService.delete(clusterId);
        return HttpResponseUtils.success(null);
    }

    @PostMapping("/admin/clusters/test")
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
        data.put("database", databaseView());
        return HttpResponseUtils.success(data);
    }

    @GetMapping("/config/database")
    public ResponseVo<Map<String, Object>> databaseConfig() {
        return HttpResponseUtils.success(databaseView());
    }

    @PutMapping("/config/database")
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
    public ResponseVo<Map<String, Object>> rebuildDatabase() {
        boolean seeded = dataSource.rebuild();
        Map<String, Object> data = databaseView();
        data.put("seeded", seeded);
        return HttpResponseUtils.success(data);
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

    private String stringValue(Object value) {
        return value == null ? null : String.valueOf(value);
    }
}
