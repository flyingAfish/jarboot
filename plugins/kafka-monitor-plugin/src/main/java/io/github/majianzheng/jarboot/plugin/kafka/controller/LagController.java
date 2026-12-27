package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.common.annotation.EnableAuditLog;
import io.github.majianzheng.jarboot.common.annotation.PrivilegeCheck;
import io.github.majianzheng.jarboot.common.pojo.ResponseVo;
import io.github.majianzheng.jarboot.common.utils.HttpResponseUtils;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.LagConfigResponseModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.LagStatusModel;
import io.github.majianzheng.jarboot.plugin.kafka.server.KafkaAdminService;
import io.github.majianzheng.jarboot.plugin.kafka.server.LagScheduler;
import io.github.majianzheng.jarboot.plugin.kafka.utils.CapacityEstimator;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.Set;

/**
 * Lag 采集状态、手动采集和采集参数配置接口。
 */
@RestController
@RequestMapping("/api/jarboot/plugin-kafka")
public class LagController {
    private static final Set<Integer> LAG_INTERVALS = Set.of(30, 60, 120, 300);

    private final LagScheduler lagScheduler;
    private final KafkaAdminService kafkaAdminService;
    private final PluginConfigStore configStore;
    private final ConfigViewAssembler views;

    /** LagController 方法。 */
    public LagController(LagScheduler lagScheduler, KafkaAdminService kafkaAdminService,
                         PluginConfigStore configStore, ConfigViewAssembler views) {
        this.lagScheduler = lagScheduler;
        this.kafkaAdminService = kafkaAdminService;
        this.configStore = configStore;
        this.views = views;
    }

    /** Lag配置。 */
    @GetMapping("/config/lag")
    public ResponseVo<LagConfigResponseModel> lagConfig() {
        LagConfigResponseModel data = toConfigResponse(lagScheduler.status());
        data.options = views.lagOptions();
        data.capacity = kafkaAdminService.capacity();
        return HttpResponseUtils.success(data);
    }

    /** 更新Lag。 */
    @PutMapping("/config/lag")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("修改Lag采集配置")
    public ResponseVo<LagConfigResponseModel> updateLag(@RequestBody Map<String, Object> body) {
        PluginConfig config = configStore.get();
        PluginConfig.Lag lag = config.lag;
        if (body.containsKey("intervalSeconds")) {
            int interval = views.intValue(body.get("intervalSeconds"), lag.intervalSeconds);
            if (LAG_INTERVALS.contains(interval)) {
                lag.intervalSeconds = interval;
            }
        }
        String mode = views.stringValue(body.get("mode"));
        if (mode != null && "ALL_ACTIVE".equalsIgnoreCase(mode)
            && !"true".equalsIgnoreCase(views.stringValue(body.get("confirm")))) {
            // ALL_ACTIVE 会按“组 × 分区”放大写入量，超过阈值要求显式确认，不静默截断
            int partitions = views.distinctPartitions();
            if (CapacityEstimator.allActiveNeedsConfirm(partitions, lag.intervalSeconds)) {
                throw new JarbootException(4005, "开启 ALL_ACTIVE 后 7 天预计写入 " + views.formatRows(
                    CapacityEstimator.rowsInWindow(partitions, lag.intervalSeconds, 7))
                    + " 行（超过 1 亿行阈值），请确认后再开启");
            }
        }
        if (mode != null
            && ("ALL_ACTIVE".equalsIgnoreCase(mode) || "PRIMARY_PER_TOPIC".equalsIgnoreCase(mode))) {
            lag.mode = mode.toUpperCase();
        }
        if (body.containsKey("retentionDays")) {
            lag.retentionDays = Math.max(1, Math.min(90,
                views.intValue(body.get("retentionDays"), lag.retentionDays)));
        }
        if (body.containsKey("hourRetentionDays")) {
            lag.hourRetentionDays = Math.max(7, Math.min(3650,
                views.intValue(body.get("hourRetentionDays"), lag.hourRetentionDays)));
        }
        if (body.containsKey("enabled")) {
            lag.enabled = Boolean.parseBoolean(String.valueOf(body.get("enabled")));
        }
        configStore.save(config);
        lagScheduler.reschedule();
        LagConfigResponseModel data = toConfigResponse(lagScheduler.status());
        data.options = views.lagOptions();
        return HttpResponseUtils.success(data);
    }

    /** Lag状态。 */
    @GetMapping("/lag/status")
    public ResponseVo<LagStatusModel> lagStatus() {
        return HttpResponseUtils.success(lagScheduler.status());
    }

    /** 手动执行一轮采集，用于验证连通性与“立即采集”。 */
    @PostMapping("/lag/collect")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "手动执行Lag采集", show_param = false)
    public ResponseVo<Map<String, Object>> collectLag() {
        return HttpResponseUtils.success(lagScheduler.collectNow());
    }

    /** 转换为：转换为配置响应。 */
    private LagConfigResponseModel toConfigResponse(LagStatusModel status) {
        LagConfigResponseModel response = new LagConfigResponseModel();
        response.copyStatusFrom(status);
        return response;
    }
}
