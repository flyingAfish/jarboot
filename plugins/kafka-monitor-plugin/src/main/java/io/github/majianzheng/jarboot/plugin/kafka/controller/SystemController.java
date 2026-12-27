package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.common.annotation.EnableAuditLog;
import io.github.majianzheng.jarboot.common.annotation.PrivilegeCheck;
import io.github.majianzheng.jarboot.common.pojo.ResponseVo;
import io.github.majianzheng.jarboot.common.utils.HttpResponseUtils;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.GlobalConfigModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.system.SystemStatusModel;
import io.github.majianzheng.jarboot.plugin.kafka.server.DirectoryService;
import io.github.majianzheng.jarboot.plugin.kafka.server.KafkaAdminService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.Set;

/**
 * 插件总览状态和全局采集配置接口。
 */
@RestController
@RequestMapping("/api/jarboot/plugin-kafka")
public class SystemController {
    private static final Set<Integer> SCAN_INTERVALS = Set.of(3, 5, 15, 30, 60);

    private final KafkaAdminService kafkaAdminService;
    private final DirectoryService directoryService;
    private final PluginConfigStore configStore;
    private final ConfigViewAssembler views;

    /** SystemController 方法。 */
    public SystemController(KafkaAdminService kafkaAdminService,
                            DirectoryService directoryService,
                            PluginConfigStore configStore,
                            ConfigViewAssembler views) {
        this.kafkaAdminService = kafkaAdminService;
        this.directoryService = directoryService;
        this.configStore = configStore;
        this.views = views;
    }

    /** 状态。 */
    @GetMapping("/status")
    public ResponseVo<SystemStatusModel> status() {
        SystemStatusModel data = kafkaAdminService.status();
        data.sources = directoryService.summary();
        return HttpResponseUtils.success(data);
    }

    /** 配置。 */
    @GetMapping("/config")
    public ResponseVo<GlobalConfigModel> config() {
        PluginConfig config = configStore.get();
        GlobalConfigModel data = new GlobalConfigModel();
        data.seedMockOnEmpty = config.seedMockOnEmpty;
        data.scanIntervalSec = config.scanIntervalSec;
        data.database = views.databaseView();
        data.lag = views.lagView();
        return HttpResponseUtils.success(data);
    }

    /** 更新配置。 */
    @PutMapping("/config")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("修改采集全局配置")
    public ResponseVo<GlobalConfigModel> updateConfig(@RequestBody Map<String, Object> body) {
        PluginConfig config = configStore.get();
        if (body.containsKey("scanIntervalSec")) {
            int interval = views.intValue(body.get("scanIntervalSec"), config.scanIntervalSec);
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
}
