package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.common.annotation.EnableAuditLog;
import io.github.majianzheng.jarboot.common.annotation.PrivilegeCheck;
import io.github.majianzheng.jarboot.common.pojo.ResponseVo;
import io.github.majianzheng.jarboot.common.utils.HttpResponseUtils;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceListModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceRefreshResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceStatsModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceSummaryModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceSyncResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceTestResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.server.DirectoryService;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * 日志采集目录、连接测试、手动同步和采集源统计接口。
 */
@RestController
@RequestMapping("/api/jarboot/plugin-kafka")
public class IngestController {
    private final DirectoryService directoryService;
    private final PluginConfigStore configStore;

   /** 创建 {@link IngestController} 实例。 */
    public IngestController(DirectoryService directoryService, PluginConfigStore configStore) {
        this.directoryService = directoryService;
        this.configStore = configStore;
    }

    /** 采集目录列表。 */
    @GetMapping("/directories")
    public ResponseVo<SourceListModel> directories() {
        return HttpResponseUtils.success(directoryService.list());
    }

    /** 创建采集目录。 */
    @PostMapping("/directories")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "新增采集目录", show_param = false)
    public ResponseVo<SourceModel> createDirectory(@RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(directoryService.create(body));
    }

    /** updateDirectory 方法。 */
    @PutMapping("/directories/{id}")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "修改采集目录", show_param = false)
    public ResponseVo<SourceModel> updateDirectory(@PathVariable String id,
                                                   @RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(directoryService.update(id, body));
    }

    /** 删除采集目录。 */
    @DeleteMapping("/directories/{id}")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("删除采集目录")
    public ResponseVo<Void> deleteDirectory(@PathVariable String id) {
        directoryService.delete(id);
        return HttpResponseUtils.success(null);
    }

    /** enableDirectory 方法。 */
    @PostMapping("/directories/{id}/enable")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("启停采集目录")
    public ResponseVo<SourceModel> enableDirectory(@PathVariable String id,
                                                   @RequestBody Map<String, Object> body) {
        boolean enabled = Boolean.parseBoolean(String.valueOf(body.getOrDefault("enabled", true)));
        return HttpResponseUtils.success(directoryService.setEnabled(id, enabled));
    }

    /** 连接测试：登录 + 列目录 + 解析最近一个文件，三步都通过才算成功。 */
    @PostMapping("/directories/{id}/test")
    @EnableAuditLog(value = "测试采集目录连接", show_param = false)
    public ResponseVo<SourceTestResultModel> testDirectory(@PathVariable String id) {
        return HttpResponseUtils.success(directoryService.test(id));
    }

    /** 同步采集目录。 */
    @PostMapping("/directories/{id}/sync")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog("手动同步采集目录")
    public ResponseVo<SourceSyncResultModel> syncDirectory(@PathVariable String id) throws Exception {
        return HttpResponseUtils.success(directoryService.sync(id));
    }

    /** 采集源统计数据。 */
    @GetMapping("/stats/sources")
    public ResponseVo<SourceStatsModel> sourceStats() {
        SourceSummaryModel summary = directoryService.summary();
        return HttpResponseUtils.success(SourceStatsModel.of(summary, directoryService.list().items));
    }

    /** 立即重扫全部启用的目录，用于“立即刷新”按钮。 */
    @PostMapping("/stats/refresh")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "立即刷新采集数据", show_param = false)
    public ResponseVo<SourceRefreshResultModel> refreshSources() {
        SourceRefreshResultModel result = new SourceRefreshResultModel();
        for (PluginConfig.Source source : configStore.get().effectiveSources()) {
            try {
                result.items.add(directoryService.sync(source.id));
            } catch (Exception e) {
                SourceSyncResultModel item = new SourceSyncResultModel();
                item.sourceId = source.id;
                item.name = source.name;
                item.state = "ERROR";
                item.error = e.getMessage();
                result.items.add(item);
            }
        }
        result.summary = directoryService.summary();
        return HttpResponseUtils.success(result);
    }
}
