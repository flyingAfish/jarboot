package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.common.annotation.EnableAuditLog;
import io.github.majianzheng.jarboot.common.annotation.PrivilegeCheck;
import io.github.majianzheng.jarboot.common.pojo.ResponseVo;
import io.github.majianzheng.jarboot.common.utils.HttpResponseUtils;
import io.github.majianzheng.jarboot.plugin.kafka.server.KafkaAdminService;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Kafka 集群、Topic、消费者组和消费 Lag 只读/配置接口。
 */
@RestController
@RequestMapping("/api/jarboot/plugin-kafka")
public class KafkaAdminController {
    private final KafkaAdminService kafkaAdminService;

   /** 创建 {@link KafkaAdminController} 实例。 */
    public KafkaAdminController(KafkaAdminService kafkaAdminService) {
        this.kafkaAdminService = kafkaAdminService;
    }

    /** 集群列表。 */
    @GetMapping("/admin/clusters")
    public ResponseVo<Object> clusters() {
        return HttpResponseUtils.success(kafkaAdminService.clusters(false));
    }

    /** 创建集群。 */
    @PostMapping("/admin/clusters")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "新增Kafka集群")
    public ResponseVo<Map<String, Object>> createCluster(@RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(kafkaAdminService.create(body));
    }

    /** updateCluster 方法。 */
    @PutMapping("/admin/clusters/{clusterId}")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "编辑Kafka集群")
    public ResponseVo<Map<String, Object>> updateCluster(@PathVariable String clusterId,
                                                         @RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(kafkaAdminService.update(clusterId, body));
    }

    /** 删除集群。 */
    @DeleteMapping("/admin/clusters/{clusterId}")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "删除Kafka集群")
    public ResponseVo<Void> deleteCluster(@PathVariable String clusterId) {
        kafkaAdminService.delete(clusterId);
        return HttpResponseUtils.success(null);
    }

    /** 测试集群。 */
    @PostMapping("/admin/clusters/test")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "测试Kafka集群连接", show_param = false)
    public ResponseVo<Map<String, Object>> testCluster(@RequestBody Map<String, Object> body) {
        return HttpResponseUtils.success(kafkaAdminService.testConnection(body));
    }

    /** snapshot 方法。 */
    @GetMapping("/admin/clusters/{clusterId}/snapshot")
    public ResponseVo<Map<String, Object>> snapshot(@PathVariable String clusterId,
                                                    @RequestParam(defaultValue = "false") boolean refresh) {
        return HttpResponseUtils.success(kafkaAdminService.snapshot(clusterId, refresh));
    }

    /** topics 方法。 */
    @GetMapping("/admin/clusters/{clusterId}/topics")
    public ResponseVo<Map<String, Object>> topics(@PathVariable String clusterId,
                                                  @RequestParam(defaultValue = "") String keyword,
                                                  @RequestParam(defaultValue = "false") boolean onlyUnhealthy,
                                                  @RequestParam(defaultValue = "false") boolean includeInternal,
                                                  @RequestParam(defaultValue = "1") int page,
                                                  @RequestParam(defaultValue = "50") int pageSize) {
        return HttpResponseUtils.success(
            kafkaAdminService.topics(clusterId, keyword, onlyUnhealthy, includeInternal, page, pageSize));
    }

    /** topicDetail 方法。 */
    @GetMapping("/admin/clusters/{clusterId}/topics/{topic}")
    public ResponseVo<Map<String, Object>> topicDetail(@PathVariable String clusterId,
                                                       @PathVariable String topic) {
        return HttpResponseUtils.success(kafkaAdminService.topic(clusterId, topic));
    }

    /** groups 方法。 */
    @GetMapping("/admin/clusters/{clusterId}/groups")
    public ResponseVo<Map<String, Object>> groups(@PathVariable String clusterId,
                                                  @RequestParam(defaultValue = "") String keyword,
                                                  @RequestParam(defaultValue = "") String state,
                                                  @RequestParam(defaultValue = "") String topic,
                                                  @RequestParam(defaultValue = "1") int page,
                                                  @RequestParam(defaultValue = "50") int pageSize) {
        return HttpResponseUtils.success(
            kafkaAdminService.groups(clusterId, keyword, state, topic, page, pageSize));
    }

    /** groupDetail 方法。 */
    @GetMapping("/admin/clusters/{clusterId}/groups/{group}")
    public ResponseVo<Map<String, Object>> groupDetail(@PathVariable String clusterId,
                                                       @PathVariable String group,
                                                       @RequestParam(defaultValue = "") String topic) {
        return HttpResponseUtils.success(kafkaAdminService.group(clusterId, group, topic));
    }

    /** consumptionLatest 方法。 */
    @GetMapping("/admin/clusters/{clusterId}/consumption/latest")
    public ResponseVo<Map<String, Object>> consumptionLatest(@PathVariable String clusterId,
                                                              @RequestParam(defaultValue = "") String topic,
                                                              @RequestParam(defaultValue = "") String group,
                                                              @RequestParam(defaultValue = "2000") int limit) {
        return HttpResponseUtils.success(
            kafkaAdminService.latestConsumption(clusterId, topic, group, limit));
    }

    /** consumptionPartitions 方法。 */
    @GetMapping("/admin/clusters/{clusterId}/consumption/{topic}/partitions")
    public ResponseVo<Map<String, Object>> consumptionPartitions(@PathVariable String clusterId,
                                                                 @PathVariable String topic,
                                                                 @RequestParam(defaultValue = "") String group) {
        return HttpResponseUtils.success(
            kafkaAdminService.consumptionPartitions(clusterId, topic, group));
    }

    /** consumptionTrend 方法。 */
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
            kafkaAdminService.trend(clusterId, topic, group, from, to, partitions, topN, showAll));
    }
}
