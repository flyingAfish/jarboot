package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.common.pojo.ResponseVo;
import io.github.majianzheng.jarboot.common.utils.HttpResponseUtils;
import io.github.majianzheng.jarboot.plugin.kafka.server.MonitorQueryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * 监控首屏、生产消费速率和分钟明细接口。
 *
 * <p>类名保留 Kafka 前缀，避免与 Jarboot 宿主自身的 MonitorController 产生默认 Bean 名冲突。</p>
 */
@RestController
@RequestMapping("/api/jarboot/plugin-kafka")
public class KafkaMonitorStatsController {
    private final MonitorQueryService monitorQueryService;

   /** 创建 {@link KafkaMonitorStatsController} 实例。 */
    public KafkaMonitorStatsController(MonitorQueryService monitorQueryService) {
        this.monitorQueryService = monitorQueryService;
    }

    /** Bootstrap 配置。 */
    @GetMapping("/bootstrap")
    public ResponseVo<Map<String, Object>> bootstrap() {
        return HttpResponseUtils.success(monitorQueryService.bootstrap());
    }

    /** overview 方法。 */
    @GetMapping("/stats/overview")
    public ResponseVo<Map<String, Object>> overview(@RequestParam(defaultValue = "0") long from,
                                                    @RequestParam(defaultValue = "0") long to,
                                                    @RequestParam(defaultValue = "all") String node) {
        return HttpResponseUtils.success(monitorQueryService.overview(from, to, node));
    }

    /** topic 方法。 */
    @GetMapping("/stats/topics/{topic}")
    public ResponseVo<Map<String, Object>> topic(@PathVariable String topic,
                                                 @RequestParam(defaultValue = "0") long from,
                                                 @RequestParam(defaultValue = "0") long to,
                                                 @RequestParam(defaultValue = "all") String node) {
        return HttpResponseUtils.success(monitorQueryService.topic(topic, from, to, node));
    }

    /** minutes 方法。 */
    @GetMapping("/stats/topics/{topic}/minutes")
    public ResponseVo<Map<String, Object>> minutes(@PathVariable String topic,
                                                   @RequestParam(defaultValue = "0") long from,
                                                   @RequestParam(defaultValue = "0") long to,
                                                   @RequestParam(defaultValue = "all") String node,
                                                   @RequestParam(defaultValue = "1") int page,
                                                   @RequestParam(defaultValue = "50") int pageSize) {
        return HttpResponseUtils.success(
            monitorQueryService.minutes(topic, from, to, node, page, pageSize));
    }
}
