package io.github.majianzheng.jarboot.plugin.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Kafka 监控插件的 server 侧入口。
 *
 * <p>插件 jar 放入 {@code ${JARBOOT_HOME}/plugins/server/} 后，随 Jarboot Server 的
 * Spring 容器一起启动。前端资源由宿主解包到 {@code fe/kafka-monitor-plugin/}，
 * 页面入口为 {@code /kafka-monitor-plugin/index.html}。</p>
 *
 * <p>当前版本已接入插件独立 MySQL：启动时建表；仅在显式开启种子开关时灌入联调数据，监控统计与
 * Kafka Admin 只读查询都通过 {@code /api/jarboot/plugin-kafka} 提供。真实 Kafka
 * AdminClient / SFTP 采集在后续版本接入。</p>
 */
@Component
public class KafkaMonitorPlugin {
    private static final Logger log = LoggerFactory.getLogger(KafkaMonitorPlugin.class);

    public static final String PLUGIN_ID = "kafka-monitor-plugin";

   /** 创建 {@link KafkaMonitorPlugin} 实例。 */
    public KafkaMonitorPlugin() {
        log.info("[{}] 插件 Bean 已创建", PLUGIN_ID);
    }

    /** 响应事件：：onApplication是否就绪。 */
    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        log.info("[{}] 插件加载完成，页面入口：/{}/index.html", PLUGIN_ID, PLUGIN_ID);
    }
}
