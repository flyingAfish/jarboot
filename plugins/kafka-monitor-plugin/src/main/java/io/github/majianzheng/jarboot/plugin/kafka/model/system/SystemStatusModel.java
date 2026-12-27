package io.github.majianzheng.jarboot.plugin.kafka.model.system;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.CapacityModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceSummaryModel;

/**
 * 插件首页状态汇总。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SystemStatusModel {
    /** 数据库配置。 */
    public String database;
    /** 集群数量。 */
    public Long clusterCount;
    /** Topic 数量。 */
    public Long topicCount;
    /** 最近分钟写入行数。 */
    public Long minuteRows;
    /** 当前 Lag 记录数。 */
    public Long lagRows;
    /** 最近文件入库时间（毫秒时间戳）。 */
    public Long lastIngestAt;
    /** 容量评估结果。 */
    public CapacityModel capacity;
    /** 采集源汇总。 */
    public SourceSummaryModel sources;
}
