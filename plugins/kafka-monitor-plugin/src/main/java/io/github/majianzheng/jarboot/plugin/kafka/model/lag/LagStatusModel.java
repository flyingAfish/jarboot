package io.github.majianzheng.jarboot.plugin.kafka.model.lag;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Lag 调度状态。最近一次运行和表统计由 DAO 聚合，保留为动态对象。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class LagStatusModel extends LagConfigModel {
    /** 调度任务是否运行中。 */
    public Boolean running;
    /** 下次执行时间（毫秒时间戳）。 */
    public Long nextRunAt;
    /** 最近执行时间（毫秒时间戳）。 */
    public Long lastRunAt;
    /** 最近小时聚合时间（毫秒时间戳）。 */
    public Long lastAggregateAt;
    /** 最近历史清理时间（毫秒时间戳）。 */
    public Long lastCleanupAt;
    /** 最近一次连接错误。 */
    public String lastError;
    /** 实时写入明细表。 */
    public String writeTable;
    /** 小时聚合表。 */
    public String hourTable;
    /** 最近一次采集结果。 */
    public Object lastRun;
    /** 表容量与统计信息。 */
    public Object table;
    /** 表统计查询错误。 */
    public String tableError;
    /** 实时集群状态。 */
    public Object liveClusters;

    /**
     * 复制 Lag 配置和调度运行状态。
     *
     * @param source 源状态模型
     */
    public void copyStatusFrom(LagStatusModel source) {
        copyConfigFrom(source);
        this.running = source.running;
        this.nextRunAt = source.nextRunAt;
        this.lastRunAt = source.lastRunAt;
        this.lastAggregateAt = source.lastAggregateAt;
        this.lastCleanupAt = source.lastCleanupAt;
        this.lastError = source.lastError;
        this.writeTable = source.writeTable;
        this.hourTable = source.hourTable;
        this.lastRun = source.lastRun;
        this.table = source.table;
        this.tableError = source.tableError;
        this.liveClusters = source.liveClusters;
    }
}
