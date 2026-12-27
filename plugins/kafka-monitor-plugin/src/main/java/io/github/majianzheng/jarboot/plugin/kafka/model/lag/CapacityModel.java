package io.github.majianzheng.jarboot.plugin.kafka.model.lag;

/**
 * Lag 明细容量和二次确认阈值。
 */
public class CapacityModel {
    /** 分区数量。 */
    public long partitions;
    /** 采集或聚合间隔（秒）。 */
    public int intervalSeconds;
    /** 可选明细保留天数列表。 */
    public int retentionDays;
    /** 当前 Lag 记录数。 */
    public long lagRows;
    /** Lag 小时聚合行数。 */
    public long lagHourRows;
    /** 估算日均新增行数。 */
    public long rowsPerDay;
    /** 保留窗口内估算行数。 */
    public long rowsInWindow;
    /** 容量等级。 */
    public String level;
    /** 告警阈值。 */
    public long warnRows;
    /** 危险阈值。 */
    public long dangerRows;
    /** ALL_ACTIVE 模式二次确认阈值。 */
    public long allActiveConfirmRows;
}
