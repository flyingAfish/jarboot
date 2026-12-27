package io.github.majianzheng.jarboot.plugin.kafka.model.lag;

/**
 * Lag 采集配置。
 */
public class LagConfigModel {
    /** 是否启用。 */
    public boolean enabled;
    /** 采集或聚合间隔（秒）。 */
    public int intervalSeconds;
    /** 采集模式。 */
    public String mode;
    /** 明细保留天数。 */
    public int retentionDays;
    /** 小时聚合数据保留天数。 */
    public int hourRetentionDays;

    /**
     * 复制 Lag 基础配置字段。
     *
     * @param source 源配置模型
     */
    public void copyConfigFrom(LagConfigModel source) {
        this.enabled = source.enabled;
        this.intervalSeconds = source.intervalSeconds;
        this.mode = source.mode;
        this.retentionDays = source.retentionDays;
        this.hourRetentionDays = source.hourRetentionDays;
    }
}
