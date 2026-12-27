package io.github.majianzheng.jarboot.plugin.kafka.model.source;

/**
 * 采集目录列表顶部的数量汇总。
 */
public class SourceTotalsModel {
    /** 总数。 */
    public long total;
    /** 是否启用。 */
    public long enabled;
    /** 异常数量。 */
    public long error;

   /** 创建 {@link SourceTotalsModel} 实例。 */
    public SourceTotalsModel() {
    }

   /** 创建 {@link SourceTotalsModel} 实例。 */
    public SourceTotalsModel(long total, long enabled, long error) {
        this.total = total;
        this.enabled = enabled;
        this.error = error;
    }
}
