package io.github.majianzheng.jarboot.plugin.kafka.model.lag;

import java.util.List;

/**
 * Lag 配置页可选项。
 */
public class LagOptionsModel {
    /** 可选间隔列表。 */
    public List<Integer> intervals;
    /** 可选采集模式列表。 */
    public List<String> modes;
    /** 可选明细保留天数列表。 */
    public List<Integer> retentionDays;
    /** 可选小时聚合保留天数列表。 */
    public List<Integer> hourRetentionDays;
}
