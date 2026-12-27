package io.github.majianzheng.jarboot.plugin.kafka.model.ingest;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一份业务快照：三张 Topic → 当天累计值的 map，加上一个时间戳。
 */
public class Snapshot {
    /** 快照更新时间（毫秒时间戳）。 */
    public long updateTs;
    /** 统计日期。 */
    public String statDate;
    /** 生产成功计数。 */
    public final Map<String, Long> produceSuccess = new LinkedHashMap<>();
    /** 消费成功计数。 */
    public final Map<String, Long> consumeSuccess = new LinkedHashMap<>();
    /** 生产失败计数。 */
    public final Map<String, Long> produceFail = new LinkedHashMap<>();

    /** minute启动。 */
    public long minuteStart() {
        return updateTs - (updateTs % 60_000L);
    }
}
