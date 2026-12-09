package io.github.majianzheng.jarboot.plugin.kafka.parse;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一份业务快照：三张 Topic → 当天累计值的 map，加上一个时间戳。
 */
public class Snapshot {
    public long updateTs;
    public String statDate;
    public final Map<String, Long> produceSuccess = new LinkedHashMap<>();
    public final Map<String, Long> consumeSuccess = new LinkedHashMap<>();
    public final Map<String, Long> produceFail = new LinkedHashMap<>();

    public long minuteStart() {
        return updateTs - (updateTs % 60_000L);
    }
}
