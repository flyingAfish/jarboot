package io.github.majianzheng.jarboot.plugin.kafka.model.ingest;

/**
 * 旧格式（一行一个 Topic）的增量样本：直接按 {@code minute} 落库，不再做累计差。
 */
public class TopicSample {
    /** Topic 名称。 */
    public String topic;
    /** 统计分钟（毫秒时间戳）。 */
    public long minute;
    /** 生产消息数。 */
    public long produced;
    /** 消费消息数。 */
    public long consumed;
    /** 失败消息数。 */
    public long failed;
    /** 采样间隔（秒）。 */
    public int intervalSec = 60;
}
