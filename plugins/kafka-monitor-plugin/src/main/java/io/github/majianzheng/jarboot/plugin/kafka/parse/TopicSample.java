package io.github.majianzheng.jarboot.plugin.kafka.parse;

/**
 * 旧格式（一行一个 Topic）的增量样本：直接按 {@code minute} 落库，不再做累计差。
 */
public class TopicSample {
    public String topic;
    public long minute;
    public long produced;
    public long consumed;
    public long failed;
    public int intervalSec = 60;
}
