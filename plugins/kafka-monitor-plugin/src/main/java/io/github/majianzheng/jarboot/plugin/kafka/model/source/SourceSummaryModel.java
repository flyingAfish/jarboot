package io.github.majianzheng.jarboot.plugin.kafka.model.source;

/**
 * 采集目录运行状态汇总。
 */
public class SourceSummaryModel {
    /** 总数。 */
    public int total;
    /** 启用中的数量。 */
    public int active;
    /** 已暂停数量。 */
    public int paused;
    /** 异常数量。 */
    public int error;
    /** 本次或累计扫描到的文件数。 */
    public int files;
    /** 新增记录数。 */
    public long inserted;
    /** 失败消息数。 */
    public long failed;
    /** 最近一次成功时间（毫秒时间戳）。 */
    public long lastSuccessAt;
    /** 扫描间隔（秒）。 */
    public int scanIntervalSec;
    /** 距最近成功采集的延迟（秒）。 */
    public long delaySeconds;
}
