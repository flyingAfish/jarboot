package io.github.majianzheng.jarboot.plugin.kafka.model.source;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * 单个目录手动同步或立即刷新后的本轮结果。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SourceSyncResultModel {
    /** 采集源 ID。 */
    public String sourceId;
    /** 名称。 */
    public String name;
    /** 运行状态。 */
    public String state;
    /** 本次或累计扫描到的文件数。 */
    public Integer files;
    /** 新增记录数。 */
    public Long inserted;
    /** 失败消息数。 */
    public Long failed;
    /** 异常数量。 */
    public String error;
}
