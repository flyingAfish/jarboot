package io.github.majianzheng.jarboot.plugin.kafka.model.source;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.ArrayList;
import java.util.List;

/**
 * 采集目录连接、读取和解析测试结果。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SourceTestResultModel {
    /** 是否执行成功。 */
    public boolean ok;
    /** 提示信息。 */
    public String message;
    /** 执行步骤记录。 */
    public List<String> steps = new ArrayList<>();
    /** 本次或累计扫描到的文件数。 */
    public Integer files;
    /** 抽样文件路径。 */
    public String samplePath;
    /** 解析出的快照数。 */
    public Integer snapshots;
    /** 解析出的旧格式样本数。 */
    public Integer samples;
    /** 无法解析的坏行数。 */
    public Integer badLines;
    /** 因格式或过滤规则丢弃的 Topic 数。 */
    public Integer droppedTopics;
}
