package io.github.majianzheng.jarboot.plugin.kafka.model.lag;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Lag 配置接口响应：调度状态、页面选项和容量估算保持在同一层。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class LagConfigResponseModel extends LagStatusModel {
    /** 可选项。 */
    public LagOptionsModel options;
    /** 容量评估结果。 */
    public CapacityModel capacity;
}
