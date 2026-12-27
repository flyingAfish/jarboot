package io.github.majianzheng.jarboot.plugin.kafka.model.config;

import io.github.majianzheng.jarboot.plugin.kafka.model.lag.LagConfigModel;

/**
 * 插件全局配置响应。
 */
public class GlobalConfigModel {
    /** 空库时是否写入演示数据。 */
    public boolean seedMockOnEmpty;
    /** 扫描间隔（秒）。 */
    public int scanIntervalSec;
    /** 数据库配置。 */
    public DatabaseModel database;
    /** Lag 采集配置。 */
    public LagConfigModel lag;
}
