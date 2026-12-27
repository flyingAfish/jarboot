package io.github.majianzheng.jarboot.plugin.kafka.model.config;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * 插件 MySQL 配置与当前连接、Schema 状态。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class DatabaseModel {
    /** 主机地址。 */
    public String host;
    /** 端口。 */
    public Integer port;
    /** 名称。 */
    public String name;
    /** 用户名。 */
    public String username;
    /** 密码（接口返回掩码）。 */
    public String password;
    /** 连接状态。 */
    public String status;
    /** 是否连接成功。 */
    public Boolean connected;
    /** 是否需要进入初始化向导。 */
    public Boolean needsSetup;
    /** 最近一次连接错误。 */
    public String lastError;
    /** 配置或数据文件路径。 */
    public String path;
    /** 数据库版本。 */
    public String version;
    /** 数据库 Schema 版本。 */
    public Integer schemaVersion;
    /** 业务表数量。 */
    public Long tableCount;
    /** 连接池运行指标。 */
    public Object pool;

    /**
     * 复制数据库连接、Schema 和连接池状态字段。
     *
     * @param source 源数据库状态模型
     */
    public void copyDatabaseFrom(DatabaseModel source) {
        this.host = source.host;
        this.port = source.port;
        this.name = source.name;
        this.username = source.username;
        this.password = source.password;
        this.status = source.status;
        this.connected = source.connected;
        this.needsSetup = source.needsSetup;
        this.lastError = source.lastError;
        this.path = source.path;
        this.version = source.version;
        this.schemaVersion = source.schemaVersion;
        this.tableCount = source.tableCount;
        this.pool = source.pool;
    }
}
