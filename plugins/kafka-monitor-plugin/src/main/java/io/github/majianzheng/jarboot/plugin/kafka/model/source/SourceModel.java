package io.github.majianzheng.jarboot.plugin.kafka.model.source;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;

/**
 * 采集目录配置与当前扫描状态的接口模型。
 *
 * <p>密码和私钥口令只返回掩码；运行态字段为空时不序列化，保持未扫描目录的响应简洁。</p>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SourceModel {
    /** 唯一标识。 */
    public String id;
    /** 名称。 */
    public String name;
    /** 类型。 */
    public String type;
    /** 是否启用。 */
    public boolean enabled;
    /** 采集节点标识。 */
    public String nodeId;
    /** 主机地址。 */
    public String host;
    /** 端口。 */
    public Integer port;
    /** 用户名。 */
    public String username;
    /** 认证方式。 */
    public String authType;
    /** 密码（接口返回掩码）。 */
    public String password;
    /** 私钥文件路径。 */
    public String privateKeyPath;
    /** 私钥口令（接口返回掩码）。 */
    public String privateKeyPassphrase;
    /** 远端采集目录。 */
    public String remoteDir;
    /** 文件名匹配表达式。 */
    public String glob;
    /** 是否递归扫描子目录。 */
    public Boolean recursive;
    /** 文件格式。 */
    public String format;
    /** 计数器模式。 */
    public String counterMode;
    /** 扫描间隔（秒）。 */
    public Integer scanIntervalSec;
    /** 实际生效的扫描间隔（秒）。 */
    public Integer effectiveInterval;
    /** SSH 主机密钥校验策略。 */
    public String hostKeyCheck;
    /** known_hosts 文件路径。 */
    public String knownHostsPath;

    /** 运行状态。 */
    public String state;
    /** 最近一次扫描开始时间（毫秒时间戳）。 */
    public Long lastScanAt;
    /** 最近一次成功时间（毫秒时间戳）。 */
    public Long lastSuccessAt;
    /** 本次或累计扫描到的文件数。 */
    public Integer files;
    /** 最近处理的文件路径。 */
    public String lastFile;
    /** 新增记录数。 */
    public Long inserted;
    /** 失败消息数。 */
    public Long failed;
    /** 跳过记录数。 */
    public Integer skipped;
    /** 最近一次扫描或同步错误信息。 */
    public String error;
    /** 最近一次执行耗时（毫秒）。 */
    public Long durationMs;
    /** 面向页面的采集位置描述。 */
    public String describe;

    /** 从...转换。 */
    public static SourceModel from(PluginConfig.Source source, int effectiveInterval, String mask) {
        SourceModel model = new SourceModel();
        model.id = source.id;
        model.name = source.name;
        model.type = source.type;
        model.enabled = source.enabled;
        model.nodeId = source.nodeId;
        model.host = source.host;
        model.port = source.port;
        model.username = source.username;
        model.authType = source.authType;
        model.password = masked(source.password, mask);
        model.privateKeyPath = source.privateKeyPath;
        model.privateKeyPassphrase = masked(source.privateKeyPassphrase, mask);
        model.remoteDir = source.remoteDir;
        model.glob = source.glob;
        model.recursive = source.recursive;
        model.format = source.format;
        model.counterMode = source.counterMode;
        model.scanIntervalSec = source.scanIntervalSec;
        model.effectiveInterval = effectiveInterval;
        model.hostKeyCheck = source.hostKeyCheck;
        model.knownHostsPath = source.knownHostsPath;
        model.state = source.enabled ? "IDLE" : "DISABLED";
        model.describe = source.isLocal()
            ? "本地目录 " + source.remoteDir
            : "SFTP " + source.username + "@" + source.host + ":" + source.port + source.remoteDir;
        return model;
    }

    /** masked。 */
    private static String masked(String value, String mask) {
        return value == null || value.isEmpty() ? "" : mask;
    }
}
