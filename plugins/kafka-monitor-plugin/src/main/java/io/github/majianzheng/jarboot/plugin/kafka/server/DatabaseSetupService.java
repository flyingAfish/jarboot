package io.github.majianzheng.jarboot.plugin.kafka.server;


import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import io.github.majianzheng.jarboot.plugin.kafka.dao.DatabaseAdminDao;
import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseInitializeResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseTestResultModel;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;

/**
 * 首次接入 MySQL 的临时连接、建库与初始化编排。
 *
 * <p>与日常连接池分开：表单测试不保存配置；创建数据库使用不指定库名的管理连接；
 * 目标库连通后才写入 config.json，最后交给 {@link KafkaDataSourceProvider} 建连接池和表结构。</p>
 */
@Component
public class DatabaseSetupService {
    /** 只允许常见数据库标识符字符，并通过反引号包裹，避免把库名拼接到 DDL 时产生注入风险。 */
    private static final Pattern DATABASE_NAME_PATTERN = Pattern.compile("^[A-Za-z0-9_$-]{1,64}$");
    private static final String DEFAULT_CHARSET = "utf8mb4";
    private static final String DEFAULT_COLLATION = "utf8mb4_bin";
    private static final String MASKED_PASSWORD = "******";

    private final PluginConfigStore configStore;
    private final KafkaDataSourceProvider dataSource;
    private final DatabaseAdminDao databaseAdminDao;

    /** DatabaseSetupService 方法。 */
    public DatabaseSetupService(PluginConfigStore configStore, KafkaDataSourceProvider dataSource,
                                DatabaseAdminDao databaseAdminDao) {
        this.configStore = configStore;
        this.dataSource = dataSource;
        this.databaseAdminDao = databaseAdminDao;
    }

    /** 使用页面表单测试 MySQL 服务连接；密码为掩码或空时回退到已保存密码。 */
    public DatabaseTestResultModel testForm(Map<String, Object> body) {
        PluginConfig.Database candidate = prepareCandidate(body);
        String password = resolvePassword(body, candidate);
        try {
            return ping(candidate, password);
        } catch (Exception e) {
            return DatabaseTestResultModel.fail(rootMessage(e));
        }
    }

    /**
     * 创建数据库（可选）、保存连接配置并执行幂等建表。
     *
     * @param createDatabase true 时先执行 CREATE DATABASE IF NOT EXISTS；false 时要求库已由 DBA 创建。
     */
    public DatabaseInitializeResultModel initialize(Map<String, Object> body, boolean createDatabase) {
        PluginConfig.Database candidate = prepareCandidate(body);
        String password = resolvePassword(body, candidate);

        DatabaseTestResultModel ping;
        try {
            ping = ping(candidate, password);
        } catch (Exception e) {
            throw new JarbootException(5108, "MySQL 服务连接失败，配置未保存：" + rootMessage(e));
        }
        if (!ping.connected) {
            throw new JarbootException(5108, "MySQL 服务连接失败，配置未保存：" + ping.message);
        }

        if (createDatabase) {
            createDatabaseIfNeeded(candidate, password);
        }

        // 保存前再验证目标库，避免库不存在或账号无目标库权限时覆盖当前可用配置。
        try (Connection ignored = openDatabaseConnection(candidate, password)) {
            // 仅验证连接，关闭后由连接池重新建立。
        } catch (Exception e) {
            String prefix = createDatabase
                ? "数据库已尝试创建，但无法连接到目标库，配置未保存："
                : "目标数据库不存在或无访问权限，配置未保存；可由 DBA 建库后选择“仅初始化表”：";
            throw new JarbootException(5108, prefix + rootMessage(e));
        }

        PluginConfig config = configStore.get();
        PluginConfig.Database stored = config.database;
        stored.host = candidate.host;
        stored.port = candidate.port;
        stored.name = candidate.name;
        stored.username = candidate.username;
        // 保存时 PluginConfigStore 会识别明文并加密；已是 AES: 密文时不会重复加密。
        stored.password = password;
        if (isBlank(stored.params)) {
            stored.params = candidate.params;
        }
        configStore.save(config);

        dataSource.connect();
        if (!dataSource.isReady()) {
            throw new JarbootException(5109,
                "数据库连接配置已保存，但插件表初始化失败：" + dataSource.lastError());
        }

        return DatabaseInitializeResultModel.created(createDatabase,
            createDatabase ? "数据库与插件表初始化完成" : "插件表初始化完成");
    }

    /** ping。 */
    private DatabaseTestResultModel ping(PluginConfig.Database db, String password) throws SQLException {
        try (Connection connection = openServerConnection(db, password)) {
            String version = connection.getMetaData().getDatabaseProductVersion();
            boolean databaseExists = databaseExistsQuietly(connection, db.name);
            String message = "连接成功，MySQL " + version + "；数据库 " + db.name
                + (databaseExists ? " 已存在" : " 不存在");
            return DatabaseTestResultModel.ok(version, databaseExists, message);
        }
    }

    /** 数据库是否存在Quietly。 */
    private boolean databaseExistsQuietly(Connection connection, String databaseName) {
        try {
            return databaseAdminDao.databaseExists(connection, databaseName);
        } catch (SQLException e) {
            // 部分受限账号可能看不到 information_schema 中的其他库；目标库连接验证会给出最终结果。
            return false;
        }
    }

    /** 创建数据库IfNeeded。 */
    private void createDatabaseIfNeeded(PluginConfig.Database db, String password) {
        try (Connection connection = openServerConnection(db, password)) {
            databaseAdminDao.createDatabase(connection, db.name, DEFAULT_CHARSET, DEFAULT_COLLATION);
        } catch (Exception e) {
            throw new JarbootException(5108, "创建数据库失败（需要 CREATE 权限，或由 DBA 预先建库）："
                + rootMessage(e));
        }
    }

    /** 打开ServerConnection。 */
    private Connection openServerConnection(PluginConfig.Database db, String password) throws SQLException {
        return DriverManager.getConnection(serverUrl(db), connectionProperties(db, password));
    }

    /** 打开数据库Connection。 */
    private Connection openDatabaseConnection(PluginConfig.Database db, String password) throws SQLException {
        return DriverManager.getConnection(db.jdbcUrl(), connectionProperties(db, password));
    }

    /** connection配置属性。 */
    private Properties connectionProperties(PluginConfig.Database db, String password) {
        Properties properties = new Properties();
        properties.setProperty("user", db.username);
        properties.setProperty("password", password == null ? "" : password);
        properties.setProperty("connectTimeout", "10000");
        properties.setProperty("socketTimeout", "20000");
        return properties;
    }

    /** serverUrl。 */
    private String serverUrl(PluginConfig.Database db) {
        String params = db.params == null ? "" : db.params.trim();
        if (!params.isEmpty() && params.charAt(0) != '?') {
            params = "?" + params;
        }
        return "jdbc:mysql://" + db.host + ":" + db.port + "/" + params;
    }

    /** prepareCandidate。 */
    private PluginConfig.Database prepareCandidate(Map<String, Object> body) {
        PluginConfig.Database current = configStore.get().database;
        PluginConfig.Database candidate = new PluginConfig.Database();
        candidate.host = current.host;
        candidate.port = current.port;
        candidate.name = current.name;
        candidate.username = current.username;
        candidate.params = current.params;

        if (body != null) {
            if (body.containsKey("host")) {
                candidate.host = trimmedString(body.get("host"));
            }
            if (body.containsKey("port")) {
                candidate.port = parsePort(body.get("port"), current.port);
            }
            if (body.containsKey("name")) {
                candidate.name = trimmedString(body.get("name"));
            }
            if (body.containsKey("username")) {
                candidate.username = trimmedString(body.get("username"));
            }
            if (body.containsKey("params")) {
                String params = trimmedString(body.get("params"));
                if (!isBlank(params)) {
                    candidate.params = params;
                }
            }
        }

        if (isBlank(candidate.host)) {
            throw new JarbootException(4000, "MySQL 主机不能为空");
        }
        if (candidate.port < 1 || candidate.port > 65535) {
            throw new JarbootException(4000, "MySQL 端口必须在 1-65535 之间");
        }
        if (isBlank(candidate.name) || !DATABASE_NAME_PATTERN.matcher(candidate.name).matches()) {
            throw new JarbootException(4000, "数据库名仅支持 1-64 位字母、数字、下划线、中划线或 $");
        }
        if (isBlank(candidate.username)) {
            throw new JarbootException(4000, "MySQL 用户名不能为空");
        }
        try {
            Class.forName("com.mysql.cj.jdbc.Driver");
        } catch (ClassNotFoundException e) {
            throw new JarbootException(5107, "MySQL 驱动不存在：" + rootMessage(e));
        }
        return candidate;
    }

    /** resolve密码。 */
    private String resolvePassword(Map<String, Object> body, PluginConfig.Database candidate) {
        String requested = body == null ? null : trimmedString(body.get("password"));
        if (!isBlank(requested) && !MASKED_PASSWORD.equals(requested)) {
            return requested;
        }
        try {
            String saved = configStore.plainPassword();
            return saved == null ? "" : saved;
        } catch (Exception e) {
            throw new JarbootException(5107, "已保存的数据库密码无法解密，请重新输入密码：" + rootMessage(e));
        }
    }

    /** 解析Port。 */
    private int parsePort(Object value, int fallback) {
        if (value == null || String.valueOf(value).trim().isEmpty()) {
            return fallback;
        }
        try {
            int port = Integer.parseInt(String.valueOf(value).trim());
            if (port < 1 || port > 65535) {
                throw new NumberFormatException("port out of range");
            }
            return port;
        } catch (NumberFormatException e) {
            throw new JarbootException(4000, "MySQL 端口必须是 1-65535 的数字");
        }
    }

    /** trimmedString。 */
    private String trimmedString(Object value) {
        return value == null ? null : String.valueOf(value).trim();
    }

    /** isBlank。 */
    private boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    /** rootMessage。 */
    private String rootMessage(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        String message = current.getMessage();
        if (isBlank(message)) {
            return current.getClass().getSimpleName();
        }
        return message;
    }
}
