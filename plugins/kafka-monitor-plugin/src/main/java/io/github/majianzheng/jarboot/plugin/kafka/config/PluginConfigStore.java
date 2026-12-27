package io.github.majianzheng.jarboot.plugin.kafka.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.github.majianzheng.jarboot.api.constant.CommonConst;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * 配置读取与持久化。密码字段以 {@code AES:} 前缀保存，接口层只返回掩码。
 *
 * <p>凭据只使用 {@code config.json}：加载时读取密文，连接/采集时在内存中解密；
 * AES 密钥由插件自己在首次启动时生成并写入 {@code security.aesKey}，
 * 不再依赖 Jarboot 的 {@code .cache/secretKey16}，因此不会因为外部密钥轮换而失效。</p>
 */
@Component
public class PluginConfigStore {
    /** log。 */
    private static final Logger log = LoggerFactory.getLogger(PluginConfigStore.class);
    /** CONFIG DIR。 */
    private static final String CONFIG_DIR = "conf/kafka-monitor";
    /** CONFIG FILE。 */
    private static final String CONFIG_FILE = "config.json";

    /** mapper。 */
    private final ObjectMapper mapper = new ObjectMapper()
        // 旧版本写入过派生字段（如 local），反序列化时忽略未知字段，避免整份配置读失败退回默认值
        .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
        .enable(SerializationFeature.INDENT_OUTPUT);
    /** config Path。 */
    private final Path configPath;
    /** config。 */
    private volatile PluginConfig config;

   /** 创建 {@link PluginConfigStore} 实例。 */
    public PluginConfigStore() {
        this.configPath = resolveConfigPath();
        this.config = load();
    }

    /** 获取。 */
    public PluginConfig get() {
        return config;
    }

    /** reload。 */
    public synchronized PluginConfig reload() {
        this.config = load();
        return config;
    }

    /** 保存。 */
    public synchronized void save(PluginConfig next) {
        try {
            Files.createDirectories(configPath.getParent());
            ensureKey(next);
            encryptCredentials(next);
            Path temp = configPath.resolveSibling(CONFIG_FILE + ".tmp");
            mapper.writeValue(temp.toFile(), next);
            Files.move(temp, configPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            this.config = next;
        } catch (Exception e) {
            log.warn("[kafka-monitor-plugin] 保存配置失败: {}", e.getMessage());
        }
    }

    /** 目录密码/私钥口令按需解密；兼容历史明文配置。 */
    public String decrypt(String value) {
        return CredentialCipher.decrypt(value, keyOf(config));
    }

    /** 集群等数据库内凭据写入前统一走 AES，保证库里不落明文。 */
    public String encrypt(String value) {
        return CredentialCipher.encrypt(value, keyOf(config));
    }

    /** 数据库密码只在连接 MySQL 时于内存中解密，不写回日志或接口。 */
    public String plainPassword() {
        return CredentialCipher.decrypt(config.database.password, keyOf(config));
    }

    /** 路径。 */
    public Path path() {
        return configPath;
    }

    /** 密钥Of。 */
    private String keyOf(PluginConfig target) {
        if (target == null || target.security == null || target.security.aesKey == null
            || target.security.aesKey.isEmpty()) {
            throw new IllegalStateException("config.json 缺少 security.aesKey，无法解密凭据");
        }
        return target.security.aesKey;
    }

    /** ensure密钥。 */
    private void ensureKey(PluginConfig target) {
        if (null == target.security) {
            target.security = new PluginConfig.Security();
        }
        if (target.security.aesKey == null || target.security.aesKey.isEmpty()) {
            target.security.aesKey = CredentialCipher.randomKey();
            log.info("[kafka-monitor-plugin] 已生成插件 AES 密钥并写入 config.json");
        }
    }

    /** 加密Credentials。 */
    private void encryptCredentials(PluginConfig target) {
        String key = keyOf(target);
        if (null != target.database) {
            target.database.password = CredentialCipher.encrypt(target.database.password, key);
        }
        if (null != target.sources) {
            for (PluginConfig.Source source : target.sources) {
                source.password = CredentialCipher.encrypt(source.password, key);
                source.privateKeyPassphrase = CredentialCipher.encrypt(source.privateKeyPassphrase, key);
            }
        }
    }

    /** 加载。 */
    private PluginConfig load() {
        PluginConfig result = new PluginConfig();
        boolean keyGenerated = false;
        if (Files.isRegularFile(configPath)) {
            try {
                result = mapper.readValue(configPath.toFile(), PluginConfig.class);
                if (null == result.database) {
                    result.database = new PluginConfig.Database();
                }
                if (null == result.lag) {
                    result.lag = new PluginConfig.Lag();
                }
                if (null == result.sources) {
                    result.sources = new java.util.ArrayList<>();
                }
            } catch (Exception e) {
                log.warn("[kafka-monitor-plugin] 读取配置失败，使用默认值: {}", e.getMessage());
                result = new PluginConfig();
            }
        }
        if (null == result.security) {
            result.security = new PluginConfig.Security();
        }
        if (result.security.aesKey == null || result.security.aesKey.isEmpty()) {
            result.security.aesKey = CredentialCipher.randomKey();
            keyGenerated = true;
            log.info("[kafka-monitor-plugin] 已生成插件 AES 密钥并写入 config.json");
        }
        applyEnvironment(result);
        if (!Files.isRegularFile(configPath) || keyGenerated) {
            save(result);
        }
        return result;
    }

    /** 应用参数Environment。 */
    private void applyEnvironment(PluginConfig target) {
        PluginConfig.Database db = target.database;
        db.host = env("KAFKA_MONITOR_DB_HOST", db.host);
        db.port = intEnv("KAFKA_MONITOR_DB_PORT", db.port);
        db.name = env("KAFKA_MONITOR_DB_NAME", db.name);
        db.username = env("KAFKA_MONITOR_DB_USER", db.username);
        // 数据库密码只以 config.json 为准，不再接受环境变量覆盖，避免出现第二个配置来源
        db.params = env("KAFKA_MONITOR_DB_PARAMS", db.params);
        target.seedMockOnEmpty = booleanEnv("KAFKA_MONITOR_SEED_MOCK", target.seedMockOnEmpty);
    }

    /** resolve配置路径。 */
    private Path resolveConfigPath() {
        String home = System.getProperty(CommonConst.JARBOOT_HOME);
        if (home == null || home.isBlank()) {
            home = System.getenv(CommonConst.JARBOOT_HOME);
        }
        if (home == null || home.isBlank()) {
            home = System.getProperty("user.dir", ".");
        }
        return new File(home, CONFIG_DIR).toPath().resolve(CONFIG_FILE);
    }

    /** env。 */
    private String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }

    /** 整数Env。 */
    private int intEnv(String name, int fallback) {
        try {
            String value = System.getenv(name);
            return null == value || value.isEmpty() ? fallback : Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** booleanEnv。 */
    private boolean booleanEnv(String name, boolean fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : Boolean.parseBoolean(value);
    }
}
