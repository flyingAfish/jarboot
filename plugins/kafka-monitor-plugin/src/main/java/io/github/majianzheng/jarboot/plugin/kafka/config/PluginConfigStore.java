package io.github.majianzheng.jarboot.plugin.kafka.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.github.majianzheng.jarboot.api.constant.CommonConst;
import io.github.majianzheng.jarboot.common.utils.AesUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * 配置读取与持久化。密码字段以 {@code AES:} 前缀保存，接口层只返回掩码。
 */
@Component
public class PluginConfigStore {
    private static final Logger log = LoggerFactory.getLogger(PluginConfigStore.class);
    private static final String AES_PREFIX = "AES:";
    private static final String CONFIG_DIR = "conf/kafka-monitor";
    private static final String CONFIG_FILE = "config.json";

    private final ObjectMapper mapper = new ObjectMapper()
        // 旧版本写入过派生字段（如 local），反序列化时忽略未知字段，避免整份配置读失败退回默认值
        .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
        .enable(SerializationFeature.INDENT_OUTPUT);
    private final Path configPath;
    private volatile PluginConfig config;

    public PluginConfigStore() {
        this.configPath = resolveConfigPath();
        this.config = load();
    }

    public PluginConfig get() {
        return config;
    }

    public synchronized PluginConfig reload() {
        this.config = load();
        return config;
    }

    public synchronized void save(PluginConfig next) {
        try {
            Files.createDirectories(configPath.getParent());
            PluginConfig copy = next;
            if (copy.database.password != null && !copy.database.password.isEmpty()
                && !copy.database.password.startsWith(AES_PREFIX)) {
                copy.database.password = AES_PREFIX + AesUtils.encrypt(copy.database.password);
            }
            if (null != copy.sources) {
                for (PluginConfig.Source source : copy.sources) {
                    source.password = encryptSecret(source.password);
                    source.privateKeyPassphrase = encryptSecret(source.privateKeyPassphrase);
                }
            }
            Path temp = configPath.resolveSibling(CONFIG_FILE + ".tmp");
            mapper.writeValue(temp.toFile(), copy);
            Files.move(temp, configPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            this.config = copy;
        } catch (Exception e) {
            log.warn("[kafka-monitor-plugin] 保存配置失败: {}", e.getMessage());
        }
    }

    /** 目录密码/私钥口令按需解密；已经是明文（历史配置或环境变量注入）时原样返回。 */
    public String decrypt(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        if (!value.startsWith(AES_PREFIX)) {
            return value;
        }
        try {
            return AesUtils.decrypt(value.substring(AES_PREFIX.length()));
        } catch (Exception e) {
            log.warn("[kafka-monitor-plugin] 目录凭据解密失败: {}", e.getMessage());
            return "";
        }
    }

    private String encryptSecret(String value) {
        if (value == null || value.isEmpty() || value.startsWith(AES_PREFIX)) {
            return value;
        }
        return AES_PREFIX + AesUtils.encrypt(value);
    }

    public String plainPassword() {
        String password = config.database.password;
        if (password == null || password.isEmpty()) {
            return "";
        }
        if (password.startsWith(AES_PREFIX)) {
            try {
                return AesUtils.decrypt(password.substring(AES_PREFIX.length()));
            } catch (Exception e) {
                log.warn("[kafka-monitor-plugin] 数据库密码解密失败: {}", e.getMessage());
                return "";
            }
        }
        return password;
    }

    public Path path() {
        return configPath;
    }

    private PluginConfig load() {
        PluginConfig result = new PluginConfig();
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
        applyEnvironment(result);
        if (!Files.isRegularFile(configPath)) {
            save(result);
        }
        return result;
    }

    private void applyEnvironment(PluginConfig target) {
        PluginConfig.Database db = target.database;
        db.host = env("KAFKA_MONITOR_DB_HOST", db.host);
        db.port = intEnv("KAFKA_MONITOR_DB_PORT", db.port);
        db.name = env("KAFKA_MONITOR_DB_NAME", db.name);
        db.username = env("KAFKA_MONITOR_DB_USER", db.username);
        db.password = env("KAFKA_MONITOR_DB_PASSWORD", db.password);
        db.params = env("KAFKA_MONITOR_DB_PARAMS", db.params);
        target.seedMockOnEmpty = booleanEnv("KAFKA_MONITOR_SEED_MOCK", target.seedMockOnEmpty);
    }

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

    private String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }

    private int intEnv(String name, int fallback) {
        try {
            String value = System.getenv(name);
            return null == value || value.isEmpty() ? fallback : Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private boolean booleanEnv(String name, boolean fallback) {
        String value = System.getenv(name);
        return null == value || value.isEmpty() ? fallback : Boolean.parseBoolean(value);
    }
}
