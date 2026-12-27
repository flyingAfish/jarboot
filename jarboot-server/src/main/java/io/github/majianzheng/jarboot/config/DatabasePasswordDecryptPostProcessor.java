package io.github.majianzheng.jarboot.config;

import io.github.majianzheng.jarboot.common.utils.AesUtils;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.Environment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.Collections;

/**
 * 数据库密码配置解密处理器。
 *
 * <p>仅处理 {@code jarboot.db.password}：当配置值使用 {@code ENC(...)} 包裹时，
 * 复用系统现有的 AES/GCM 密钥与 {@link AesUtils} 解密，并将明文以高优先级属性源放回环境，
 * 供 {@code spring.datasource.password} 占位符解析和数据源初始化使用。</p>
 *
 * 在 Linux 部署目录用目标机器的 `.cache/secretKey16` 生成，**密文不能用其他机器的密钥生成后直接搬过来**。
 *      cd /你的/jarboot安装目录
 *      export JARBOOT_HOME="$PWD"
 *
 *      read -rsp '请输入数据库明文密码: ' DB_PLAIN; echo
 *      export DB_PLAIN
 *
 *      JSHELL_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}jshell"
 *
 *      "$JSHELL_BIN" -q --class-path "components/lib/*" - <<'EOF'
 *      var cipher = io.github.majianzheng.jarboot.common.utils.AesUtils.encrypt(System.getenv("DB_PLAIN"));
 *      System.out.println("ENC(" + cipher + ")");
 *      /exit
 *      EOF
 *
 *      unset DB_PLAIN
 *
 * 输出类似：
 *      ENC(v2:xxxxxxxxxxxxxxxxxxxxxxxx)
 * 配置到 `conf/jarboot.properties`：
 *      jarboot.db.password=ENC(v2:xxxxxxxxxxxxxxxxxxxxxxxx)
 *
 * <p>未使用 {@code ENC(...)} 包裹的历史明文配置保持原样，避免影响现有部署。</p>
 */
@Slf4j
@Component
public class DatabasePasswordDecryptPostProcessor implements BeanFactoryPostProcessor, EnvironmentAware {
    /** 数据库密码配置键。 */
    static final String DB_PASSWORD_KEY = "jarboot.db.password";
    /** 密文包裹前缀。 */
    static final String ENC_PREFIX = "ENC(";
    /** 密文包裹后缀。 */
    static final String ENC_SUFFIX = ")";
    /** 解密后属性源名称。 */
    static final String DECRYPTED_PROPERTY_SOURCE_NAME = "jarbootDatabasePasswordDecrypted";

    private ConfigurableEnvironment environment;

    @Override
    public void setEnvironment(Environment environment) {
        if (environment instanceof ConfigurableEnvironment configurableEnvironment) {
            this.environment = configurableEnvironment;
        }
    }

    @Override
    public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) throws BeansException {
        if (environment == null) {
            return;
        }
        String rawPassword = environment.getProperty(DB_PASSWORD_KEY);
        if (!isEncryptedConfiguration(rawPassword)) {
            return;
        }

        String cipherText = extractCipherText(rawPassword);
        if (!StringUtils.hasText(cipherText)) {
            throw new IllegalStateException("数据库密码配置为 ENC(...) 格式，但括号内没有有效密文");
        }

        String plainPassword;
        try {
            plainPassword = AesUtils.decrypt(cipherText);
        } catch (Exception e) {
            // 不输出原始配置或密文，避免敏感信息进入启动日志。
            throw new IllegalStateException("数据库密码解密失败，请检查 ENC(...) 密文和 .cache/secretKey16 密钥文件", e);
        }
        if (!StringUtils.hasText(plainPassword)) {
            throw new IllegalStateException("数据库密码解密结果为空，请检查 ENC(...) 密文是否正确");
        }

        // 高优先级属性源只覆盖当前配置键，使 application.yml 中的占位符解析到解密后的密码。
        MapPropertySource propertySource = new MapPropertySource(
                DECRYPTED_PROPERTY_SOURCE_NAME,
                Collections.singletonMap(DB_PASSWORD_KEY, plainPassword));
        environment.getPropertySources().addFirst(propertySource);
        log.info("已启用数据库密码配置解密：{}", DB_PASSWORD_KEY);
    }

    /**
     * 判断配置值是否为 {@code ENC(密文)} 格式。
     *
     * @param value 原始配置值
     * @return true 表示需要解密
     */
    static boolean isEncryptedConfiguration(String value) {
        if (!StringUtils.hasText(value)) {
            return false;
        }
        String trimmed = value.trim();
        return trimmed.startsWith(ENC_PREFIX)
                && trimmed.endsWith(ENC_SUFFIX)
                && trimmed.length() > ENC_PREFIX.length() + ENC_SUFFIX.length();
    }

    /**
     * 提取 {@code ENC(...)} 括号内的密文，并容忍配置值首尾空白。
     *
     * @param value 原始配置值
     * @return 去除首尾空白后的密文
     */
    static String extractCipherText(String value) {
        String trimmed = value.trim();
        return trimmed.substring(ENC_PREFIX.length(), trimmed.length() - ENC_SUFFIX.length()).trim();
    }
}
