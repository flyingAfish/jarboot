package io.github.majianzheng.jarboot.config;

import io.github.majianzheng.jarboot.common.utils.AesUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DatabasePasswordDecryptPostProcessor} 单元测试。
 */
class DatabasePasswordDecryptPostProcessorTest {
    private StandardEnvironment environment;
    private DatabasePasswordDecryptPostProcessor processor;

    @BeforeEach
    void setUp() {
        environment = new StandardEnvironment();
        processor = new DatabasePasswordDecryptPostProcessor();
        processor.setEnvironment(environment);
    }

    @Test
    void encryptedPasswordIsDecryptedAndOverridden() {
        String plainPassword = "db-password-测试-123!@#";
        String encrypted = AesUtils.encrypt(plainPassword);
        setProperty(" jarboot.db.password ", "  ENC(" + encrypted + ")  ");

        processor.postProcessBeanFactory(null);

        assertEquals(plainPassword, environment.getProperty("jarboot.db.password"));
        assertTrue(environment.getPropertySources()
                .contains(DatabasePasswordDecryptPostProcessor.DECRYPTED_PROPERTY_SOURCE_NAME));
    }

    @Test
    void plainPasswordKeepsOriginalPropertySource() {
        setProperty(DatabasePasswordDecryptPostProcessor.DB_PASSWORD_KEY, "plain-password");

        processor.postProcessBeanFactory(null);

        assertEquals("plain-password", environment.getProperty("jarboot.db.password"));
        assertFalse(environment.getPropertySources()
                .contains(DatabasePasswordDecryptPostProcessor.DECRYPTED_PROPERTY_SOURCE_NAME));
    }

    @Test
    void missingPasswordDoesNotFail() {
        processor.postProcessBeanFactory(null);

        assertFalse(environment.getPropertySources()
                .contains(DatabasePasswordDecryptPostProcessor.DECRYPTED_PROPERTY_SOURCE_NAME));
    }

    @Test
    void malformedEncryptedWrapperIsNotTreatedAsCipherText() {
        assertFalse(DatabasePasswordDecryptPostProcessor.isEncryptedConfiguration("ENC("));
        assertFalse(DatabasePasswordDecryptPostProcessor.isEncryptedConfiguration("ENC()"));
        assertFalse(DatabasePasswordDecryptPostProcessor.isEncryptedConfiguration("plain"));
    }

    @Test
    void invalidCipherTextFailsFast() {
        setProperty(DatabasePasswordDecryptPostProcessor.DB_PASSWORD_KEY, "ENC(v2:invalid-cipher-text)");

        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> processor.postProcessBeanFactory(null));
        assertTrue(error.getMessage().contains("数据库密码解密失败"));
    }

    @Test
    void onlyDatabasePasswordIsProcessed() {
        String encryptedUserValue = "ENC(not-a-database-password)";
        Map<String, Object> properties = new HashMap<>();
        properties.put(DatabasePasswordDecryptPostProcessor.DB_PASSWORD_KEY, "plain-password");
        properties.put("jarboot.db.user", encryptedUserValue);
        environment.getPropertySources().addFirst(new MapPropertySource("test-properties", properties));

        processor.postProcessBeanFactory(null);

        assertEquals("plain-password", environment.getProperty("jarboot.db.password"));
        assertEquals(encryptedUserValue, environment.getProperty("jarboot.db.user"));
    }

    private void setProperty(String key, String value) {
        Map<String, Object> properties = new HashMap<>();
        properties.put(key.trim(), value);
        environment.getPropertySources().addFirst(new MapPropertySource("test-properties", properties));
    }
}
