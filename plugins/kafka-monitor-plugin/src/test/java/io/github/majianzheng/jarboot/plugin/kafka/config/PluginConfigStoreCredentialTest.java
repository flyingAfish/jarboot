package io.github.majianzheng.jarboot.plugin.kafka.config;

import io.github.majianzheng.jarboot.api.constant.CommonConst;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 凭据只存 config.json：字段为 AES 密文，后端在内存中解密，不能落明文。
 */
public class PluginConfigStoreCredentialTest {
    @Test
    public void shouldEncryptCredentialsAndKeepConfigAsSingleSource() throws Exception {
        Path home = Files.createTempDirectory("jarboot-kafka-config-test");
        String oldHome = System.getProperty(CommonConst.JARBOOT_HOME);
        try {
            System.setProperty(CommonConst.JARBOOT_HOME, home.toString());
            PluginConfigStore store = new PluginConfigStore();
            PluginConfig config = new PluginConfig();
            config.database.password = "db-pass";
            PluginConfig.Source source = new PluginConfig.Source();
            source.password = "sftp-pass";
            source.privateKeyPassphrase = "key-pass";
            config.sources.add(source);

            store.save(config);

            String json = Files.readString(store.path(), StandardCharsets.UTF_8);
            assertThat(json).contains("\"aesKey\"");
            assertThat(json).contains("AES:");
            assertThat(json).doesNotContain("db-pass");
            assertThat(json).doesNotContain("sftp-pass");
            assertThat(json).doesNotContain("key-pass");

            PluginConfigStore reloaded = new PluginConfigStore();
            assertThat(reloaded.plainPassword()).isEqualTo("db-pass");
            assertThat(reloaded.decrypt(reloaded.get().sources.get(0).password)).isEqualTo("sftp-pass");
            assertThat(reloaded.decrypt(reloaded.get().sources.get(0).privateKeyPassphrase)).isEqualTo("key-pass");
        } finally {
            if (oldHome == null) {
                System.clearProperty(CommonConst.JARBOOT_HOME);
            } else {
                System.setProperty(CommonConst.JARBOOT_HOME, oldHome);
            }
        }
    }

    @Test
    public void shouldRoundTripWithConfiguredKey() {
        String key = CredentialCipher.randomKey();
        String encrypted = CredentialCipher.encrypt("secret", key);
        assertThat(encrypted).startsWith("AES:");
        assertThat(CredentialCipher.decrypt(encrypted, key)).isEqualTo("secret");
        assertThat(CredentialCipher.decrypt("plain", key)).isEqualTo("plain");
    }

    @Test
    public void shouldDisableDemoSeedByDefault() {
        assertThat(new PluginConfig().seedMockOnEmpty).isFalse();
    }
}
