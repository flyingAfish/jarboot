package io.github.majianzheng.jarboot.plugin.kafka.server;

import io.github.majianzheng.jarboot.common.JarbootException;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * P9：bootstrap 输入校验，防止空 host、非法端口和换行注入。
 */
public class KafkaAdminServiceValidationTest {
    @Test
    public void shouldAcceptHostPortList() {
        assertThatCode(() -> KafkaAdminService.validateBootstrap("hadoop01:9092, hadoop02:9092"))
            .doesNotThrowAnyException();
    }

    @Test
    public void shouldRejectMissingPort() {
        assertThatThrownBy(() -> KafkaAdminService.validateBootstrap("hadoop02"))
            .isInstanceOf(JarbootException.class)
            .hasMessageContaining("host:port");
    }

    @Test
    public void shouldRejectPortOutOfRange() {
        assertThatThrownBy(() -> KafkaAdminService.validateBootstrap("hadoop02:70000"))
            .isInstanceOf(JarbootException.class)
            .hasMessageContaining("1-65535");
    }

    @Test
    public void shouldRejectEmptyHost() {
        assertThatThrownBy(() -> KafkaAdminService.validateBootstrap(":9092"))
            .isInstanceOf(JarbootException.class)
            .hasMessageContaining("主机不能为空");
    }
}
