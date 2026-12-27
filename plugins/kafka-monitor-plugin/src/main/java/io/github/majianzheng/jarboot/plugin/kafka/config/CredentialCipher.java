package io.github.majianzheng.jarboot.plugin.kafka.config;

import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;

/**
 * 插件自己的 AES 编解码。密钥保存在 {@code config.json} 的 {@code security.aesKey}，
 * 不再依赖 Jarboot 的 {@code .cache/secretKey16}，避免密钥轮换后旧密文无法解密。
 *
 * <p>密码字段统一以 {@code AES:} 前缀保存；接口只返回 {@code ******}。</p>
 */
public final class CredentialCipher {
    /** PREFIX。 */
    private static final String PREFIX = "AES:";
    /** ALGORITHM。 */
    private static final String ALGORITHM = "AES/ECB/PKCS5Padding";
    /** KEY ALPHABET。 */
    private static final char[] KEY_ALPHABET =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789".toCharArray();

    /** isEncrypted。 */
    public static boolean isEncrypted(String value) {
        return value != null && value.startsWith(PREFIX);
    }

    /** 加密。 */
    public static String encrypt(String value, String key) {
        if (value == null || value.isEmpty() || isEncrypted(value)) {
            return value;
        }
        try {
            Cipher cipher = Cipher.getInstance(ALGORITHM);
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key.getBytes(StandardCharsets.UTF_8), "AES"));
            return PREFIX + Base64.getEncoder().encodeToString(
                cipher.doFinal(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("凭据加密失败", e);
        }
    }

    /** 解密。 */
    public static String decrypt(String value, String key) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        if (!isEncrypted(value)) {
            return value;
        }
        try {
            Cipher cipher = Cipher.getInstance(ALGORITHM);
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key.getBytes(StandardCharsets.UTF_8), "AES"));
            return new String(cipher.doFinal(Base64.getDecoder().decode(value.substring(PREFIX.length()))),
                StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new IllegalStateException("凭据解密失败，config.json 的 security.aesKey 与密文不匹配", e);
        }
    }

    /** random密钥。 */
    public static String randomKey() {
        SecureRandom random = new SecureRandom();
        StringBuilder builder = new StringBuilder(16);
        for (int i = 0; i < 16; i++) {
            builder.append(KEY_ALPHABET[random.nextInt(KEY_ALPHABET.length)]);
        }
        return builder.toString();
    }

    private CredentialCipher() {}
}
