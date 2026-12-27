package io.github.majianzheng.jarboot.security;

import io.github.majianzheng.jarboot.constant.AuthConst;
import io.github.majianzheng.jarboot.dao.UserDao;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.io.Encoders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * JWT滑动续期判断与重新签发测试。
 */
class JwtTokenRenewTest {
    private static final long EXPIRE_SECONDS = 60L;

    private JwtTokenManager tokenManager;
    private String secretKey;

    @BeforeEach
    void setUp() {
        secretKey = Encoders.BASE64.encode(
                "jarboot-test-secret-key-0123456789".getBytes(StandardCharsets.UTF_8));
        UserDao userDao = mock(UserDao.class);
        when(userDao.getUserRoles("jarboot")).thenReturn(AuthConst.SYS_ROLE);

        tokenManager = new JwtTokenManager();
        ReflectionTestUtils.setField(tokenManager, "expireSeconds", EXPIRE_SECONDS);
        ReflectionTestUtils.setField(tokenManager, "secretKey", secretKey);
        ReflectionTestUtils.setField(tokenManager, "renewEnabled", true);
        ReflectionTestUtils.setField(tokenManager, "renewThresholdRatio", 0.5D);
        ReflectionTestUtils.setField(tokenManager, "userDao", userDao);
    }

    @Test
    void freshTokenDoesNotRenew() {
        String token = tokenManager.createToken("jarboot");
        Claims claims = tokenManager.parseClaims(token);

        assertFalse(tokenManager.shouldRenew(claims));
    }

    @Test
    void nearExpirationTokenShouldRenewAndKeepSubjectAndRoles() {
        Claims nearExpiredClaims = buildClaims(new Date(System.currentTimeMillis() + 10_000L));

        assertTrue(tokenManager.shouldRenew(nearExpiredClaims));

        String renewedToken = tokenManager.renewToken(nearExpiredClaims);
        Claims renewedClaims = tokenManager.parseClaims(renewedToken);

        assertEquals("jarboot", renewedClaims.getSubject());
        assertEquals(AuthConst.SYS_ROLE, renewedClaims.get(AuthConst.AUTHORITIES_KEY));
        long remainingSeconds = (renewedClaims.getExpiration().getTime() - System.currentTimeMillis()) / 1000L;
        assertTrue(remainingSeconds >= 55 && remainingSeconds <= EXPIRE_SECONDS);
    }

    @Test
    void tokenWithoutExpirationDoesNotRenew() {
        Claims claims = Jwts.claims().setSubject("jarboot");
        claims.put(AuthConst.AUTHORITIES_KEY, AuthConst.SYS_ROLE);

        assertFalse(tokenManager.shouldRenew(claims));
    }

    @Test
    void expiredTokenDoesNotRenew() {
        Claims expiredClaims = buildClaims(new Date(System.currentTimeMillis() - 1_000L));

        assertFalse(tokenManager.shouldRenew(expiredClaims));
    }

    @Test
    void renewSwitchDisabledDoesNotRenew() {
        ReflectionTestUtils.setField(tokenManager, "renewEnabled", false);
        Claims nearExpiredClaims = buildClaims(new Date(System.currentTimeMillis() + 10_000L));

        assertFalse(tokenManager.shouldRenew(nearExpiredClaims));
    }

    private Claims buildClaims(Date expiration) {
        Claims claims = Jwts.claims().setSubject("jarboot");
        claims.put(AuthConst.AUTHORITIES_KEY, AuthConst.SYS_ROLE);
        claims.setExpiration(expiration);
        return claims;
    }
}
