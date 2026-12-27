package io.github.majianzheng.jarboot.security;

import io.github.majianzheng.jarboot.constant.AuthConst;
import io.github.majianzheng.jarboot.dao.UserDao;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.io.Decoders;
import io.jsonwebtoken.io.Encoders;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

import javax.servlet.FilterChain;
import javax.servlet.http.Cookie;
import java.nio.charset.StandardCharsets;
import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 认证过滤器中浏览器Cookie会话滑动续期测试。
 */
class JwtAuthenticationTokenFilterRenewTest {
    private static final long EXPIRE_SECONDS = 60L;
    private static final String API_URI = "/jarboot/api/jarboot/auth/getCurrentUser";

    private JwtTokenManager tokenManager;
    private JwtAuthenticationTokenFilter filter;
    private FilterChain filterChain;
    private byte[] secretKeyBytes;

    @BeforeEach
    void setUp() {
        SecurityContextHolder.clearContext();
        String secretKey = Encoders.BASE64.encode(
                "jarboot-filter-test-secret-key-0123456789".getBytes(StandardCharsets.UTF_8));
        secretKeyBytes = Decoders.BASE64.decode(secretKey);

        UserDao userDao = mock(UserDao.class);
        when(userDao.getUserRoles("jarboot")).thenReturn(AuthConst.SYS_ROLE);

        tokenManager = new JwtTokenManager();
        ReflectionTestUtils.setField(tokenManager, "expireSeconds", EXPIRE_SECONDS);
        ReflectionTestUtils.setField(tokenManager, "secretKey", secretKey);
        ReflectionTestUtils.setField(tokenManager, "renewEnabled", true);
        ReflectionTestUtils.setField(tokenManager, "renewThresholdRatio", 0.5D);
        ReflectionTestUtils.setField(tokenManager, "userDao", userDao);

        filter = new JwtAuthenticationTokenFilter(tokenManager);
        filterChain = mock(FilterChain.class);
    }

    @Test
    void nearExpiredCookieTokenRenewsCookie() throws Exception {
        String token = createToken(new Date(System.currentTimeMillis() + 10_000L));
        MockHttpServletRequest request = newRequest("GET", API_URI);
        request.setCookies(new Cookie(AuthConst.TOKEN_COOKIE_NAME, token));
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, filterChain);

        String setCookie = response.getHeader("Set-Cookie");
        assertNotNull(setCookie);
        assertTrue(setCookie.startsWith(AuthConst.TOKEN_COOKIE_NAME + "="));
        assertTrue(setCookie.contains("Max-Age=60"));
        assertTrue(setCookie.contains("HttpOnly"));
        assertTrue(setCookie.contains("SameSite=Lax"));
        verify(filterChain).doFilter(request, response);
    }

    @Test
    void freshCookieTokenDoesNotRenew() throws Exception {
        String token = createToken(new Date(System.currentTimeMillis() + 600_000L));
        MockHttpServletRequest request = newRequest("GET", API_URI);
        request.setCookies(new Cookie(AuthConst.TOKEN_COOKIE_NAME, token));
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, filterChain);

        assertNull(response.getHeader("Set-Cookie"));
        verify(filterChain).doFilter(request, response);
    }

    @Test
    void authorizationHeaderTokenDoesNotSetBrowserCookie() throws Exception {
        String token = createToken(new Date(System.currentTimeMillis() + 10_000L));
        MockHttpServletRequest request = newRequest("GET", API_URI);
        request.addHeader(AuthConst.AUTHORIZATION_HEADER, AuthConst.TOKEN_PREFIX + token);
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, filterChain);

        assertNull(response.getHeader("Set-Cookie"));
        verify(filterChain).doFilter(request, response);
    }

    @Test
    void logoutRequestDoesNotRenewCookie() throws Exception {
        String token = createToken(new Date(System.currentTimeMillis() + 10_000L));
        MockHttpServletRequest request = newRequest("POST", "/jarboot/api/jarboot/auth/logout");
        request.setCookies(new Cookie(AuthConst.TOKEN_COOKIE_NAME, token));
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, filterChain);

        assertNull(response.getHeader("Set-Cookie"));
        verify(filterChain).doFilter(request, response);
    }

    @Test
    void expiredTokenReturns401AndDoesNotRenew() throws Exception {
        String token = createToken(new Date(System.currentTimeMillis() - 1_000L));
        MockHttpServletRequest request = newRequest("GET", API_URI);
        request.setCookies(new Cookie(AuthConst.TOKEN_COOKIE_NAME, token));
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, filterChain);

        assertEquals(401, response.getStatus());
        assertNull(response.getHeader("Set-Cookie"));
        verifyNoInteractions(filterChain);
    }

    private MockHttpServletRequest newRequest(String method, String uri) {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setMethod(method);
        request.setRequestURI(uri);
        return request;
    }

    private String createToken(Date expiration) {
        return Jwts.builder()
                .setSubject("jarboot")
                .claim(AuthConst.AUTHORITIES_KEY, AuthConst.SYS_ROLE)
                .setExpiration(expiration)
                .signWith(Keys.hmacShaKeyFor(secretKeyBytes), SignatureAlgorithm.HS256)
                .compact();
    }
}
