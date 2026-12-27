package io.github.majianzheng.jarboot.controller;

import io.github.majianzheng.jarboot.security.AuthCookieBuilder;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 登录态Cookie属性与响应头净化测试
 */
class AuthControllerCookieTest {
    private static final String NAME = "jt_token";

    @Test
    void cookieOverHttpIsNotSecure() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        request.setScheme("http");
        String cookie = AuthCookieBuilder.build(NAME, "abc", 600, request);
        assertEquals("jt_token=abc; Path=/; Max-Age=600; HttpOnly; SameSite=Lax", cookie);
    }

    @Test
    void cookieOverHttpsIsSecure() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        request.setScheme("https");
        request.setSecure(true);
        String cookie = AuthCookieBuilder.build(NAME, "abc", 600, request);
        assertTrue(cookie.endsWith("; Secure"));
        assertTrue(cookie.contains("HttpOnly"));
        assertTrue(cookie.contains("SameSite=Lax"));
        assertTrue(cookie.contains("Path=/"));
        assertTrue(cookie.contains("Max-Age=600"));
    }

    @Test
    void cookieBehindHttpsProxyIsSecure() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        request.addHeader("X-Forwarded-Proto", "https, http");
        assertTrue(AuthCookieBuilder.build(NAME, "abc", 1, request).contains("; Secure"));

        MockHttpServletRequest http = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        http.addHeader("X-Forwarded-Proto", "http");
        assertFalse(AuthCookieBuilder.build(NAME, "abc", 1, http).contains("Secure"));
    }

    @Test
    void forwardedProtoIsCaseInsensitiveAndWhitespaceTolerant() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        request.addHeader("X-Forwarded-Proto", "HTTPS");
        assertTrue(AuthCookieBuilder.isSecureRequest(request));
        request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        request.addHeader("X-Forwarded-Proto", " https ");
        assertTrue(AuthCookieBuilder.isSecureRequest(request));
        request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        request.addHeader("X-Forwarded-Proto", "wss");
        assertFalse(AuthCookieBuilder.isSecureRequest(request));
        // 请求本身是 https 时，即使代理头是 http 也按 https 处理
        request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        request.setSecure(true);
        request.addHeader("X-Forwarded-Proto", "http");
        assertTrue(AuthCookieBuilder.isSecureRequest(request));
    }

    @Test
    void deletionCookieKeepsSameAttributes() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/jarboot/auth/logout");
        String cookie = AuthCookieBuilder.build(NAME, "", 0, request);
        assertEquals("jt_token=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax", cookie);
    }

    @Test
    void cookieValueIsSanitized() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        String cookie = AuthCookieBuilder.build("jt_cluster", "10.0.0.1:9899\r\nSet-Cookie: evil=1", 1, request);
        assertFalse(cookie.contains("\r"));
        assertFalse(cookie.contains("\n"));
        assertEquals("jt_cluster=10.0.0.1:9899Set-Cookie: evil=1; Path=/; Max-Age=1; HttpOnly; SameSite=Lax", cookie);
        assertEquals("", AuthCookieBuilder.sanitizeHeaderValue(null));
        assertEquals("", AuthCookieBuilder.sanitizeHeaderValue("\r\n"));
        assertEquals("ab", AuthCookieBuilder.sanitizeHeaderValue("a\u0000b"));
        assertEquals("ab", AuthCookieBuilder.sanitizeHeaderValue("a\tb"));
        assertEquals("ab", AuthCookieBuilder.sanitizeHeaderValue("a\u007fb"));
        assertEquals("a b", AuthCookieBuilder.sanitizeHeaderValue("a b")); // 普通空格保留
        assertEquals("10.0.0.1:9899", AuthCookieBuilder.sanitizeHeaderValue("10.0.0.1:9899"));
    }

    @Test
    void cookieValueWithOnlyControlCharactersIsEmpty() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/jarboot/auth/login");
        String cookie = AuthCookieBuilder.build(NAME, "\r\n\t\u0000\u001f", 5, request);
        assertEquals("jt_token=; Path=/; Max-Age=5; HttpOnly; SameSite=Lax", cookie);
    }
}
