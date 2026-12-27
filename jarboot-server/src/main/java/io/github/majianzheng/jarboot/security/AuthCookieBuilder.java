package io.github.majianzheng.jarboot.security;

import io.github.majianzheng.jarboot.common.utils.StringUtils;

import javax.servlet.http.HttpServletRequest;

/**
 * Jarboot 认证 Cookie 构造工具。
 * <p>
 * 统一登录、登出和滑动续期场景下的 Cookie 属性，避免不同入口的安全配置不一致。
 * </p>
 */
public final class AuthCookieBuilder {
    /** 反向代理传递原始协议的请求头。 */
    public static final String FORWARDED_PROTO_HEADER = "X-Forwarded-Proto";

    private AuthCookieBuilder() {
    }

    /**
     * 构造认证相关 Cookie 响应头值。
     * @param name Cookie名称
     * @param value Cookie值
     * @param maxAge Cookie有效期（秒），0表示立即删除
     * @param request 当前HTTP请求
     * @return 可直接写入 Set-Cookie 响应头的字符串
     */
    public static String build(String name, String value, int maxAge, HttpServletRequest request) {
        StringBuilder cookie = new StringBuilder();
        cookie.append(name).append("=").append(sanitizeHeaderValue(value));
        cookie.append("; Path=/").append("; Max-Age=").append(maxAge);
        // HttpOnly：禁止页面JavaScript读取，降低XSS窃取登录态的风险。
        cookie.append("; HttpOnly");
        // SameSite=Lax：同站请求正常携带，跨站POST等请求不自动携带。
        cookie.append("; SameSite=Lax");
        // 仅HTTPS请求追加Secure；内网HTTP部署时不能强制开启，否则浏览器不会保存Cookie。
        if (isSecureRequest(request)) {
            cookie.append("; Secure");
        }
        return cookie.toString();
    }

    /**
     * 判断当前请求是否通过HTTPS访问，兼容反向代理传递的 X-Forwarded-Proto。
     * @param request 当前HTTP请求
     * @return true表示原始链路为HTTPS
     */
    public static boolean isSecureRequest(HttpServletRequest request) {
        if (request.isSecure()) {
            return true;
        }
        String proto = request.getHeader(FORWARDED_PROTO_HEADER);
        if (StringUtils.isBlank(proto)) {
            return false;
        }
        return "https".equalsIgnoreCase(proto.split(",")[0].trim());
    }

    /**
     * 去除CR/LF及其他控制字符，防止Cookie值注入额外响应头。
     * @param value 原始Cookie值
     * @return 净化后的Cookie值
     */
    public static String sanitizeHeaderValue(String value) {
        if (null == value) {
            return StringUtils.EMPTY;
        }
        return value.replaceAll("[\\r\\n]", "").replaceAll("\\p{Cntrl}", "");
    }
}
