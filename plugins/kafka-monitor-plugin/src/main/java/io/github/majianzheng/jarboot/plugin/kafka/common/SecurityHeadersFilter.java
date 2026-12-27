package io.github.majianzheng.jarboot.plugin.kafka.common;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;

/**
 * P9：给插件页面与 API 补基础安全响应头。
 *
 * <p>页面里的 CSP meta 不能覆盖点击劫持等需要 HTTP 头的策略，这里只对
 * {@code /kafka-monitor-plugin/} 与 {@code /api/jarboot/plugin-kafka} 生效，
 * 不改宿主其它接口。</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class SecurityHeadersFilter extends OncePerRequestFilter {
    /** {@inheritDoc} */
    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String uri = request.getRequestURI();
        if (uri.startsWith("/kafka-monitor-plugin/") || uri.startsWith("/api/jarboot/plugin-kafka")) {
            response.setHeader("X-Content-Type-Options", "nosniff");
            response.setHeader("X-Frame-Options", "SAMEORIGIN");
            response.setHeader("Referrer-Policy", "no-referrer");
            response.setHeader("Permissions-Policy", "geolocation=(), camera=(), microphone=()");
        }
        filterChain.doFilter(request, response);
    }
}
