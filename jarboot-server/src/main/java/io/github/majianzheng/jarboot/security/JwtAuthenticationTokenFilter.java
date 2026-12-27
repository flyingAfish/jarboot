package io.github.majianzheng.jarboot.security;

import io.github.majianzheng.jarboot.api.constant.CommonConst;
import io.github.majianzheng.jarboot.cluster.ClusterClientManager;
import io.github.majianzheng.jarboot.common.pojo.ResponseSimple;
import io.github.majianzheng.jarboot.common.utils.JsonUtils;
import io.github.majianzheng.jarboot.common.utils.StringUtils;
import io.github.majianzheng.jarboot.constant.AuthConst;
import io.github.majianzheng.jarboot.utils.CommonUtils;
import io.jsonwebtoken.Claims;
import org.springframework.http.HttpHeaders;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;

/**
 * @author majianzheng
 */
public class JwtAuthenticationTokenFilter extends OncePerRequestFilter {
    private final JwtTokenManager tokenManager;

    public JwtAuthenticationTokenFilter(JwtTokenManager tokenManager) {
        this.tokenManager = tokenManager;
    }
    
    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        String jwt = CommonUtils.getToken(request);
        boolean tokenFromCookie = !StringUtils.isBlank(
                CommonUtils.getCookieValue(request, AuthConst.TOKEN_COOKIE_NAME));

        if (!StringUtils.isBlank(jwt) && SecurityContextHolder.getContext().getAuthentication() == null) {
            try {
                String accessClusterHost = CommonUtils.getAccessClusterHost(request);
                if (ClusterClientManager.getInstance().clusterAuth(jwt, accessClusterHost)) {
                    chain.doFilter(request, response);
                    return;
                }
                Claims claims = this.tokenManager.parseClaims(jwt);
                Authentication authentication = this.tokenManager.getAuthentication(claims);
                SecurityContextHolder.getContext().setAuthentication(authentication);
                renewCookieIfNeeded(request, response, claims, tokenFromCookie);
            } catch (Exception e) {
                logger.warn(e.getMessage(), e);
                handleError(response, "token校验失败，请重新登录");
                return;
            }
            chain.doFilter(request, response);
        } else {
            if (request.getRequestURI().startsWith(CommonConst.CLUSTER_CONTEXT) && ClusterClientManager.getInstance().authClusterToken(request)) {
                chain.doFilter(request, response);
                return;
            }
            if (!"/".equals(request.getRequestURI())) {
                logger.info(String.format("当前未登录，方法：%s，url: %s，query: %s，remoteIp：%s",
                        request.getMethod(), request.getRequestURL(), request.getQueryString(), request.getRemoteAddr()));
            }
            handleError(response, "未登录");
        }
    }

    /**
     * 对浏览器Cookie会话执行阈值滑动续期。
     * <p>
     * 仅处理Cookie中的本机登录Token；Authorization、accessToken、集群转发和登出请求不写续期Cookie。
     * 续期本身失败不能影响已通过鉴权的正常业务请求。
     * </p>
     * @param request HTTP请求
     * @param response HTTP响应
     * @param claims 已验签的Token声明
     * @param tokenFromCookie Token是否来自登录Cookie
     */
    private void renewCookieIfNeeded(HttpServletRequest request, HttpServletResponse response,
                                     Claims claims, boolean tokenFromCookie) {
        if (!tokenFromCookie || isLogoutRequest(request)) {
            return;
        }
        try {
            if (!this.tokenManager.shouldRenew(claims)) {
                return;
            }
            String renewedToken = this.tokenManager.renewToken(claims);
            int maxAge = (int) this.tokenManager.getExpireSeconds();
            response.addHeader(HttpHeaders.SET_COOKIE,
                    AuthCookieBuilder.build(AuthConst.TOKEN_COOKIE_NAME, renewedToken, maxAge, request));
        } catch (Exception e) {
            logger.warn("登录Token滑动续期失败：" + e.getMessage(), e);
        }
    }

    /**
     * 判断是否为登出请求。登出接口会自行写入删除Cookie，避免再写入续期Cookie形成同名响应头。
     * @param request HTTP请求
     * @return true表示登出请求
     */
    private boolean isLogoutRequest(HttpServletRequest request) {
        return "POST".equalsIgnoreCase(request.getMethod())
                && request.getRequestURI().endsWith(CommonConst.AUTH_CONTEXT + "/logout");
    }

    private void handleError(HttpServletResponse response, String msg) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType("application/json");
        response.getOutputStream().write(JsonUtils.toJsonBytes(new ResponseSimple(HttpServletResponse.SC_UNAUTHORIZED, msg)));
        response.getOutputStream().flush();
    }
}
