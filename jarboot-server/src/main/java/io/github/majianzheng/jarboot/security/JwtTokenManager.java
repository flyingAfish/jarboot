package io.github.majianzheng.jarboot.security;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.common.utils.StringUtils;
import io.github.majianzheng.jarboot.constant.AuthConst;
import io.github.majianzheng.jarboot.dao.UserDao;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.io.Decoders;
import io.jsonwebtoken.security.Keys;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.userdetails.User;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.util.Date;
import java.util.List;

/**
 * @author majianzheng
 */
@Component
@SuppressWarnings({"java:S6437"})
public class JwtTokenManager {
    @Value("${jarboot.token.expire.seconds:7776000}")
    private long expireSeconds;

    @Value("${jarboot.token.secret.key:SecretKey012345678901234567899876543210012345678901234567890123456789}")
    private String secretKey;

    /** 是否开启浏览器会话滑动续期。 */
    @Value("${jarboot.token.renew.enabled:true}")
    private boolean renewEnabled;

    /** 剩余有效期占总有效期的比例低于该阈值时触发续期。 */
    @Value("${jarboot.token.renew.threshold-ratio:0.5}")
    private double renewThresholdRatio;

    @Resource
    private UserDao userDao;
    private byte[] secretKeyBytes;

    public void init(String secretKey) {
        this.secretKey = secretKey;
        this.secretKeyBytes = null;
    }

    public byte[] getSecretKeyBytes() {
        if (secretKeyBytes == null) {
            secretKeyBytes = Decoders.BASE64.decode(secretKey);
        }
        return secretKeyBytes;
    }
    
    /**
     * Create token.
     *
     * @param username auth info
     * @return token
     */
    public String createToken(String username) {

        long now = System.currentTimeMillis();
        String roles = userDao.getUserRoles(username);
        Date validity;
        validity = new Date(now + expireSeconds * 1000L);
        
        Claims claims = Jwts.claims().setSubject(username);
        claims.put(AuthConst.AUTHORITIES_KEY, roles);
        return Jwts.builder().setClaims(claims).setExpiration(validity)
                .signWith(Keys.hmacShaKeyFor(getSecretKeyBytes()), SignatureAlgorithm.HS256).compact();
    }

    /**
     * Create openapi token.
     *
     * @param username auth info
     * @return token
     */
    public String createOpenApiToken(String username, Date expireDate) {
        String roles = userDao.getUserRoles(username);
        Claims claims = Jwts.claims().setSubject(username);
        claims.put(AuthConst.AUTHORITIES_KEY, roles);
        if (null == expireDate) {
            return Jwts.builder().setClaims(claims)
                    .signWith(Keys.hmacShaKeyFor(getSecretKeyBytes()), SignatureAlgorithm.HS256).compact();
        }
        if (expireDate.before(new Date())) {
            throw new JarbootException("过期时间必须在当前时间之后！");
        }
        return Jwts.builder().setClaims(claims).setExpiration(expireDate)
                .signWith(Keys.hmacShaKeyFor(getSecretKeyBytes()), SignatureAlgorithm.HS256).compact();
    }

    /**
     * 获取当前配置的登录Token有效期（秒）。
     * @return Token有效期秒数
     */
    public long getExpireSeconds() {
        return expireSeconds;
    }

    /**
     * 解析并验签JWT，返回其中的声明。
     * @param token JWT字符串
     * @return JWT声明
     */
    public Claims parseClaims(String token) {
        return Jwts.parserBuilder().setSigningKey(getSecretKeyBytes()).build()
                .parseClaimsJws(token).getBody();
    }

    /**
     * 判断有效Token是否进入滑动续期窗口。
     * <p>
     * 无过期时间的Token（如未设置过期时间的OpenAPI Token）不参与浏览器会话续期。
     * </p>
     * @param claims 已验签的JWT声明
     * @return true表示剩余有效期低于阈值，应签发新的会话Token
     */
    public boolean shouldRenew(Claims claims) {
        if (!renewEnabled || null == claims || null == claims.getExpiration()) {
            return false;
        }
        long remainingMillis = claims.getExpiration().getTime() - System.currentTimeMillis();
        if (remainingMillis <= 0) {
            return false;
        }
        double thresholdRatio = renewThresholdRatio;
        if (thresholdRatio <= 0 || thresholdRatio >= 1) {
            thresholdRatio = 0.5D;
        }
        long thresholdMillis = (long) (expireSeconds * 1000L * thresholdRatio);
        return remainingMillis <= thresholdMillis;
    }

    /**
     * 基于原Token声明续期，仅替换过期时间。
     * <p>
     * 不重新查询用户角色，避免滑动续期改变既有Token中的权限快照。
     * </p>
     * @param claims 原Token声明
     * @return 重新签名后的JWT
     */
    public String renewToken(Claims claims) {
        Date validity = new Date(System.currentTimeMillis() + expireSeconds * 1000L);
        return Jwts.builder().setClaims(claims).setExpiration(validity)
                .signWith(Keys.hmacShaKeyFor(getSecretKeyBytes()), SignatureAlgorithm.HS256).compact();
    }

    /**
     * Get auth Info.
     *
     * @param token token
     * @return auth info
     */
    public Authentication getAuthentication(String token) {
        return getAuthentication(parseClaims(token));
    }

    /**
     * 根据已解析的JWT声明构造Spring Security认证信息。
     * @param claims JWT声明
     * @return 认证信息
     */
    public Authentication getAuthentication(Claims claims) {
        List<GrantedAuthority> authorities = AuthorityUtils
                .commaSeparatedStringToAuthorityList((String) claims.get(AuthConst.AUTHORITIES_KEY));

        User principal = new User(claims.getSubject(), StringUtils.EMPTY, authorities);
        return new UsernamePasswordAuthenticationToken(principal, StringUtils.EMPTY, authorities);
    }
    
    /**
     * validate token.
     *
     * @param token token
     */
    public void validateToken(String token) {
        if (!StringUtils.isBlank(token) && token.startsWith(AuthConst.TOKEN_PREFIX)) {
            token = token.substring(AuthConst.TOKEN_PREFIX.length());
        }
        Jwts.parserBuilder().setSigningKey(getSecretKeyBytes()).build().parseClaimsJws(token);
    }
}
