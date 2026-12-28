package com.dibskart.ratelimit;

import com.dibskart.common.error.RateLimitExceededException;
import com.dibskart.metrics.DibskartMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Service
public class RateLimiterService {

    static final String REGISTER_IP_PREFIX = "dibskart:rl:auth:register:ip:";
    static final String LOGIN_IP_PREFIX = "dibskart:rl:auth:login:ip:";
    static final String LOGIN_EMAIL_PREFIX = "dibskart:rl:auth:login:email:";
    static final String CHECKOUT_USER_PREFIX = "dibskart:rl:checkout:user:";

    private static final Logger log = LoggerFactory.getLogger(RateLimiterService.class);

    private static final DefaultRedisScript<List> MULTI_BUCKET_SCRIPT = createMultiBucketScript();

    private final StringRedisTemplate redisTemplate;
    private final RateLimitProperties properties;
    private final DibskartMetrics metrics;

    RateLimiterService(
            StringRedisTemplate redisTemplate,
            RateLimitProperties properties,
            DibskartMetrics metrics
    ) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.metrics = metrics;
        if (properties.enabled()) {
            validateRule("register", properties.register());
            validateRule("login-ip", properties.loginIp());
            validateRule("login-email", properties.loginEmail());
            validateRule("checkout", properties.checkout());
        }
    }

    public void checkRegister(String clientIp) {
        if (!properties.enabled()) {
            return;
        }
        String key = REGISTER_IP_PREFIX + ClientIpResolver.encodeForKey(clientIp);
        RateLimitProperties.LimitRule rule = properties.register();
        enforceLimits(
                "register",
                "register IP",
                List.of(key),
                rule.maxRequests(),
                rule.windowSeconds() * 1000L
        );
    }

    public void checkLogin(String clientIp, String rawEmail) {
        if (!properties.enabled()) {
            return;
        }
        String normalizedEmail = rawEmail == null ? "" : rawEmail.trim().toLowerCase(Locale.ROOT);
        String ipKey = LOGIN_IP_PREFIX + ClientIpResolver.encodeForKey(clientIp);
        String emailKey = LOGIN_EMAIL_PREFIX + sha256(normalizedEmail);
        RateLimitProperties.LimitRule ipRule = properties.loginIp();
        RateLimitProperties.LimitRule emailRule = properties.loginEmail();

        enforceLimits(
                "login",
                "login",
                List.of(ipKey, emailKey),
                ipRule.maxRequests(),
                ipRule.windowSeconds() * 1000L,
                emailRule.maxRequests(),
                emailRule.windowSeconds() * 1000L
        );
    }

    public void checkCheckout(UUID userId) {
        if (!properties.enabled()) {
            return;
        }
        String key = CHECKOUT_USER_PREFIX + userId;
        RateLimitProperties.LimitRule rule = properties.checkout();
        enforceLimits(
                "checkout",
                "checkout user " + userId,
                List.of(key),
                rule.maxRequests(),
                rule.windowSeconds() * 1000L
        );
    }

    private void enforceLimits(String endpoint, String scope, List<String> keys, long... limitWindowPairs) {
        String[] args = new String[limitWindowPairs.length];
        for (int i = 0; i < limitWindowPairs.length; i++) {
            args[i] = String.valueOf(limitWindowPairs[i]);
        }

        List<?> result;
        try {
            result = redisTemplate.execute(MULTI_BUCKET_SCRIPT, keys, (Object[]) args);
        } catch (RuntimeException ex) {
            metrics.recordRedisFallback("rate_limiter", "check");
            log.warn("Redis rate limiter unavailable for {}; allowing request: {}", scope, ex.getMessage());
            return;
        }

        if (result == null || result.size() < 2) {
            metrics.recordRedisFallback("rate_limiter", "check");
            log.warn("Unexpected empty Redis rate limiter response for {}; allowing request", scope);
            return;
        }

        long allowed = toLong(result.get(0));
        long waitMs = toLong(result.get(1));
        if (allowed == 0L) {
            metrics.recordRateLimitRejection(endpoint);
            long retryAfterSeconds = Math.max(1L, (waitMs + 999L) / 1000L);
            throw new RateLimitExceededException(
                    "Rate limit exceeded for " + scope + ". Retry in " + retryAfterSeconds + "s.",
                    retryAfterSeconds
            );
        }
    }

    private static long toLong(Object val) {
        if (val instanceof Number n) {
            return n.longValue();
        }
        return Long.parseLong(String.valueOf(val));
    }

    static String sha256(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(bytes);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }

    private static void validateRule(String name, RateLimitProperties.LimitRule rule) {
        if (rule == null || rule.maxRequests() <= 0 || rule.windowSeconds() <= 0) {
            throw new IllegalStateException("dibskart.rate-limit." + name + " maxRequests and windowSeconds must be > 0");
        }
    }

    private static DefaultRedisScript<List> createMultiBucketScript() {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setResultType(List.class);
        script.setScriptText("""
                local denied = 0
                local maxWaitMs = 0
                for i = 1, #KEYS do
                    local limit = tonumber(ARGV[2 * i - 1])
                    local windowMs = tonumber(ARGV[2 * i])
                    local current = tonumber(redis.call('GET', KEYS[i]) or '0')
                    if current >= limit then
                        denied = 1
                        local ttl = redis.call('PTTL', KEYS[i])
                        if ttl < 0 then
                            ttl = windowMs
                        end
                        if ttl > maxWaitMs then
                            maxWaitMs = ttl
                        end
                    end
                end
                if denied == 1 then
                    return {0, maxWaitMs}
                end
                local minRemainingMs = 0
                for i = 1, #KEYS do
                    local windowMs = tonumber(ARGV[2 * i])
                    local updated = redis.call('INCR', KEYS[i])
                    if updated == 1 then
                        redis.call('PEXPIRE', KEYS[i], windowMs)
                    end
                    local ttl = redis.call('PTTL', KEYS[i])
                    if ttl < 0 then
                        redis.call('PEXPIRE', KEYS[i], windowMs)
                        ttl = windowMs
                    end
                    if minRemainingMs == 0 or ttl < minRemainingMs then
                        minRemainingMs = ttl
                    end
                end
                return {1, minRemainingMs}
                """);
        return script;
    }
}
