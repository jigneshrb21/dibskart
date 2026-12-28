package com.dibskart.ratelimit;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.stereotype.Component;

@Component
public class ClientIpResolver {

    private final RateLimitProperties properties;

    ClientIpResolver(RateLimitProperties properties) {
        this.properties = properties;
    }

    public String resolve(HttpServletRequest request) {
        String ip = null;
        if (properties.trustForwardedFor()) {
            String forwardedFor = request.getHeader("X-Forwarded-For");
            if (forwardedFor != null && !forwardedFor.isBlank()) {
                int commaIdx = forwardedFor.indexOf(',');
                String first = commaIdx >= 0 ? forwardedFor.substring(0, commaIdx) : forwardedFor;
                if (!first.isBlank()) {
                    ip = first.trim();
                }
            }
        }
        if (ip == null || ip.isBlank()) {
            ip = request.getRemoteAddr();
        }
        if (ip == null || ip.isBlank()) {
            return "unknown";
        }
        return ip.trim();
    }

    static String encodeForKey(String rawIp) {
        return rawIp.replace(':', '_');
    }
}
