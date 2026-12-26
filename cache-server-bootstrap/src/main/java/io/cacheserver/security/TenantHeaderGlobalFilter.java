package io.cacheserver.security;

import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Removes any caller-supplied tenant header and forwards only the tenant claim
 * from a validated JWT. This filter is defense-in-depth; persistence APIs must
 * still scope every operation by tenant.
 */
@Component
public class TenantHeaderGlobalFilter implements GlobalFilter, Ordered {
    private static final String TENANT_HEADER = "X-Tenant-ID";
    private final String tenantClaim;

    public TenantHeaderGlobalFilter(@Value("${cacheserver.security.tenant-claim:tenant_id}") String tenantClaim) {
        this.tenantClaim = tenantClaim;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        return exchange.getPrincipal()
                .map(principal -> {
                    if (!(principal instanceof JwtAuthenticationToken jwt)) return Optional.<String>empty();
                    String tenant = jwt.getToken().getClaimAsString(tenantClaim);
                    if (tenant == null || tenant.isBlank() || tenant.length() > 100) return Optional.<String>empty();
                    return Optional.of(tenant);
                })
                .defaultIfEmpty(Optional.empty())
                .flatMap(tenant -> {
                    if (tenant.isEmpty()) {
                        exchange.getResponse().setStatusCode(HttpStatus.FORBIDDEN);
                        return exchange.getResponse().setComplete();
                    }
                    ServerHttpRequest request = exchange.getRequest().mutate().headers(headers -> {
                        headers.remove(TENANT_HEADER);
                        headers.set(TENANT_HEADER, tenant.get());
                    }).build();
                    return chain.filter(exchange.mutate().request(request).build());
                });
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 20;
    }
}
