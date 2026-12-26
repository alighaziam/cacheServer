package io.cacheserver.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoders;
import org.springframework.security.web.server.SecurityWebFilterChain;

@Configuration
@EnableWebFluxSecurity
public class CacheServerSecurityConfiguration {

    @Bean
    @ConditionalOnProperty(name = "cacheserver.security.enabled", havingValue = "true")
    SecurityWebFilterChain authenticatedGateway(ServerHttpSecurity http) {
        return http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .authorizeExchange(exchange -> exchange
                        .pathMatchers("/actuator/health/**", "/actuator/info").permitAll()
                        .anyExchange().authenticated())
                .oauth2ResourceServer(oauth2 -> oauth2.jwt(Customizer.withDefaults()))
                .build();
    }

    @Bean
    @ConditionalOnProperty(name = "cacheserver.security.enabled", havingValue = "true")
    ReactiveJwtDecoder jwtDecoder(@Value("${OIDC_ISSUER_URI}") String issuerUri) {
        return ReactiveJwtDecoders.fromIssuerLocation(issuerUri);
    }

    /** Fail closed by default: only health/info are public until OIDC is configured. */
    @Bean
    @ConditionalOnProperty(name = "cacheserver.security.enabled", havingValue = "false", matchIfMissing = true)
    SecurityWebFilterChain lockedDownGateway(ServerHttpSecurity http) {
        return http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .authorizeExchange(exchange -> exchange
                        .pathMatchers("/actuator/health/**", "/actuator/info").permitAll()
                        .anyExchange().denyAll())
                .build();
    }
}
