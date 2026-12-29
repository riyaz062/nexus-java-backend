package nexus;

import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.*;
import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.UUID;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.gateway.filter.ratelimit.*;
import org.springframework.cloud.gateway.route.*;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.web.bind.annotation.*;

@SpringBootApplication
public class Gateway {
  public static void main(String[] args) {
    SpringApplication.run(Gateway.class, args);
  }

  @Bean
  SecurityWebFilterChain auth(ServerHttpSecurity http, @Value("${JWT_SECRET}") String secret) {
    var decoder =
        NimbusReactiveJwtDecoder.withSecretKey(new SecretKeySpec(secret.getBytes(), "HmacSHA256"))
            .build();
    decoder.setJwtValidator(
        new org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator<Jwt>(
            JwtValidators.createDefaultWithIssuer("nexus-demo"),
            new JwtClaimValidator<java.util.List<String>>(
                "aud", aud -> aud != null && aud.contains("nexus"))));
    return http.csrf(ServerHttpSecurity.CsrfSpec::disable)
        .authorizeExchange(
            a ->
                a.pathMatchers("/v1/session", "/actuator/**")
                    .permitAll()
                    .pathMatchers("/v1/chaos/**", "/v1/orders/*/resume")
                    .hasAuthority("SCOPE_admin")
                    .pathMatchers("/v1/debug/**", "/v1/audit", "/v1/ledger/**")
                    .hasAuthority("SCOPE_debug")
                    .anyExchange()
                    .authenticated())
        .oauth2ResourceServer(o -> o.jwt(j -> j.jwtDecoder(decoder)))
        .build();
  }

  @Bean
  RedisRateLimiter limiter() {
    return new RedisRateLimiter(60, 100);
  }

  @Bean
  KeyResolver subject() {
    return e -> e.getPrincipal().map(p -> p.getName());
  }

  @Bean
  RouteLocator routes(RouteLocatorBuilder builder, RedisRateLimiter limiter, KeyResolver subject) {
    var routes = builder.routes();
    Map.of(
            "order",
            new String[] {"/v1/orders", "/v1/orders/**", "/v1/products"},
            "inventory",
            new String[] {"/v1/stock", "/v1/stock/**", "/v1/reservations/**"},
            "payment",
            new String[] {"/v1/wallets/**", "/v1/ledger/**", "/v1/audit"},
            "notification",
            new String[] {"/v1/receipts"},
            "replay",
            new String[] {"/v1/debug/**", "/v1/chaos", "/v1/chaos/**"})
        .forEach(
            (role, paths) ->
                routes.route(
                    role,
                    r ->
                        r.path(paths)
                            .filters(
                                f ->
                                    f.removeRequestHeader("X-Actor")
                                        .addRequestHeader("X-Nexus-Route", role)
                                        .requestRateLimiter(
                                            c -> c.setRateLimiter(limiter).setKeyResolver(subject)))
                            .uri("http://" + role + ":8080")));
    return routes.build();
  }
}

@RestController
@ConditionalOnProperty(name = "demo", havingValue = "true")
class DemoSession {
  @Value("${JWT_SECRET}")
  String secret;

  @GetMapping("/v1/session")
  Map<String, String> session() throws JOSEException {
    var now = Instant.now();
    var token =
        new SignedJWT(
            new JWSHeader(JWSAlgorithm.HS256),
            new JWTClaimsSet.Builder()
                .issuer("nexus-demo")
                .audience("nexus")
                .subject("demo")
                .jwtID(UUID.randomUUID().toString())
                .claim("scope", "customer debug admin")
                .issueTime(Date.from(now))
                .expirationTime(Date.from(now.plusSeconds(3600)))
                .build());
    token.sign(new MACSigner(secret));
    return Map.of("token", token.serialize());
  }
}
