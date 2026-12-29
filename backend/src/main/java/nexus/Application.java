package nexus;

import java.util.*;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.web.SecurityFilterChain;

@SpringBootApplication
@EnableScheduling
public class Application {
  public static void main(String[] args) {
    SpringApplication.run(Application.class, args);
  }

  @Bean
  SecurityFilterChain auth(HttpSecurity http, @Value("${JWT_SECRET}") String secret)
      throws Exception {
    var decoder =
        NimbusJwtDecoder.withSecretKey(new SecretKeySpec(secret.getBytes(), "HmacSHA256")).build();
    decoder.setJwtValidator(
        new org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator<Jwt>(
            JwtValidators.createDefaultWithIssuer("nexus-demo"),
            new JwtClaimValidator<java.util.List<String>>(
                "aud", aud -> aud != null && aud.contains("nexus"))));
    return http.csrf(c -> c.disable())
        .authorizeHttpRequests(
            a ->
                a.requestMatchers("/actuator/**")
                    .permitAll()
                    .requestMatchers("/v1/chaos/**", "/v1/chaos", "/v1/orders/*/resume")
                    .hasAuthority("SCOPE_admin")
                    .requestMatchers("/v1/debug/**", "/v1/ledger/**", "/v1/audit")
                    .hasAuthority("SCOPE_debug")
                    .anyRequest()
                    .hasAuthority("SCOPE_customer"))
        .oauth2ResourceServer(s -> s.jwt(j -> j.decoder(decoder)))
        .build();
  }

  @Bean
  KafkaAdmin.NewTopics topics() {
    return new KafkaAdmin.NewTopics(
        Arrays.stream(Bus.ALL)
            .map(
                t ->
                    TopicBuilder.name(t)
                        .partitions(6)
                        .replicas(1)
                        .config(
                            "retention.ms",
                            String.valueOf(
                                86400000L
                                    * (t.equals(Bus.OE) ? 30 : t.contains("commands") ? 7 : 14)))
                        .build())
            .toArray(org.apache.kafka.clients.admin.NewTopic[]::new));
  }
}
