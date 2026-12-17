package org.studentdiscounts.submission.config;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationFilter;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.AccessDeniedHandler;
import org.springframework.security.web.context.SecurityContextHolderFilter;
import org.springframework.security.web.csrf.CookieCsrfTokenRepository;
import org.springframework.security.web.csrf.CsrfException;
import tools.jackson.databind.ObjectMapper;

/**
 * Stateless HTTP authorization and request boundaries; JWT and CORS have dedicated configurations.
 */
@Configuration(proxyBeanMethods = false)
@EnableMethodSecurity
@EnableWebSecurity
@Import({
  JwtSecurityConfiguration.class,
  SubmissionCorsConfiguration.class,
  SubmissionConfiguration.class
})
public class SecurityConfig {
  @Bean
  SecurityFilterChain securityFilterChain(
      HttpSecurity http,
      JwtDecoder decoder,
      JwtAuthenticationConverter converter,
      ObjectMapper mapper,
      PostgresRateLimiter rateLimiter,
      SubmissionProperties properties)
      throws Exception {
    AccessDeniedHandler forbidden =
        (request, response, failure) ->
            SecurityProblems.write(
                mapper, request, response, 403, "FORBIDDEN", "Insufficient permissions");
    // Resource-server bearer requests are exempted by Spring; other requests stay protected.
    return http.csrf(csrf -> csrf.csrfTokenRepository(new CookieCsrfTokenRepository()))
        .cors(Customizer.withDefaults())
        .sessionManagement(
            session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .requestCache(AbstractHttpConfigurer::disable)
        .formLogin(AbstractHttpConfigurer::disable)
        .httpBasic(AbstractHttpConfigurer::disable)
        .logout(AbstractHttpConfigurer::disable)
        .authorizeHttpRequests(access ->
            access
                .requestMatchers("/actuator/health", "/actuator/health/**", "/openapi.yaml")
                .permitAll()
                .requestMatchers("/actuator/**")
                .hasRole("SENIOR_MODERATOR")
                .anyRequest()
                .authenticated())
        .exceptionHandling(errors ->
            errors
                .authenticationEntryPoint((request, response, failure) ->
                    rejectBearer(mapper, request, response, "Bearer"))
                .accessDeniedHandler((request, response, failure) -> {
                  // CSRF runs before authentication; preserve the bearer-only API's 401 contract.
                  if (failure instanceof CsrfException) {
                    rejectBearer(mapper, request, response, "Bearer");
                  } else {
                    forbidden.handle(request, response, failure);
                  }
                }))
        .oauth2ResourceServer(resource ->
            resource
                .jwt(jwt -> jwt.decoder(decoder).jwtAuthenticationConverter(converter))
                .authenticationEntryPoint((request, response, failure) ->
                    rejectBearer(mapper, request, response, "Bearer error=\"invalid_token\""))
                .accessDeniedHandler(forbidden))
        .addFilterBefore(new CorrelationFilter(), SecurityContextHolderFilter.class)
        .addFilterBefore(
            new RequestBodyLimitFilter(properties.limits().maxBodyBytes(), mapper),
            BearerTokenAuthenticationFilter.class)
        .addFilterAfter(
            new UserRateLimitFilter(rateLimiter, mapper), BearerTokenAuthenticationFilter.class)
        .build();
  }

  private static void rejectBearer(
      ObjectMapper mapper,
      HttpServletRequest request,
      HttpServletResponse response,
      String challenge)
      throws IOException {
    response.setHeader("WWW-Authenticate", challenge);
    SecurityProblems.write(
        mapper, request, response, 401, "UNAUTHORIZED", "A valid bearer token is required");
  }
}
