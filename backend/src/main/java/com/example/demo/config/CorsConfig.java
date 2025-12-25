package com.example.demo.config;

import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.web.reactive.config.CorsRegistry;
import org.springframework.web.reactive.config.WebFluxConfigurer;

@Configuration
public class CorsConfig implements WebFluxConfigurer {

    @Value("${settings.sse.cors.allowed-origins:}")
    private List<String> corsAllowedOrigins;

    @Override
    public void addCorsMappings(final CorsRegistry registry) {

        var registration = registry.addMapping("/sse/**")
                .allowedMethods(HttpMethod.GET.name());

        if (!corsAllowedOrigins.isEmpty()) {

            registration.allowedOrigins(corsAllowedOrigins.toArray(new String[0]));
        }
    }
}
