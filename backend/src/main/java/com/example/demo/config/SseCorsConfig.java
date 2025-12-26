package com.example.demo.config;

import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.web.reactive.config.CorsRegistry;
import org.springframework.web.reactive.config.WebFluxConfigurer;

/**
 * SSE CORS 設定
 */
@Configuration
class SseCorsConfig implements WebFluxConfigurer {

    /** CORS 許可オリジンリスト */
    private final List<String> corsAllowedOrigins;

    /** コンストラクタ */
    SseCorsConfig(@Value("${settings.sse.cors.allowed-origins:}") final List<String> corsAllowedOrigins) {

        this.corsAllowedOrigins = corsAllowedOrigins;
    }

    /**
     * CORS 設定の追加
     * 
     * @param registry CorsRegistry
     */
    @Override
    public void addCorsMappings(final CorsRegistry registry) {

        final var registration = registry.addMapping("/sse/**")
                .allowedMethods(HttpMethod.GET.name());

        if (!corsAllowedOrigins.isEmpty()) {

            registration.allowedOrigins(corsAllowedOrigins.toArray(new String[0]));
        }
    }
}
