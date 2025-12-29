package com.example.demo.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Jackson 設定クラス
 */
@Configuration
class JacksonConfig {

    /**
     * ObjectMapper Bean 定義
     * 
     * @return ObjectMapper インスタンス
     */
    @Bean
    ObjectMapper objectMapper() {

        final var result = new ObjectMapper();

        // Java 8 の日付・時刻 API をサポート
        result.registerModule(new JavaTimeModule());

        return result;
    }
}
