package com.example.demo.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer;

/**
 * Redis 設定
 */
@Configuration
@Profile("!loadtest")
class RedisConfig {

    /**
     * ReactiveRedisMessageListenerContainer Bean 定義
     * 
     * @param connectionFactory ReactiveRedisConnectionFactory
     * @return ReactiveRedisMessageListenerContainer
     */
    @Bean
    ReactiveRedisMessageListenerContainer reactiveRedisMessageListenerContainer(
            final ReactiveRedisConnectionFactory connectionFactory) {

        return new ReactiveRedisMessageListenerContainer(connectionFactory);
    }
}
