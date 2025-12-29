package com.example.demo.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * スケジューリング設定クラス
 */
@Configuration
@EnableScheduling
@EnableAsync
@ConditionalOnProperty(name = "settings.scheduling.enabled", havingValue = "true")
class SchedulingConfig {

}
