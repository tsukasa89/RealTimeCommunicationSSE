package com.example.demo;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;


@Component
@ConditionalOnProperty(name = "settings.scheduling.job.sse-session-monitor.enabled", havingValue = "true")
@Slf4j
class SseSessionMonitor {

    private final SseSessionManager sessionManager;

    /** コンストラクタ */
    SseSessionMonitor(final SseSessionManager sessionManager) {

        this.sessionManager = sessionManager;
    }

    @Scheduled(cron = "${settings.scheduling.job.sse-session-monitor.cron}")
    @Async
    void asyncExecute() {

        log.info("SSE Tocal Connections: {}", sessionManager.totalConnectionCount());
    }
}
