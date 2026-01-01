package com.example.demo.loadtest;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.example.demo.NotifyRequestDto;

import lombok.extern.slf4j.Slf4j;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;

/**
 * SSE ロードテスト実行クラス
 */
@Component
@Slf4j
class SseLoadTestRunner {

    private final String baseUrl;
    private final int clients;
    private final int publishRateMs;
    private final int testDurationMinutes;

    /**
     * コンストラクタ
     * 
     * @param baseUrl             ベースURL
     * @param clients             接続クライアント数
     * @param publishRateMs       publish rate（ミリ秒）
     * @param testDurationMinutes テスト継続時間（分）
     */
    SseLoadTestRunner(
            @Value("${loadtest.base-url}") final String baseUrl,
            @Value("${loadtest.clients}") final int clients,
            @Value("${loadtest.publish-rate-ms}") final int publishRateMs,
            @Value("${loadtest.test-duration-minutes}") final int testDurationMinutes) {

        this.baseUrl = baseUrl;
        this.clients = clients;
        this.publishRateMs = publishRateMs;
        this.testDurationMinutes = testDurationMinutes;
    }

    /**
     * テスト実行
     * 
     * @throws Exception 例外
     */
    void run() throws Exception {

        final AtomicLong received = new AtomicLong(0);

        final AtomicLong publishSuccess = new AtomicLong();
        final AtomicLong publishFailure = new AtomicLong();
        final PublishClient publishClient = new PublishClient(this.baseUrl, publishSuccess, publishFailure);

        /* --- SSE 接続 --- */
        final Disposable d = Flux.range(0, this.clients)
                .delayElements(Duration.ofMillis(10))
                .flatMap(
                        i -> new SseLoadClient(this.baseUrl, received).connect("user-" + i)
                                .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1))),
                        this.clients)
                .subscribe();
        log.info("SSE clients connected: {}", this.clients);

        /* --- publish ループ --- */
        final ScheduledExecutorService publichScheduler = Executors.newSingleThreadScheduledExecutor();
        publichScheduler.scheduleAtFixedRate(() -> {

            int idx = ThreadLocalRandom.current().nextInt(this.clients);
            final var request = new NotifyRequestDto("user-" + idx, Map.of("message", "hello"));
            publishClient.send(request);
        }, 0, this.publishRateMs, TimeUnit.MILLISECONDS);

        /* --- 統計ログ --- */
        final ScheduledExecutorService logScheduler = Executors.newSingleThreadScheduledExecutor();
        logScheduler.scheduleAtFixedRate(() -> {

            log.info("[STAT] received={}, publishSuccess={}, publishFailure={}",
                    received.get(), publishSuccess.get(), publishFailure.get());
        }, 10, 10, TimeUnit.SECONDS);

        /* ---　テスト継続 --- */
        Thread.sleep(TimeUnit.MINUTES.toMillis(this.testDurationMinutes));

        /* --- 終了 --- */
        d.dispose();
        publichScheduler.shutdownNow();
        logScheduler.shutdownNow();

        System.out.println("Load test finished.");
    }
}
