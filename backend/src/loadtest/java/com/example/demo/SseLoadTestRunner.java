package com.example.demo;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

import lombok.extern.slf4j.Slf4j;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;

/**
 * SSE ロードテスト実行クラス
 */
@Slf4j
public class SseLoadTestRunner {

    private static final int CLIENTS = 1000;
    private static final int PUBLISH_RATE_MS = 50;
    private static final int TEST_DURATION_MINUTES = 10;

    /**
     * メインメソッド
     * 
     * @param args 引数
     * @throws Exception 例外
     */
    public static void main(String[] args) throws Exception {

        final String baseUrl = "http://localhost:8080";

        final AtomicLong received = new AtomicLong(0);

        final AtomicLong publishSuccess = new AtomicLong();
        final AtomicLong publishFailure = new AtomicLong();
        final PublishClient publishClient = new PublishClient(baseUrl, publishSuccess, publishFailure);

        /* --- SSE 接続 --- */
        final Disposable d = Flux.range(0, CLIENTS)
                .delayElements(Duration.ofMillis(10))
                .flatMap(
                        i -> new SseLoadClient(baseUrl, received).connect("user-" + i)
                                .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1))),
                        CLIENTS)
                .subscribe();
        log.info("SSE clients connected: {}", CLIENTS);

        /* --- publish ループ --- */
        final ScheduledExecutorService publichScheduler = Executors.newSingleThreadScheduledExecutor();
        publichScheduler.scheduleAtFixedRate(() -> {

            int idx = ThreadLocalRandom.current().nextInt(CLIENTS);
            final var request = new NotifyRequestDto("user-" + idx, Map.of("message", "hello"));
            publishClient.send(request);
        }, 0, PUBLISH_RATE_MS, TimeUnit.MILLISECONDS);

        /* --- 統計ログ --- */
        final ScheduledExecutorService logScheduler = Executors.newSingleThreadScheduledExecutor();
        logScheduler.scheduleAtFixedRate(() -> {

            log.info("[STAT] received={}, publishSuccess={}, publishFailure={}",
                    received.get(), publishSuccess.get(), publishFailure.get());
        }, 10, 10, TimeUnit.SECONDS);

        Thread.sleep(TimeUnit.MINUTES.toMillis(TEST_DURATION_MINUTES));

        d.dispose();
        publichScheduler.shutdownNow();
        logScheduler.shutdownNow();

        System.out.println("Load test finished.");
    }
}
