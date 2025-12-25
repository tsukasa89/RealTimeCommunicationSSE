package com.example.demo;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.SignalType;
import reactor.core.publisher.Sinks;

/**
 * SSE セッション管理（ユーザー単位）
 * SSE Emitter 管理
 */
@Component
@Slf4j
public class SseSessionManager {

    private final ConcurrentHashMap<String, Sinks.Many<ServerSentEvent<String>>> sinks = new ConcurrentHashMap<>();

    private final ConcurrentHashMap<String, AtomicInteger> refCount = new ConcurrentHashMap<>();

    public Flux<ServerSentEvent<String>> connect(final String userId) {

        final Sinks.Many<ServerSentEvent<String>> sink = sinks.computeIfAbsent(userId,
                id -> Sinks.many().multicast().directBestEffort());

        // 接続カウントを増やす
        refCount.computeIfAbsent(userId, id -> new AtomicInteger()).incrementAndGet();

        return sink.asFlux()
                // 明示的な client disconnect
                .doOnCancel(() -> {

                    log.info("SSE cancelled userId={}", userId);

                    decrementAndCleanup(userId);
                })
                // 異常終了・完了時の保険
                .doFinally(signal -> {

                    if (signal != SignalType.CANCEL) {

                        log.info("SSE finally signal={} userId={}", signal, userId);

                        decrementAndCleanup(userId);
                    }
                });
    }

    private void decrementAndCleanup(final String userId) {

        refCount.computeIfPresent(userId, (k, counter) -> {

            int remaining = counter.decrementAndGet();

            if (remaining <= 0) {

                log.info("cleanup userId={}", userId);

                sinks.remove(userId);

                return null;
            }

            return counter;
        });
    }

    public void send(final String userId, final ServerSentEvent<String> event) {

        final Sinks.Many<ServerSentEvent<String>> sink = sinks.get(userId);

        if (sink != null) {

            log.info("send() userId={} event={}", userId, event);

            sink.tryEmitNext(event);
        }
    }

    // --- テスト・監視用 ---

    public boolean isRegistered(final String userId) {
        return sinks.containsKey(userId);
    }

    public int connectionCount(final String userId) {

        AtomicInteger cnt = refCount.get(userId);

        return cnt != null ? cnt.get() : 0;
    }
}
