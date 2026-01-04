package com.example.demo;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * SSE セッション管理（ユーザー単位）
 */
@Component
@Slf4j
public class SseSessionManager {

    private static final int BUFFER_SIZE = 500;

    private final int maxConnections;

    // userId -> 接続ごとの sink 集合
    private final ConcurrentMap<String, Set<Sinks.Many<ServerSentEvent<String>>>> sinks = new ConcurrentHashMap<>();

    private final AtomicInteger totalConnections = new AtomicInteger();

    public SseSessionManager(@Value("${settings.sse.max-connections}") int maxConnections) {

        this.maxConnections = maxConnections;
    }

    public Flux<ServerSentEvent<String>> connect(String userId) {
        return Flux.defer(() -> {
            Sinks.Many<ServerSentEvent<String>> sink = Sinks.many()
                    .multicast()
                    .onBackpressureBuffer(BUFFER_SIZE);

            sinks.computeIfAbsent(userId, k -> ConcurrentHashMap.newKeySet())
                    .add(sink);
            totalConnections.incrementAndGet();

            log.info("SSE SUBSCRIBE userId={} sink={}", userId,
                    System.identityHashCode(sink));

            return sink.asFlux()
                    .doFinally(signal -> {
                        sinks.computeIfPresent(userId, (k, set) -> {
                            set.remove(sink);
                            return set.isEmpty() ? null : set;
                        });
                        totalConnections.decrementAndGet();
                        log.info("SSE DISCONNECT userId={} sink={} signal={}",
                                userId,
                                System.identityHashCode(sink),
                                signal);
                    });
        });
    }

    /**
     * SSE イベント送信
     */
    public void send(String userId, ServerSentEvent<String> event) {
        Set<Sinks.Many<ServerSentEvent<String>>> set = sinks.get(userId);
        if (set == null)
            return;

        for (var sink : set) {
            Sinks.EmitResult result = sink.tryEmitNext(event);

            if (result.isFailure()) {
                log.warn("Backpressure overflow. Disconnect client userId={} reason={}",
                        userId, result);

                // overflow = 切断
                sink.tryEmitError(
                        new IllegalStateException("Backpressure overflow"));
            }
        }
    }

    public boolean canAcceptConnect() {
        return totalConnections.get() < maxConnections;
    }

    // --- 監視用 ---

    public int totalConnectionCount() {
        return totalConnections.get();
    }
}
