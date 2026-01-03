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

    private final int maxConnections;

    // userId -> 接続ごとの sink 集合
    private final ConcurrentMap<String, Set<Sinks.Many<ServerSentEvent<String>>>> sinks = new ConcurrentHashMap<>();
    private final AtomicInteger totalConnections = new AtomicInteger();

    SseSessionManager(@Value("${settings.sse.max-connections}") int maxConnections) {
        this.maxConnections = maxConnections;
    }

    public Flux<ServerSentEvent<String>> connect(String userId) {
        return Flux.defer(() -> {
            Sinks.Many<ServerSentEvent<String>> sink =
                    Sinks.many().multicast().onBackpressureBuffer();

            sinks.computeIfAbsent(userId, k -> ConcurrentHashMap.newKeySet()).add(sink);
            totalConnections.incrementAndGet();

            log.info("SUBSCRIBE userId={} sink={}", userId, System.identityHashCode(sink));

            return sink.asFlux()
                    .doFinally(sig -> {
                        sinks.computeIfPresent(userId, (k, set) -> {
                            set.remove(sink);
                            return set.isEmpty() ? null : set;
                        });
                        totalConnections.decrementAndGet();
                        log.info("DISCONNECT userId={} sink={}", userId, System.identityHashCode(sink));
                    });
        });
    }

    public void send(String userId, ServerSentEvent<String> event) {
        Set<Sinks.Many<ServerSentEvent<String>>> set = sinks.get(userId);
        if (set == null) return;

        for (var sink : set) {
            var r = sink.tryEmitNext(event);
            if (r.isFailure()) {
                log.warn("emit failed userId={} reason={}", userId, r);
            }
        }
    }

    public boolean canAcceptConnect() {
        return totalConnections.get() < maxConnections;
    }

    // --- テスト・監視用 ---

    /**
     * 指定セッションが登録済みか
     * 
     * @param userId ユーザーID
     * @return 登録済みなら true
     */
    boolean isRegistered(final String userId) {

        return this.sinks.containsKey(userId);
    }

    /**
     * 全セッションの合計接続数を取得
     * 
     * @return 合計接続数
     */
    public int totalConnectionCount() {

        return this.totalConnections.get();
    }
}
