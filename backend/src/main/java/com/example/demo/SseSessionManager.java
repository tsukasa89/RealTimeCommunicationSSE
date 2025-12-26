package com.example.demo;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.beans.factory.annotation.Value;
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

    @Value("${settings.sse.max-connections:10}")
    private int maxConnections;

    private final ConcurrentHashMap<String, Sinks.Many<ServerSentEvent<String>>> sinks = new ConcurrentHashMap<>();

    /** グローバル接続数を管理 */
    private final AtomicInteger totalConnections = new AtomicInteger(0);

    /** namespace + userId 単位の接続数を管理 */
    private final ConcurrentHashMap<String, AtomicInteger> clientCount = new ConcurrentHashMap<>();

    public Flux<ServerSentEvent<String>> connect(final String namespace, final String userId) {

        final Sinks.Many<ServerSentEvent<String>> sink = sinks.computeIfAbsent(userId,
                id -> Sinks.many().multicast().directBestEffort());

        final String sessionKey = buildSessionKey(namespace, userId);

        return sink.asFlux()
                .doOnSubscribe(s -> {

                    // グローバル接続カウントを増やす
                    this.totalConnections.incrementAndGet();

                    // namespace + userId 単位の接続カウントを増やす
                    clientCount.computeIfAbsent(sessionKey, id -> new AtomicInteger()).incrementAndGet();
                })
                .doFinally(signal -> {

                    if (signal != SignalType.CANCEL) {

                        log.info("SSE finally signal={} sessionKey={}", signal, sessionKey);

                        cleanup(sessionKey);
                    }
                });
    }

    private void cleanup(final String sessionKey) {

        // namespace + userId 単位の接続カウントを減らす
        clientCount.computeIfPresent(sessionKey, (k, counter) -> {

            int remaining = counter.decrementAndGet();

            if (remaining <= 0) {

                log.info("cleanup sessionKey={}", sessionKey);

                sinks.remove(sessionKey);

                return null;
            }

            return counter;
        });

        // グローバル接続カウントを減らす
        totalConnections.decrementAndGet();
    }

    static private String buildSessionKey(final String namespace, final String userId) {

        return namespace + ":" + userId;
    }

    public void send(final String namespace, final String userId, final ServerSentEvent<String> event) {

        final String sessionKey = buildSessionKey(namespace, userId);

        final Sinks.Many<ServerSentEvent<String>> sink = sinks.get(sessionKey);

        if (sink != null) {

            log.info("send() sessionKey={} event={}", sessionKey, event);

            sink.tryEmitNext(event);
        }
    }

    public boolean canAcceptGlobal() {

        return totalConnections.get() < this.maxConnections;
    }
    // --- テスト・監視用 ---

    public boolean isRegistered(final String namespace, final String userId) {

        return sinks.containsKey(buildSessionKey(namespace, userId));
    }

    public int connectionCount(final String namespace, final String userId) {

        AtomicInteger cnt = clientCount.get(buildSessionKey(namespace, userId));

        return cnt != null ? cnt.get() : 0;
    }
}
