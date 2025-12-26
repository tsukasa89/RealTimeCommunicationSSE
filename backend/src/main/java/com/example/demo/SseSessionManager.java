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

    public Flux<ServerSentEvent<String>> connect(final String namespace, final String userId) {

        final Sinks.Many<ServerSentEvent<String>> sink = sinks.computeIfAbsent(userId,
                id -> Sinks.many().multicast().directBestEffort());

        // 接続カウントを増やす
        final String sessionKey = buildSessionKey(namespace, userId);
        refCount.computeIfAbsent(sessionKey, id -> new AtomicInteger()).incrementAndGet();

        
        return sink.asFlux()
                .doFinally(signal -> {

                    if (signal != SignalType.CANCEL) {

                        log.info("SSE finally signal={} sessionKey={}", signal, sessionKey);

                        cleanup(sessionKey);
                    }
                });
    }

    private void cleanup(final String sessionKey) {

        refCount.computeIfPresent(sessionKey, (k, counter) -> {

            int remaining = counter.decrementAndGet();

            if (remaining <= 0) {

                log.info("cleanup sessionKey={}", sessionKey);

                sinks.remove(sessionKey);

                return null;
            }

            return counter;
        });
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

    // --- テスト・監視用 ---

    public boolean isRegistered(final String namespace, final String userId) {
        return sinks.containsKey(buildSessionKey(namespace, userId));
    }

    public int connectionCount(final String namespace, final String userId) {

        AtomicInteger cnt = refCount.get(buildSessionKey(namespace, userId));

        return cnt != null ? cnt.get() : 0;
    }
}
