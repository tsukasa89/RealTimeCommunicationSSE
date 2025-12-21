package com.example.demo;

import java.util.concurrent.ConcurrentHashMap;

import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * SSE セッション管理（ユーザー単位）
 * SSE Emitter 管理
 */
@Component
@Slf4j
public class UserSseManager {

    private final ConcurrentHashMap<String, Sinks.Many<ServerSentEvent<String>>> sinks = new ConcurrentHashMap<>();
    // 接続数をカウントして管理する
    private final ConcurrentHashMap<String, Integer> refCount = new ConcurrentHashMap<>();

    public Flux<ServerSentEvent<String>> connect(String userId) {
        Sinks.Many<ServerSentEvent<String>> sink = sinks.computeIfAbsent(userId,
                id -> Sinks.many().multicast().onBackpressureBuffer());

        refCount.merge(userId, 1, Integer::sum);

        return sink.asFlux()
                .doFinally(signal -> {
                    refCount.computeIfPresent(userId, (k, v) -> {
                        if (v <= 1) {
                            sinks.remove(userId);
                            return null;
                        } else {
                            return v - 1;
                        }
                    });
                });
    }

    public void send(String userId, ServerSentEvent<String> event) {

        Sinks.Many<ServerSentEvent<String>> sink = sinks.get(userId);
        if (sink != null) {
            log.info("send() event={}", event);
            sink.tryEmitNext(event);
        }
    }
}
