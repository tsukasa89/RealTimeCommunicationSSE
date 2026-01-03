package com.example.demo;

import java.util.Deque;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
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

    /** 最大接続数 */
    private final int maxConnections;

    /** リアルタイム配信用 Sink */
    private final ConcurrentMap<String, Set<Sinks.Many<ServerSentEvent<String>>>> sinks = new ConcurrentHashMap<>();
    /** 再送用イベント履歴（ユーザー単位） */
    private final ConcurrentMap<String, Deque<ServerSentEvent<String>>> history = new ConcurrentHashMap<>();

    /** グローバル接続数 */
    private final AtomicInteger totalConnections = new AtomicInteger(0);

    /** userId 単位の接続数 */
    private final ConcurrentMap<String, AtomicInteger> clientCount = new ConcurrentHashMap<>();

    SseSessionManager(
            @Value("${settings.sse.max-connections}") int maxConnections) {

        this.maxConnections = maxConnections;
    }

    // =========================
    // 接続処理
    // =========================

    public Flux<ServerSentEvent<String>> connect(String userId, String lastEventId) {

        Deque<ServerSentEvent<String>> events = history.getOrDefault(userId, new ConcurrentLinkedDeque<>());

        Flux<ServerSentEvent<String>> replay = Flux.fromIterable(events)
                .filter(e -> lastEventId == null ||
                        (e.id() != null && e.id().compareTo(lastEventId) > 0));

        return Flux.concat(
                replay,
                Flux.defer(() -> {

                    Sinks.Many<ServerSentEvent<String>> sink = Sinks.many().multicast().onBackpressureBuffer();

                    sinks.computeIfAbsent(userId, k -> ConcurrentHashMap.newKeySet())
                            .add(sink);

                    log.info("SUBSCRIBED userId={} sink={}",
                            userId, System.identityHashCode(sink));

                    totalConnections.incrementAndGet();
                    clientCount
                            .computeIfAbsent(userId, id -> new AtomicInteger())
                            .incrementAndGet();

                    return sink.asFlux()
                            .doFinally(sig -> unregisterConnection(userId, sink));
                }));
    }

    private void unregisterConnection(String userId, Sinks.Many<ServerSentEvent<String>> sink) {

        sinks.computeIfPresent(userId, (k, set) -> {
            set.remove(sink);
            return set.isEmpty() ? null : set;
        });

        totalConnections.decrementAndGet();
    }

    // =========================
    // イベント送信
    // =========================

    void send(String userId, ServerSentEvent<String> event) {

        Set<Sinks.Many<ServerSentEvent<String>>> set = sinks.get(userId);

        if (set != null) {
            for (Sinks.Many<ServerSentEvent<String>> sink : set) {
                Sinks.EmitResult result = sink.tryEmitNext(event);
                if (result.isFailure()) {
                    log.warn("emit failed userId={} reason={}", userId, result);
                }
            }
        }
    }

    // =========================
    // 接続制御
    // =========================

    boolean canAcceptConnect() {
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
     * 指定セッションのクライアント接続数を取得
     * 
     * @param userId ユーザーID
     * @return クライアント接続数
     */
    public int clientConnectionCount(final String userId) {

        AtomicInteger cnt = this.clientCount.get(userId);

        return cnt != null ? cnt.get() : 0;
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
