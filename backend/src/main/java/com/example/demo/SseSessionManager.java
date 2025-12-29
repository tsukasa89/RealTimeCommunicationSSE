package com.example.demo;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.TimeoutException;

import org.springframework.beans.factory.annotation.Value;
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
public class SseSessionManager {

    /** 最大接続数 */
    private final int maxConnections;
    /** クライアントタイムアウト(ms) */
    private final long clientTimeout;
    /** セッションごとの Sinks 管理 */
    private final ConcurrentMap<String, Sinks.Many<ServerSentEvent<String>>> sinks = new ConcurrentHashMap<>();
    /** グローバル接続数を管理 */
    private final AtomicInteger totalConnections = new AtomicInteger(0);
    /** {namespace}:{userId} 単位の接続数を管理 */
    private final ConcurrentMap<String, AtomicInteger> clientCount = new ConcurrentHashMap<>();

    /** コンストラクタ */
    SseSessionManager(
            @Value("${settings.sse.max-connections:10}") final int maxConnections,
            @Value("${settings.sse.client-timeout-ms:30000}") final long clientTimeout) {

        this.maxConnections = maxConnections;
        this.clientTimeout = clientTimeout;
    }

    /**
     * 新規接続の登録
     * 
     * @param userId ユーザーID
     * @return SSE Flux
     */
    Flux<ServerSentEvent<String>> connect(final String userId) {

        return this.registerConnection(userId);
    }

    /**
     * 接続登録の内部処理
     * 
     * @param userId ユーザーID
     * @return SSE Flux
     */
    private Flux<ServerSentEvent<String>> registerConnection(String userId) {

        final Sinks.Many<ServerSentEvent<String>> sink = this.sinks.computeIfAbsent(userId,
                k -> Sinks.many().multicast().directBestEffort());

        return sink.asFlux()
                .timeout(Duration.ofMillis(this.clientTimeout))
                .doOnError(TimeoutException.class,
                        e -> log.warn("slow SSE client detected (timeout) userId={}", userId))
                .onErrorResume(
                        // TimeoutException 発生時は接続を終了する
                        TimeoutException.class, e -> Flux.empty())
                .doOnSubscribe(s -> {

                    // グローバル接続カウントを増やす
                    this.totalConnections.incrementAndGet();

                    // userId 単位の接続カウントを増やす
                    this.clientCount.computeIfAbsent(userId, id -> new AtomicInteger()).incrementAndGet();
                })
                .doOnCancel(() -> {

                    if (log.isDebugEnabled()) {
                        log.warn("SSE doOnCancel userId={}", userId);
                    }
                })
                .doOnError(e -> {

                    if (log.isDebugEnabled()) {
                        log.warn("SSE doOnError userId={}", userId, e);
                    }
                })
                .doFinally(signal -> {

                    this.unregisterConnection(userId);
                });
    }

    /**
     * 接続解除の内部処理
     * 
     * @param sessionKey セッションキー
     */
    private void unregisterConnection(final String sessionKey) {

        // {namespace}:{userId} 単位の接続カウントを減らす
        this.clientCount.computeIfPresent(sessionKey, (k, counter) -> {

            int remaining = counter.decrementAndGet();

            if (remaining <= 0) {

                log.debug("cleanup sessionKey={}", sessionKey);

                Sinks.Many<ServerSentEvent<String>> sink = this.sinks.remove(sessionKey);
                if (sink != null) {

                    sink.tryEmitComplete();
                }

                return null;
            }

            return counter;
        });

        // グローバル接続カウントを減らす
        this.totalConnections.decrementAndGet();
    }

    /**
     * SSE メッセージ送信
     * 
     * @param userId ユーザーID
     * @param event  Server-Sent Event
     */
    void send(final String userId, final ServerSentEvent<String> event) {

        final Sinks.Many<ServerSentEvent<String>> sink = this.sinks.get(userId);

        if (sink != null) {

            if (log.isDebugEnabled()) {
                log.debug("send() userId={} event={}", userId, event);
            }

            var result = sink.tryEmitNext(event);

            if (result.isFailure()) {
                log.warn("emit failed userId={} reason={}", userId, result);
            }
        }
    }

    /**
     * 新規接続を受け入れ可能か
     * 
     * @return 受け入れ可能なら true
     */
    boolean canAcceptConnect() {

        return this.totalConnections.get() < this.maxConnections;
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
