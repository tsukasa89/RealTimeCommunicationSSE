package com.example.demo;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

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
    /** セッションごとの Sinks 管理 */
    private final ConcurrentHashMap<String, Sinks.Many<ServerSentEvent<String>>> sinks = new ConcurrentHashMap<>();
    /** グローバル接続数を管理 */
    private final AtomicInteger totalConnections = new AtomicInteger(0);
    /** {namespace}:{userId} 単位の接続数を管理 */
    private final ConcurrentHashMap<String, AtomicInteger> clientCount = new ConcurrentHashMap<>();
    /** デバッグログ有効フラグ */
    private final boolean isDebugLog = log.isDebugEnabled();

    /** コンストラクタ */
    SseSessionManager(@Value("${settings.sse.max-connections:10}") final int maxConnections) {

        this.maxConnections = maxConnections;
    }

    /**
     * 新規接続の登録
     * 
     * @param namespace 名前空間名
     * @param userId    ユーザーID
     * @return SSE Flux
     */
    Flux<ServerSentEvent<String>> connect(final String namespace, final String userId) {

        return this.registerConnection(namespace, userId);
    }

    /**
     * 接続登録の内部処理
     * 
     * @param namespace 名前空間名
     * @param userId    ユーザーID
     * @return SSE Flux
     */
    private Flux<ServerSentEvent<String>> registerConnection(String namespace, String userId) {

        final String sessionKey = this.buildSessionKey(namespace, userId);

        final Sinks.Many<ServerSentEvent<String>> sink = sinks.computeIfAbsent(sessionKey,
                k -> Sinks.many().multicast().directBestEffort());

        return sink.asFlux()
                .doOnSubscribe(s -> {

                    // グローバル接続カウントを増やす
                    this.totalConnections.incrementAndGet();

                    // namespace + userId 単位の接続カウントを増やす
                    this.clientCount.computeIfAbsent(sessionKey, id -> new AtomicInteger()).incrementAndGet();
                })
                .doFinally(signal -> {

                    this.unregisterConnection(sessionKey);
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

                if (isDebugLog) {
                
                    log.debug("cleanup sessionKey={}", sessionKey);
                }

                sinks.remove(sessionKey);

                return null;
            }

            return counter;
        });

        // グローバル接続カウントを減らす
        totalConnections.decrementAndGet();
    }

    /**
     * セッションキーの構築
     * 
     * @param namespace 名前空間名
     * @param userId    ユーザーID
     * @return セッションキー
     */
    private String buildSessionKey(final String namespace, final String userId) {

        return namespace + ":" + userId;
    }

    /**
     * SSE メッセージ送信
     * 
     * @param namespace 名前空間名
     * @param userId    ユーザーID
     * @param event     Server-Sent Event
     */
    void send(final String namespace, final String userId, final ServerSentEvent<String> event) {

        final String sessionKey = this.buildSessionKey(namespace, userId);

        final Sinks.Many<ServerSentEvent<String>> sink = this.sinks.get(sessionKey);

        if (sink != null) {

            if (isDebugLog) {
            
                log.debug("send() sessionKey={} event={}", sessionKey, event);
            }

            sink.tryEmitNext(event);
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
     * @param namespace 名前空間名
     * @param userId    ユーザーID
     * @return 登録済みなら true
     */
    boolean isRegistered(final String namespace, final String userId) {

        return this.sinks.containsKey(this.buildSessionKey(namespace, userId));
    }

    /**
     * 指定セッションのクライアント接続数を取得
     * 
     * @param namespace 名前空間名
     * @param userId    ユーザーID
     * @return クライアント接続数
     */
    public int clientConnectionCount(final String namespace, final String userId) {

        AtomicInteger cnt = this.clientCount.get(this.buildSessionKey(namespace, userId));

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
