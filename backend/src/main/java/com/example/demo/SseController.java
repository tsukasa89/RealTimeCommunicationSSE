package com.example.demo;

import java.time.Duration;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import io.swagger.v3.oas.annotations.Hidden;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * SSE Controller
 */
@RestController
@Tag(name = "SSE API", description = "SSE API")
@Slf4j
class SseController {

    /** SSE セッション管理 */
    private final SseSessionManager sessionManager;
    /** Redis テンプレート */
    private final ReactiveStringRedisTemplate redisTemplate;
    /** SSE メッセージファクトリ */
    private final SseMessageFactory messageFactory;
    /** 名前空間名 */
    private final String namespace;
    /** ハートビート間隔(ms) */
    private final long heartbeatInterval;

    /**
     * コンストラクタ
     * 
     * @param sessionManager    SSE セッションマネージャ
     * @param redisTemplate     Redis テンプレート
     * @param messageFactory    SSE メッセージファクトリ
     * @param namespace         名前空間名
     * @param heartbeatInterval ハートビート間隔(ms)
     * @param clientTimeout     クライアントタイムアウト(ms)
     */
    SseController(
            final SseSessionManager sessionManager,
            final ReactiveStringRedisTemplate redisTemplate,
            final SseMessageFactory messageFactory,
            @Value("${settings.sse.namespace}") final String namespace,
            @Value("${settings.sse.heartbeat-interval-ms}") final long heartbeatInterval) {

        this.sessionManager = sessionManager;
        this.redisTemplate = redisTemplate;
        this.messageFactory = messageFactory;
        this.namespace = namespace;
        this.heartbeatInterval = heartbeatInterval;
    }

    /**
     * SSE 接続エンドポイント
     * <p>
     * Swagger 除外
     * </p>
     * 
     * @param response    HTTP レスポンス
     * @param userId      ユーザーID
     * @param lastEventId クライアントの最終受信イベントID
     * @return SSE Flux
     */
    @Hidden
    @GetMapping(value = "/sse/connect", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    Flux<ServerSentEvent<String>> connect(
            final ServerHttpResponse response,
            @RequestParam final String userId,
            @RequestHeader(value = "Last-Event-ID", required = false) final String lastEventId) {

        // 接続数チェック
        if (!this.sessionManager.canAcceptConnect()) {

            response.setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);

            return Flux.error(
                    new IllegalStateException("SSE server is full"));
        }

        // SSE 推奨ヘッダ
        response.getHeaders().add(HttpHeaders.CACHE_CONTROL, "no-cache");
        response.getHeaders().add("X-Accel-Buffering", "no"); // Ingress/Nginx 対策
        // Connection ヘッダは設定しない（WebFlux/Proxy に任せる）

        if (log.isDebugEnabled()) {
            log.debug("SSE connect userId={}, lastEventId={}", userId, lastEventId);
        }

        // ユーザ別 SSE ストリーム
        String streamKey = "sse:" + namespace + ":events";

        // Redis replay
        Flux<ServerSentEvent<String>> replay = lastEventId == null
                ? Flux.empty()
                : readFrom(redisTemplate, streamKey,
                        lastEventId)
                        .skip(1)
                        .map(r -> ServerSentEvent.<String>builder()
                                .id(r.getId().getValue())
                                .event("message")
                                .data((String) r.getValue().get("payload"))
                                .build());

        // live
        Flux<ServerSentEvent<String>> live = Flux.defer(() -> sessionManager.connect(userId));

        // Replay → Live を直列化
        Flux<ServerSentEvent<String>> main = replay.concatWith(live);

        // heartbeat（接続維持 + フロント監視用）
        final Flux<ServerSentEvent<String>> heartbeat = Flux
                .interval(Duration.ZERO, Duration.ofMillis(this.heartbeatInterval))
                .map(t -> {
                    long now = System.currentTimeMillis();

                    if (log.isDebugEnabled()) {
                        log.debug("SSE heartbeat emit userId={}, tick={}, ts={}",
                                userId, t, now);
                    }

                    return ServerSentEvent.<String>builder()
                            .event("heartbeat")
                            .data("{\"type\":\"heartbeat\",\"timestamp\":" + System.currentTimeMillis() + "}")
                            .build();
                });

        return Flux.merge(main, heartbeat)
                .doOnSubscribe(s -> {

                    if (log.isDebugEnabled()) {
                        log.debug("SSE subscribe start userId={}", userId);
                    }
                })
                .doFinally(signal -> {

                    if (log.isDebugEnabled()) {
                        log.debug("SSE disconnected userId={}, signal={}", userId, signal);
                    }
                });
    }

    @SuppressWarnings("unchecked")
    private Flux<MapRecord<String, Object, Object>> readFrom(
            ReactiveStringRedisTemplate redisTemplate,
            String streamKey,
            String lastEventId) {

        return redisTemplate.opsForStream()
                .read(StreamReadOptions.empty(),
                        StreamOffset.create(streamKey, toReadOffset(lastEventId)));
    }

    private ReadOffset toReadOffset(String lastEventId) {
        if (lastEventId == null) {
            return ReadOffset.latest();
        }

        // Redis Stream ID 形式チェック
        if (!lastEventId.matches("\\d+-\\d+")) {
            throw new IllegalArgumentException("Invalid Redis Stream ID: " + lastEventId);
        }

        return ReadOffset.from(lastEventId);
    }

    /**
     * 通知エンドポイント
     * 
     * @param payload 通知ペイロード
     * @return Mono<Void>
     */
    @Operation(summary = "通知", description = "通知します")
    @PostMapping(value = "/api/notify", consumes = MediaType.APPLICATION_JSON_VALUE)
    Mono<Void> notify(@RequestBody final NotifyRequestDto payload) {

        if (log.isDebugEnabled()) {
            log.debug("notify request={}", payload);
        }

        final String streamKey = "sse:" + this.namespace + ":events";

        final String messageJson = this.messageFactory.buildMessageJson(
                this.namespace, payload.getUserId(), payload.getData());

        final Map<String, String> record = Map.of(
                "payload", messageJson);

        return redisTemplate
                .opsForStream()
                .add(streamKey, record)
                .doOnNext(id -> log.debug("Stream add success. id={}", id))
                .onErrorMap(ex -> {

                    log.error("Redis publish failed. reason={}", ex.getMessage());

                    return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Redis error");
                })
                .then();

    }
}
