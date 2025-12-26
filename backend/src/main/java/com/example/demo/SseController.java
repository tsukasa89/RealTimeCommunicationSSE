package com.example.demo;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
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
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * SSE Controller
 */
@RestController
@RequestMapping("/sse")
@Slf4j
class SseController {

    private final SseSessionManager sessionManager;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final SseMessageFactory messageFactory;

    @Value("${settings.sse.namespace:'default'}")
    private String namespace;

    @Value("${settings.sse.heartbeat-interval-ms:15000}")
    private long heartbeatInterval;

    SseController(
            SseSessionManager sessionManager,
            ReactiveStringRedisTemplate redisTemplate,
            SseMessageFactory messageFactory) {

        this.sessionManager = sessionManager;
        this.redisTemplate = redisTemplate;
        this.messageFactory = messageFactory;
    }

    @GetMapping(value = "/connect", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    Flux<ServerSentEvent<String>> connect(
            final ServerHttpResponse response,
            @RequestParam final String userId,
            @RequestHeader(value = "Last-Event-ID", required = false) final String lastEventId) {

        // 接続数チェック
        if (!sessionManager.canAcceptGlobal()) {

            response.setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);

            return Flux.error(
                    new IllegalStateException("SSE server is full"));
        }

        // SSE 推奨ヘッダ
        response.getHeaders().add(HttpHeaders.CACHE_CONTROL, "no-cache");
        response.getHeaders().add("X-Accel-Buffering", "no"); // Ingress/Nginx 対策
        // Connection ヘッダは設定しない（WebFlux/Proxy に任せる）

        log.info("SSE connect userId={}, lastEventId={}", userId, lastEventId);

        // ユーザ別 SSE ストリーム
        final Flux<ServerSentEvent<String>> stream = sessionManager.connect(namespace, userId);

        // heartbeat（接続維持 + フロント監視用）
        final Flux<ServerSentEvent<String>> heartbeat = Flux.interval(Duration.ofMillis(heartbeatInterval))
                .map(t -> ServerSentEvent.<String>builder()
                        .event("heartbeat")
                        .comment("keep-alive")
                        .build());

        return Flux.merge(stream, heartbeat)
                .doOnSubscribe(s -> log.info("SSE subscribed userId={}", userId))
                .doFinally(signal -> log.info("SSE disconnected userId={}, signal={}", userId, signal));
    }

    @PostMapping(value = "/notify", consumes = MediaType.APPLICATION_JSON_VALUE)
    Mono<Void> notify(@RequestBody final RequestDto payload) {

        log.info("notify request={}", payload);

        final String channel = messageFactory.buildRedisChannel(namespace, payload.getUserId());

        final String messageJson = messageFactory.buildMessageJson(
                namespace, payload.getUserId(), payload.getMessage());

        return redisTemplate.convertAndSend(channel, messageJson).then();
    }
}
