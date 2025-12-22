package com.example.demo;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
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
public class SseController {

    private final UserSseManager manager;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final SseMessageFactory messageFactory;
    
    @Value("${settings.sse.heartbeat-interval-ms:15000}")
    private long heartbeatInterval;

    public SseController(UserSseManager manager, ReactiveStringRedisTemplate redisTemplate,
            SseMessageFactory messageFactory) {
        this.manager = manager;
        this.redisTemplate = redisTemplate;
        this.messageFactory = messageFactory;
    }

    @GetMapping(value = "/connect", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> connect(ServerHttpResponse response, @RequestParam String userId,
            @RequestHeader(value = "Last-Event-ID", required = false) String lastEventId) {

        response.getHeaders().add(HttpHeaders.CACHE_CONTROL, "no-cache");
        response.getHeaders().add(HttpHeaders.CONNECTION, "keep-alive");
        // Transfer-Encoding: chunked は WebFlux が付与するため明示しない
 
        // Nginx/Ingress バッファリングを無効化
        response.getHeaders().add("X-Accel-Buffering", "no");

        log.info("connect userId={}, lastEventId={}", userId, lastEventId);

        Flux<ServerSentEvent<String>> stream = manager.connect(userId);

        if (lastEventId != null) {
            stream = stream.filter(event -> !event.id().equals(lastEventId));
        }

        Flux<ServerSentEvent<String>> heartbeat = Flux.interval(Duration.ofMillis(heartbeatInterval))
                .map(t -> ServerSentEvent.<String>builder()
                        .event("heartbeat")
                        .data("")
                        .build());

        return Flux.merge(stream, heartbeat);
    }

    @PostMapping(value = "/notify", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<Void> notify(
            @RequestBody RequestDto payload) {

        log.info("notify userId={}, payload={}", payload.getUserId(), payload.getMessage());

        String json = messageFactory.createJson(payload.getUserId(), payload.getMessage());
        return redisTemplate.convertAndSend(
                "sse:user:" + payload.getUserId(),
                json).then();
    }
}
