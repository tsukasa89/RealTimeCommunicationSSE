package com.example.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.mock.http.server.reactive.MockServerHttpResponse;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.test.scheduler.VirtualTimeScheduler;

class SseControllerTest {

    @Test
    @DisplayName("SSE 接続が成功すること")
    void connect_success() {
        SseSessionManager manager = mock(SseSessionManager.class);
        ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
        SseMessageFactory factory = mock(SseMessageFactory.class);

        when(manager.canAcceptConnect()).thenReturn(true);
        when(manager.connect("u1", null)).thenReturn(Flux.empty());

        SseController controller = new SseController(manager, redis, factory, "ns", 1000, 60000);

        MockServerHttpResponse response = new MockServerHttpResponse();

        Flux<ServerSentEvent<String>> flux = controller.connect(response, "u1", null);

        StepVerifier.create(flux.take(1))
                .thenCancel()
                .verify();
    }

    @Test
    @DisplayName("SSE 接続が拒否されること")
    void connect_rejected() {
        SseSessionManager manager = mock(SseSessionManager.class);
        when(manager.canAcceptConnect()).thenReturn(false);

        SseController controller = new SseController(manager, mock(), mock(), "ns", 1000, 60000);

        MockServerHttpResponse response = new MockServerHttpResponse();

        StepVerifier.create(
                controller.connect(response, "u1", null))
                .expectError(IllegalStateException.class)
                .verify();

        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, response.getStatusCode());
    }

    @Test
    @DisplayName("通知が成功すること")
    void notify_success() {
        SseSessionManager manager = mock(SseSessionManager.class);
        ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
        SseMessageFactory factory = mock(SseMessageFactory.class);

        when(factory.buildRedisChannel(any(), any())).thenReturn("ch");
        when(factory.buildMessageJson(any(), any(), any())).thenReturn("{}");
        when(redis.convertAndSend(any(), any())).thenReturn(Mono.just(1L));

        SseController controller = new SseController(manager, redis, factory, "ns", 1000, 60000);

        NotifyRequestDto dto = new NotifyRequestDto();
        dto.setUserId("u1");
        Map<String, Object> data = new HashMap<>();
        data.put("key", "value");
        dto.setData(data);

        StepVerifier.create(controller.notify(dto))
                .verifyComplete();
    }

    @Test
    @DisplayName("connect がハートビートを定期的に送信すること")
    void connect_emits_heartbeat_periodically() {
        VirtualTimeScheduler.getOrSet();

        SseSessionManager sessionManager = mock(SseSessionManager.class);
        ReactiveStringRedisTemplate redisTemplate = mock(ReactiveStringRedisTemplate.class);
        SseMessageFactory messageFactory = mock(SseMessageFactory.class);

        when(sessionManager.canAcceptConnect()).thenReturn(true);
        // ユーザーイベントは流さない
        when(sessionManager.connect("u1",null)).thenReturn(Flux.never());

        long heartbeatMs = 1_000;
        long timeoutMs = 10_000;

        SseController controller = new SseController(
                sessionManager,
                redisTemplate,
                messageFactory,
                "ns",
                heartbeatMs,
                timeoutMs);

        MockServerHttpResponse response = new MockServerHttpResponse();

        Flux<ServerSentEvent<String>> flux = controller.connect(response, "u1", null);

        StepVerifier.withVirtualTime(() -> flux)
                // 最初の heartbeat（Duration.ZERO）
                .expectNextMatches(e -> e.data() != null && e.data().contains("\"type\":\"heartbeat\""))
                // 2 回目の heartbeat
                .thenAwait(Duration.ofMillis(heartbeatMs))
                .expectNextMatches(e -> e.data() != null && e.data().contains("\"type\":\"heartbeat\""))
                // 3 回目
                .thenAwait(Duration.ofMillis(heartbeatMs))
                .expectNextCount(1)
                .thenCancel()
                .verify();
    }
}
