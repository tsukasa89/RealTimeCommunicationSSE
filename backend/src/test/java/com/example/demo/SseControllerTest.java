package com.example.demo;

import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;

import reactor.core.publisher.Flux;

@WebFluxTest(SseController.class)
class SseControllerTest {

    @Autowired
    WebTestClient webTestClient;

    @MockitoBean
    SseSessionManager sessionManager;

    @MockitoBean
    SseMessageFactory messageFactory;

    @MockitoBean
    ReactiveStringRedisTemplate redisTemplate;

    @Test
    void connect_success() {
        when(sessionManager.canAcceptConnect()).thenReturn(true);
        when(sessionManager.connect("user1"))
                .thenReturn(Flux.empty());

        webTestClient.get()
                .uri(uriBuilder -> uriBuilder
                        .path("/sse/connect")
                        .queryParam("userId", "user1")
                        .build())
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .expectHeader()
                .contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM);
    }

    @Test
    void connect_reject_when_full() {
        when(sessionManager.canAcceptConnect()).thenReturn(false);

        webTestClient.get()
                .uri("/sse/connect?userId=user1")
                .exchange()
                .expectStatus().is5xxServerError();
    }
}