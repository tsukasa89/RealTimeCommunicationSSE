package com.example.demo;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;

import reactor.test.StepVerifier;

class SseSessionManagerTest {

    @Test
    void connect_and_disconnect() {
        SseSessionManager manager = new SseSessionManager(10);

        StepVerifier.create(
                manager.connect("user1")
                        .take(1)
                        .timeout(Duration.ofMillis(500)))
                .then(() -> {
                    assertThat(manager.totalConnectionCount()).isEqualTo(1);

                    manager.send("user1",
                            ServerSentEvent.builder("data").event("message").build());
                })
                .expectNextCount(1)
                .verifyComplete();

        assertThat(manager.totalConnectionCount()).isEqualTo(0);
    }

    @Test
    void canAcceptConnect_limit() {
        SseSessionManager manager = new SseSessionManager(1);

        manager.connect("u1").subscribe();
        assertThat(manager.canAcceptConnect()).isFalse();
    }
}
