package com.example.demo;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;

import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

class SseSessionManagerTest {

    @Test
    @DisplayName("接続と切断が正しく行えること")
    void connect_and_disconnect() {
        SseSessionManager manager = new SseSessionManager(10);

        Flux<ServerSentEvent<String>> flux = manager.connect("user1", null);

        StepVerifier.create(flux.take(1))
                .then(() -> {
                    assertTrue(manager.isRegistered("user1"));
                    assertEquals(1, manager.clientConnectionCount("user1"));
                    assertEquals(1, manager.totalConnectionCount());
                })
                .thenCancel()
                .verify();

        assertEquals(0, manager.totalConnectionCount());
        assertEquals(0, manager.clientConnectionCount("user1"));
        assertFalse(manager.isRegistered("user1"));
    }

    @Test
    @DisplayName("登録されているユーザーにイベントを送信できること")
    void send_event_registered() {
        SseSessionManager manager = new SseSessionManager(10);

        Flux<ServerSentEvent<String>> flux = manager.connect("user1", null);

        ServerSentEvent<String> event = ServerSentEvent.builder("data").event("msg").build();

        StepVerifier.create(flux)
                .then(() -> manager.send("user1", event))
                .expectNext(event)
                .thenCancel()
                .verify();
    }

    @Test
    @DisplayName("登録されていないユーザーにイベントを送信しても例外が発生しないこと")
    void send_event_not_registered() {
        SseSessionManager manager = new SseSessionManager(10);

        ServerSentEvent<String> event = ServerSentEvent.builder("data").event("msg").build();

        // no exception
        manager.send("unknown", event);
    }

    @Test
    @DisplayName("接続上限に達している場合、接続を受け入れないこと")
    void canAcceptConnect_limit_while_connected() {
        SseSessionManager manager = new SseSessionManager(1);

        Flux<ServerSentEvent<String>> flux = manager.connect("u1", null);

        StepVerifier.create(flux)
                .then(() -> {
                    // 接続中なので上限
                    assertFalse(manager.canAcceptConnect());
                    assertEquals(1, manager.totalConnectionCount());
                })
                .thenCancel()
                .verify();

        // 切断後は再び接続可能
        assertTrue(manager.canAcceptConnect());
        assertEquals(0, manager.totalConnectionCount());
    }

    @Test
    @DisplayName("接続解除後は再接続できること")
    void canAcceptConnect_after_disconnect() {
        SseSessionManager manager = new SseSessionManager(1);

        Flux<ServerSentEvent<String>> flux = manager.connect("u1", null);

        StepVerifier.create(flux)
                .thenCancel()
                .verify();

        // 切断後なので true
        assertTrue(manager.canAcceptConnect());
    }
}
