package com.example.demo.loadtest;

import java.util.concurrent.atomic.AtomicLong;

import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;

/**
 * SSE ロードテスト用クライアント
 */
@Slf4j
public class SseLoadClient {

    private final WebClient client;
    private final AtomicLong receivedCount;

    /**
     * コンストラクタ
     * 
     * @param baseUrl       サーバーのベースURL
     * @param receivedCount 受信カウンタ
     */
    public SseLoadClient(String baseUrl, AtomicLong receivedCount) {

        final HttpClient httpClient = HttpClient.newConnection()
                .keepAlive(true);

        this.client = WebClient.builder()
                .baseUrl(baseUrl)
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
        this.receivedCount = receivedCount;
    }

    /**
     * SSE 接続を確立する
     * 
     * @param userId ユーザーID
     * @return Mono<Void>
     */
    public Mono<Void> connect(String userId) {

        return client.get()
                .uri("/sse/connect?userId={id}", userId)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .retrieve()
                .bodyToFlux(ServerSentEvent.class)
                .doOnNext(evt -> {
                    receivedCount.incrementAndGet();

                    if (log.isDebugEnabled()) {
                        log.debug("recv userId={} data={}", userId, evt.data());
                    }
                })
                .onErrorResume(WebClientRequestException.class, e -> {
                    log.error("connect failed user={} {}", userId, e.getMessage());
                    return Mono.empty();
                })
                .then();
    }
}
