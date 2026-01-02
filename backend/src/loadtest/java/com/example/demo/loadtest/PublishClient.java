package com.example.demo.loadtest;

import java.util.concurrent.atomic.AtomicLong;

import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;

import com.example.demo.NotifyRequestDto;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

/**
 * 通知送信用クライアント（ロードテスト用）
 */
@Slf4j
public class PublishClient {

    private final WebClient client;
    private final AtomicLong success;
    private final AtomicLong failure;

    /**
     * コンストラクタ
     * 
     * @param baseUrl サーバーのベースURL
     * @param success 成功カウンタ
     * @param failure 失敗カウンタ
     */
    public PublishClient(final String baseUrl,
            final AtomicLong success,
            final AtomicLong failure) {

        this.client = WebClient.builder()
                .baseUrl(baseUrl)
                .build();
        this.success = success;
        this.failure = failure;
    }

    /**
     * 通知を送信する
     * 
     * @param request 通知リクエスト
     */
    public void send(final NotifyRequestDto request) {

        this.client.post()
                .uri("/api/notify")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .retrieve()
                .toBodilessEntity()
                .doOnSuccess(res -> success.incrementAndGet())
                .doOnError(err -> failure.incrementAndGet())
                .onErrorResume(WebClientRequestException.class, e -> {
                    log.error("connect failed user={} {}", request.getUserId(), e.getMessage());
                    return Mono.empty();
                })
                .subscribe();
    }
}
