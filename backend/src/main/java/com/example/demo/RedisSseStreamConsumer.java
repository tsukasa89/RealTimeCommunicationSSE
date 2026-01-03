package com.example.demo;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

@Component
@Slf4j
class RedisSseStreamConsumer {

    private static final int BATCH_SIZE = 10;

    RedisSseStreamConsumer(
            ReactiveStringRedisTemplate redisTemplate,
            SseSessionManager sessionManager,
            ObjectMapper mapper,
            @Value("${settings.sse.namespace}") String namespace) {

        String streamKey = "sse:" + namespace + ":events";
        String group = "sse-group";

        // 1) グループを作成（存在すれば無視）
        createGroupIfNeeded(redisTemplate, streamKey, group);

        final String consumerName = buildConsumerName();

        // 2) 永続的に読み続ける Flux
        Flux.defer(() ->
                redisTemplate.opsForStream()
                        .read(
                                Consumer.from(group, consumerName),
                                StreamReadOptions.empty()
                                        .count(BATCH_SIZE)    // 一度に読む件数
                                        .block(Duration.ofSeconds(30)), // ブロックタイム
                                // ReadOffset.lastConsumed() で既読以降だけ
                                StreamOffset.create(streamKey, ReadOffset.lastConsumed()))
                        .onErrorResume(ex -> {
                            // BLOCK タイムアウトは正常なので suppress
                            if (ex instanceof org.springframework.dao.QueryTimeoutException) {
                                log.debug("Redis XREADGROUP timeout");
                                return Flux.empty();
                            }
                            log.error("Redis Stream read error", ex);
                            return Flux.empty();
                        })
        )
        .repeat() // 永遠に繰り返す
        .subscribe(record -> handleRecord(record, sessionManager, mapper, redisTemplate, streamKey, group));
    }

    private void createGroupIfNeeded(ReactiveStringRedisTemplate redisTemplate, String streamKey, String group) {
        // 最初に Group を作成。既にあれば無視
        redisTemplate.opsForStream()
                .createGroup(streamKey, ReadOffset.from("0-0"), group)
                .onErrorResume(e -> Mono.empty())
                .subscribe();
    }

    private void handleRecord(MapRecord<String, Object, Object> record,
                              SseSessionManager sessionManager,
                              ObjectMapper mapper,
                              ReactiveStringRedisTemplate redisTemplate,
                              String streamKey,
                              String group) {

        try {
            String json = (String) record.getValue().get("payload");
            if (json == null) {
                log.warn("Skipping record without payload: {}", record);
                return;
            }

            SseMessage sse = mapper.readValue(json, SseMessage.class);

            ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                    .id(record.getId().getValue())
                    .event("message")
                    .data(json)
                    .build();

            sessionManager.send(sse.userId(), event);

            // ACK
            redisTemplate.opsForStream()
                    .acknowledge(streamKey, group, record.getId())
                    .subscribe();

        } catch (Exception ex) {
            log.error("Failed to process record: {}", record, ex);
        }
    }

    private String buildConsumerName() {
        try {
            return InetAddress.getLocalHost().getHostName() + "-" + UUID.randomUUID();
        } catch (UnknownHostException e) {
            return "unknown-" + UUID.randomUUID();
        }
    }
}
