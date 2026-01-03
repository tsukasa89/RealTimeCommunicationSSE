package com.example.demo;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;

import io.lettuce.core.RedisCommandTimeoutException;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

@Component
@Slf4j
class RedisSseStreamConsumer {

    RedisSseStreamConsumer(
            ReactiveStringRedisTemplate redisTemplate,
            SseSessionManager sessionManager,
            ObjectMapper mapper,
            @Value("${settings.sse.namespace}") String namespace) {

        String streamKey = "sse:" + namespace + ":events";
        String group = "sse-group";

        // ✅ 1. Stream & Group 初期化
        redisTemplate.opsForStream()
                .add(streamKey, Map.of("_init", "1"))
                .then(
                        redisTemplate.opsForStream()
                                .createGroup(streamKey, ReadOffset.from("0-0"), group))
                .onErrorResume(e -> Mono.empty()) // already exists
                .subscribe();

        // consumer 名
        String consumerName;
        try {
            consumerName = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            consumerName = "unknown";
        }

        // ✅ 2. XREADGROUP
        redisTemplate.opsForStream()
                .read(
                        Consumer.from(group, consumerName),
                        StreamReadOptions.empty().count(10),
                        StreamOffset.create(streamKey, ReadOffset.lastConsumed()))
                .onErrorResume(
                        RedisCommandTimeoutException.class,
                        e -> Mono.empty())
                .repeatWhen(f -> f.delayElements(Duration.ofMillis(100)))
                .doOnNext(record -> {
                    try {
                        String json = (String) record.getValue().get("payload");
                        if (json == null)
                            return;

                        SseMessage sse = mapper.readValue(json, SseMessage.class);

                        ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                                .id(record.getId().getValue())
                                .event("message")
                                .data(json)
                                .build();

                        sessionManager.send(sse.userId(), event);

                        redisTemplate.opsForStream()
                                .acknowledge(streamKey, group, record.getId())
                                .subscribe();

                    } catch (Exception e) {
                        log.error("Stream record parse failed", e);
                    }
                })

                .subscribe();

    }
}
