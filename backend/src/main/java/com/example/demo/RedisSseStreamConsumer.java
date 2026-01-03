package com.example.demo;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.Consumer;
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

    RedisSseStreamConsumer(
            ReactiveStringRedisTemplate redisTemplate,
            SseSessionManager sessionManager,
            ObjectMapper mapper,
            @Value("${settings.sse.namespace}") String namespace) {

        String streamKey = "sse:" + namespace + ":events";
        String group = "sse-group";

        // Stream & Group init
        redisTemplate.opsForStream()
                .add(streamKey, Map.of("_init", "1"))
                .then(redisTemplate.opsForStream()
                        .createGroup(streamKey, ReadOffset.from("0-0"), group))
                .onErrorResume(e -> Mono.empty())
                .subscribe();

        final String consumerName = this.buildConsumerName();

        Flux.defer(() -> redisTemplate.opsForStream()
                .read(
                        Consumer.from(group, consumerName),
                        StreamReadOptions.empty()
                                .count(10)
                                .block(Duration.ofSeconds(30)),
                        StreamOffset.create(streamKey, ReadOffset.from(">"))))
                .doOnError(e -> {
                    if (e instanceof org.springframework.dao.QueryTimeoutException) {
                        // BLOCK timeout = 正常
                        log.debug("Redis BLOCK timeout");
                    } else {
                        log.error("Redis stream error", e);
                    }
                })
                .onErrorResume(e -> Mono.empty()) // ★ Flux を殺さない
                .repeatWhen(f -> f.delayElements(Duration.ofMillis(100)))
                .subscribe(record -> {
                    try {
                        
                        
                        Object value = record.getValue().get("payload");
                        if (value == null) {
                            return;
                        }
                        String json = String.valueOf(value);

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

                    } catch (Exception ex) {
                        log.error("parse failed", ex);
                    }
                });
    }

    private String buildConsumerName() {

        String result = "unknown";
        try {
            result = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            // no-op
        }
        result += result + "-" + UUID.randomUUID().toString();

        return result;

    }
}
