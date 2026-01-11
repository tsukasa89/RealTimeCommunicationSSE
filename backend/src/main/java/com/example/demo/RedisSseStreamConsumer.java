package com.example.demo;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

@Component
@Slf4j
public class RedisSseStreamConsumer {

    private static final int BATCH_SIZE = 10;
    private static final Duration BLOCK_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    private static final Duration MIN_IDLE_TIME = Duration.ofSeconds(30);
    private final ReactiveStringRedisTemplate redisTemplate;
    private final SseSessionManager sessionManager;
    private final ObjectMapper mapper;
    private final String namespace;

    public RedisSseStreamConsumer(
            ReactiveStringRedisTemplate redisTemplate,
            SseSessionManager sessionManager,
            ObjectMapper mapper,
            @Value("${settings.sse.namespace}") String namespace) {

        this.redisTemplate = redisTemplate;
        this.sessionManager = sessionManager;
        this.mapper = mapper;
        this.namespace = namespace;
    }

    @PostConstruct
    void start() {

        String streamKey = "sse:" + namespace + ":events";
        String group = "sse-group";

        createGroupIfNeeded(this.redisTemplate, streamKey, group);
        final String consumerName = buildConsumerName();

        /* ===== Pending 再送 ===== */
        this.redisTemplate.opsForStream()
                .pending(streamKey, group) // ① Summary
                .flatMapMany(summary -> {
                    if (summary.getTotalPendingMessages() == 0) {
                        return Flux.empty();
                    }
                    return this.redisTemplate.opsForStream()
                            .pending(
                                    streamKey,
                                    group,
                                    Range.unbounded(),
                                    BATCH_SIZE); // ② PendingMessages
                })
                .flatMapIterable(pendingMessages -> pendingMessages) // ★重要
                .filter(pm -> pm.getElapsedTimeSinceLastDelivery()
                        .compareTo(MIN_IDLE_TIME) >= 0)
                .flatMap(pm -> this.redisTemplate.opsForStream()
                        .claim(
                                streamKey,
                                group,
                                consumerName,
                                MIN_IDLE_TIME,
                                pm.getId()));

        /* ===== 通常の新規メッセージ ===== */
        Flux.defer(() -> readGroup(this.redisTemplate, streamKey, group, consumerName)
                .onErrorResume(ex -> {
                    if (ex instanceof org.springframework.dao.QueryTimeoutException) {
                        log.debug("Redis XREADGROUP timeout");
                        return Flux.empty();
                    }
                    log.error("Redis Stream read error", ex);
                    return Flux.empty();
                }))
                .repeatWhen(f -> f.delayElements(POLL_INTERVAL))
                .subscribe(
                        record -> handleRecord(record, this.sessionManager, this.mapper, this.redisTemplate, streamKey,
                                group));
    }

    @SuppressWarnings("unchecked")
    private Flux<MapRecord<String, Object, Object>> readGroup(
            ReactiveStringRedisTemplate redisTemplate,
            String streamKey,
            String group,
            String consumerName) {

        return redisTemplate.opsForStream()
                .read(
                        Consumer.from(group, consumerName),
                        StreamReadOptions.empty()
                                .count(BATCH_SIZE)
                                .block(BLOCK_TIMEOUT),
                        StreamOffset.create(streamKey, ReadOffset.lastConsumed()));
    }

    private void createGroupIfNeeded(
            ReactiveStringRedisTemplate redisTemplate,
            String streamKey,
            String group) {

        redisTemplate.opsForStream()
                .createGroup(streamKey, ReadOffset.from("0-0"), group)
                .onErrorResume(e -> Mono.empty())
                .subscribe();
    }

    void handleRecord(
            MapRecord<String, Object, Object> record,
            SseSessionManager sessionManager,
            ObjectMapper mapper,
            ReactiveStringRedisTemplate redisTemplate,
            String streamKey,
            String group) {

        try {
            String json = checkAndCast(record.getValue().get("payload"), String.class);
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

    private <T> T checkAndCast(Object obj, Class<T> clazz) {
        return clazz.isInstance(obj) ? clazz.cast(obj) : null;
    }
}
