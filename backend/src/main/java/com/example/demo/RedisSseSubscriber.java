package com.example.demo;

import lombok.extern.slf4j.Slf4j;

import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Redis Subscriber → SSE fan-out
 * Redis subscribe はアプリ全体で 1 本だけ
 */
@Component
@Slf4j
class RedisSseSubscriber {

    private static final ObjectMapper mapper = new ObjectMapper();

    RedisSseSubscriber(
            final ReactiveRedisMessageListenerContainer container,
            final SseSessionManager manager) {

        // namespace / userId を含む全チャンネルを購読
        container.receive(new PatternTopic("sse:*"))
                .subscribe(msg -> {
                    try {

                        // Redis Pub/Sub message
                        final String json = msg.getMessage();

                        log.debug("Redis message={}", json);

                        final SseMessage sse = mapper.readValue(json, SseMessage.class);

                        final ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                                .id(sse.eventId())
                                .event(sse.type())
                                .data(json)
                                .build();

                        manager.send(sse.namespace(), sse.userId(), event);

                    } catch (final Exception e) {

                        log.error("Failed to handle redis message", e);
                    }
                });
    }
}
