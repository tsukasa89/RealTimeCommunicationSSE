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
public class RedisSseSubscriber {

    private final ObjectMapper mapper = new ObjectMapper();

    public RedisSseSubscriber(
            ReactiveRedisMessageListenerContainer container,
            SseSessionManager manager) {
        container.receive(new PatternTopic("sse:*"))
                .subscribe(msg -> {
                    try {
                        // Redis Pub/Sub message
                        String json = msg.getMessage();

                        log.debug("Redis message={}", json);

                        SseMessage data = mapper.readValue(json, SseMessage.class);

                        ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                                .id(data.eventId())
                                .event(data.type())
                                .data(json)
                                .build();

                        manager.send(data.userId(), event);

                    } catch (Exception e) {
                        log.error("Failed to handle redis message", e);
                    }
                });
    }
}
