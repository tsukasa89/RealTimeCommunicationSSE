package com.example.demo;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer;
import org.springframework.data.redis.connection.ReactiveSubscription.PatternMessage;

import reactor.core.publisher.Flux;
import tools.jackson.databind.ObjectMapper;

class RedisSseSubscriberTest {

    @Test
    @DisplayName("Redis メッセージの処理が成功すること")
    void redis_message_success() throws Exception {
        ReactiveRedisMessageListenerContainer container = mock(ReactiveRedisMessageListenerContainer.class);
        SseSessionManager manager = mock(SseSessionManager.class);
        ObjectMapper mapper = mock(ObjectMapper.class);

        // ★ 正しい型
        @SuppressWarnings("unchecked")
        PatternMessage<String, String, String> msg = mock(PatternMessage.class);

        when(msg.getMessage()).thenReturn(
                "{\"eventId\":\"id\",\"namespace\":\"ns\",\"userId\":\"u1\",\"type\":\"message\",\"payload\":\"p\"}");
        when(msg.getChannel()).thenReturn("sse:ns:user:u1");
        when(msg.getPattern()).thenReturn("sse:ns:*");

        when(container.receive(any(PatternTopic.class)))
                .thenReturn(Flux.just(msg));

        when(mapper.readValue(anyString(), eq(SseMessage.class)))
                .thenReturn(new SseMessage("id", "ns", "u1", "message", "p"));

        // constructor 内で subscribe される
        new RedisSseSubscriber(container, manager, mapper, "sse", "ns");

        verify(manager).send(eq("u1"), any());
    }

    @Test
    @DisplayName("Redis メッセージの JSON パースエラー時に例外が握りつぶされること")
    void redis_message_json_error() throws Exception {
        ReactiveRedisMessageListenerContainer container = mock(ReactiveRedisMessageListenerContainer.class);
        SseSessionManager manager = mock(SseSessionManager.class);
        ObjectMapper mapper = mock(ObjectMapper.class);

        @SuppressWarnings("unchecked")
        PatternMessage<String, String, String> msg = mock(PatternMessage.class);
        when(msg.getMessage()).thenReturn("bad-json");

        when(container.receive(any(PatternTopic.class)))
                .thenReturn(Flux.just(msg));

        when(mapper.readValue(anyString(), eq(SseMessage.class)))
                .thenThrow(new RuntimeException("parse error"));

        new RedisSseSubscriber(container, manager, mapper, "sse", "ns");

        // 例外は握りつぶされ、sendされない
        verify(manager, never()).send(any(), any());
    }
}
