package com.example.demo;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.junit.jupiter.MockitoExtension;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.ReactiveStreamOperations;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.codec.ServerSentEvent;

import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

@ExtendWith(MockitoExtension.class)
class RedisSseStreamConsumerTest {

    @Test
    void handleRecord_success() throws Exception {
        // --- mocks ---
        SseSessionManager sessionManager = mock(SseSessionManager.class);
        ReactiveStringRedisTemplate redisTemplate = mock(ReactiveStringRedisTemplate.class);
        ObjectMapper mapper = new ObjectMapper();

        @SuppressWarnings("unchecked")
        ReactiveStreamOperations<String, Object, Object> streamOps = mock(ReactiveStreamOperations.class);

        when(redisTemplate.opsForStream()).thenReturn(streamOps);

        when(streamOps.acknowledge(
                anyString(),
                anyString(),
                any(org.springframework.data.redis.connection.stream.RecordId.class))).thenReturn(Mono.just(1L));

        // --- consumer (※ constructorは使わない) ---
        RedisSseStreamConsumer consumer = new RedisSseStreamConsumer(
                redisTemplate,
                sessionManager,
                mapper,
                "ns");

        // --- record ---
        String json = mapper.writeValueAsString(
                new SseMessage("ns", "user1", "message", "hello"));

        Map<Object, Object> value = new HashMap<>();
        value.put("payload", json);

        MapRecord<String, Object, Object> record = MapRecord.create("sse:ns:events", value)
                .withId(RecordId.of("1-0"));

        // --- execute ---
        consumer.handleRecord(
                record,
                sessionManager,
                mapper,
                redisTemplate,
                "sse:ns:events",
                "sse-group");

        // --- verify send ---
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ServerSentEvent<String>> captor = ArgumentCaptor.forClass(ServerSentEvent.class);

        verify(sessionManager).send(eq("user1"), captor.capture());

        ServerSentEvent<String> event = captor.getValue();
        assert event.data().equals(json);
        assert event.event().equals("message");
        assert event.id().equals("1-0");

        // --- verify ack ---
        verify(streamOps).acknowledge(
                "sse:ns:events",
                "sse-group",
                record.getId());
    }
}
