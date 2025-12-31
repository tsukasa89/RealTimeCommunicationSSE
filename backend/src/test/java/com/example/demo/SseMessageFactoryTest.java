package com.example.demo;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

class SseMessageFactoryTest {

    @Test
    @DisplayName("Redis チャンネル名を正しく構築できること")
    void buildRedisChannel_success() {
        ObjectMapper mapper = mock(ObjectMapper.class);
        SseMessageFactory factory = new SseMessageFactory(mapper, "sse");

        String channel = factory.buildRedisChannel("ns", "user1");

        assertEquals("sse:ns:user:user1", channel);
    }

    @Test
    @DisplayName("SSE メッセージ JSON を正しく構築できること")
    void buildMessageJson_success() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any()))
                .thenReturn("{\"ok\":true}");

        SseMessageFactory factory = new SseMessageFactory(mapper, "sse");

        String json = factory.buildMessageJson("ns", "user1", "data");

        assertEquals("{\"ok\":true}", json);
    }

    @Test
    @DisplayName("JacksonException 発生時に RuntimeException にラップされること")
    void buildMessageJson_jacksonException() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any()))
                .thenThrow(new JacksonException("err") {
                });

        SseMessageFactory factory = new SseMessageFactory(mapper, "sse");

        assertThrows(RuntimeException.class,
                () -> factory.buildMessageJson("ns", "user1", "data"));
    }
}
