package com.example.demo;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import org.junit.jupiter.api.Test;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

class SseMessageFactoryTest {

    @Test
    void buildRedisChannel_success() {
        ObjectMapper mapper = mock(ObjectMapper.class);
        SseMessageFactory factory = new SseMessageFactory(mapper, "sse");

        String channel = factory.buildRedisChannel("ns", "user1");

        assertEquals("sse:ns:user:user1", channel);
    }

    @Test
    void buildMessageJson_success() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any()))
                .thenReturn("{\"ok\":true}");

        SseMessageFactory factory = new SseMessageFactory(mapper, "sse");

        String json = factory.buildMessageJson("ns", "user1", "data");

        assertEquals("{\"ok\":true}", json);
    }

    @Test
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
