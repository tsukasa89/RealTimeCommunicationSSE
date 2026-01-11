package com.example.demo;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.ObjectMapper;

class SseMessageFactoryTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final SseMessageFactory factory = new SseMessageFactory(mapper, "prefix");

    @Test
    void buildMessageJson_success() throws Exception {
        String json = factory.buildMessageJson(
                "ns",
                "user1",
                "hello");

        assertThat(json).contains("\"namespace\":\"ns\"");
        assertThat(json).contains("\"userId\":\"user1\"");
        assertThat(json).contains("\"type\":\"message\"");
        assertThat(json).contains("\"payload\":\"hello\"");
    }

    @Test
    void buildRedisChannel_success() {
        String channel = factory.buildRedisChannel("ns", "user1");

        assertThat(channel).isEqualTo("prefix:ns:user:user1");
    }
}
