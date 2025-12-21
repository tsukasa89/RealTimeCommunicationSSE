package com.example.demo;

import java.util.UUID;

import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Component
public class SseMessageFactory {

    private final ObjectMapper mapper = new ObjectMapper();

    public String createJson(String userId, Object payload) {
        SseMessage msg = new SseMessage(
                UUID.randomUUID().toString(),
                userId,
                "message",
                payload);

        try {
            return mapper.writeValueAsString(msg);
        } catch (JacksonException e) {
            throw new RuntimeException(e);
        }
    }
}
