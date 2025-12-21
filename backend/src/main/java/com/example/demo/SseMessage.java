package com.example.demo;

public record SseMessage(
        String eventId,
        String userId,
        String type,
        Object payload) {
}