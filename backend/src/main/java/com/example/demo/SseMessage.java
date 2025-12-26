package com.example.demo;

record SseMessage(

        String eventId,
        String namespace,
        String userId,
        String type,
        Object payload) {
}