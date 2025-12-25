package com.example.demo;

record SseMessage(

        String eventId,
        String userId,
        String type,
        Object payload) {
}