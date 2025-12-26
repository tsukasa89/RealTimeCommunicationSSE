package com.example.demo;

import java.util.UUID;

import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Component
class SseMessageFactory {

    private final ObjectMapper mapper = new ObjectMapper();

    /**
     * SSE メッセージ JSON の構築
     * @param userId ユーザーID
     * @param payload ペイロード
     * @return SSE メッセージ JSON
     */
    String buildMessageJson(final String namespace, final String userId, final Object payload) {

        final SseMessage msg = new SseMessage(
                UUID.randomUUID().toString(), // eventId 確定
                namespace,
                userId,
                "message",
                payload);

        try {

            return mapper.writeValueAsString(msg);
        } catch (JacksonException e) {

            throw new RuntimeException(e);
        }
    }

    /**
     * Redis チャンネル名の構築
     * <p>
     * sse:{namespace}:{userId}
     * </p>
     * 
     * @param namespace ネームスペース
     * @param userId ユーザーID
     * @return Redis チャンネル名
     */
    String buildRedisChannel(final String namespace, final String userId) {

        return "sse:" + namespace + ":" + userId;
    }
}
