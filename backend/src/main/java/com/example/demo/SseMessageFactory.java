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
    String buildMessageJson(String userId, Object payload) {

        final SseMessage msg = new SseMessage(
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

    /**
     * Redis チャンネル名の構築
     * <p>
     * sse:{namespace}:user:{userId}
     * </p>
     * 
     * @param namespace ネームスペース
     * @param userId ユーザーID
     * @return Redis チャンネル名
     */
    String buildRedisChannel(final String namespace, final String userId) {

        final StringBuilder sb = new StringBuilder(32);
        sb.append("sse:");
        sb.append(namespace);
        sb.append(":user:");
        sb.append(userId);

        return sb.toString();
    }
}
