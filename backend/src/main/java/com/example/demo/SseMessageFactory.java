package com.example.demo;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * SSE メッセージファクトリ
 */
@Component
@Slf4j
class SseMessageFactory {

    /** Jackson ObjectMapper */
    private final ObjectMapper mapper;
    /** Redis チャンネルプレフィックス */
    private final String channelPrefix;
    /** ホスト名 */
    private final String hostName;

    /**
     * コンストラクタ
     * 
     * @param mapper        ObjectMapper
     * @param channelPrefix Redis チャンネルプレフィックス
     */
    SseMessageFactory(
            final ObjectMapper mapper,
            @Value("${settings.sse.redis-channel-prefix}") final String channelPrefix) {

        this.mapper = mapper;
        this.channelPrefix = channelPrefix;

        String hostName = "unknown-host";
        ;
        try {

            hostName = InetAddress.getLocalHost().getHostName();
        } catch (final UnknownHostException e) {

            log.warn("Failed to get host name.", e);
        }
        this.hostName = hostName;
    }

    /**
     * SSE メッセージ JSON の構築
     * 
     * @param userId  ユーザーID
     * @param payload ペイロード
     * @return SSE メッセージ JSON
     */
    String buildMessageJson(final String namespace, final String userId, final Object payload) {

        final SseMessage msg = new SseMessage(
                hostName + "-" + UUID.randomUUID().toString(), // eventId 確定
                namespace,
                userId,
                "message",
                payload);

        try {

            return this.mapper.writeValueAsString(msg);
        } catch (final JacksonException e) {

            throw new RuntimeException(e);
        }
    }

    /**
     * Redis チャンネル名の構築
     * <p>
     * {channelPrefix}:{namespace}:user:{userId}
     * </p>
     * 
     * @param namespace ネームスペース
     * @param userId    ユーザーID
     * @return Redis チャンネル名
     */
    String buildRedisChannel(final String namespace, final String userId) {

        return this.channelPrefix + ":" + namespace + ":user:" + userId;
    }
}
