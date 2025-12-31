package com.example.demo;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Redis Subscriber → SSE fan-out
 * Redis subscribe はアプリ全体で 1 本だけ
 */
@Component
@Slf4j
class RedisSseSubscriber {

    /**
     * コンストラクタ
     * 
     * @param container      Redis メッセージリスナコンテナ
     * @param sessionManager SSE セッションマネージャ
     * @param mapper         ObjectMapper
     * @param channelPrefix  Redis チャンネルプレフィックス
     * @param namespace      ネームスペース
     */
    RedisSseSubscriber(
            final ReactiveRedisMessageListenerContainer container,
            final SseSessionManager sessionManager,
            final ObjectMapper mapper,
            @Value("${settings.sse.redis-channel-prefix}") final String channelPrefix,
            @Value("${settings.sse.namespace}") final String namespace) {

        // {channelPrefix}:{namespace}: を含む全チャンネルを購読
        final String channelPattern = channelPrefix + ":" + namespace + ":*";
        container.receive(new PatternTopic(channelPattern))
                .doOnNext(msg -> {

                    if (log.isDebugEnabled()) {
                        log.debug("Redis message received. channel={} body={}",
                                msg.getChannel(), msg.getMessage());
                    }
                })
                .map(msg -> {

                    final String message = msg.getMessage();
                    final SseMessage sse = mapper.readValue(message, SseMessage.class);

                    final ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                            .id(sse.eventId())
                            .event(sse.type())
                            .data(message)
                            .build();

                    sessionManager.send(sse.userId(), event);
                    return msg;
                })
                .onErrorContinue((e, msg) -> log.error("Failed to handle redis message. msg=" + msg, e))
                .subscribe();

    }
}
