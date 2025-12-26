package com.example.demo;

/** SSE メッセージ */
record SseMessage(

		/** イベントID */
		String eventId,
		/** 名前空間名 */
		String namespace,
		/** ユーザーID */
		String userId,
		/** イベントタイプ */
		String type,
		/** ペイロード */
		Object payload) {
}