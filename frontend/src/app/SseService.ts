import { Injectable, NgZone } from '@angular/core';
import {
  HttpClient,
  HttpEvent,
  HttpEventType
} from '@angular/common/http';
import { Observable } from 'rxjs';

@Injectable({ providedIn: 'root' })
export class SseService {
  private eventSource?: EventSource;
  private lastEventTime = 0;
  private heartbeatInterval?: any;

  /**
   * userId に対して SSE 接続を作る。
   * 初回接続失敗や切断時も自動再接続
   */
  connect(userId: string): Observable<MessageEvent> {
    return new Observable(observer => {

      const create = () => {
        this.eventSource = new EventSource(`/sse/connect?userId=${userId}`);
        this.lastEventTime = Date.now();

        // 通常メッセージ
        this.eventSource.onmessage = evt => {
          try {
            const json = JSON.parse(evt.data);

            // heartbeat 更新
            if (json.type === 'heartbeat') {
              this.lastEventTime = Date.now();
              return;
            }

            this.lastEventTime = Date.now();
            observer.next(evt);
          } catch (err) {
            console.error('SSE parse error', err);
          }
        };

        // エラー発生時
        this.eventSource.onerror = () => {
          console.warn('SSE connection error, retry in 3s');
          this.eventSource?.close();
          setTimeout(create, 3000); // 3秒後に再接続
        };

        // Heartbeat タイムアウト監視
        this.heartbeatInterval = setInterval(() => {
          if (Date.now() - this.lastEventTime > 45000) { // 45秒間イベントなし
            console.warn('No SSE events for 45s, reconnecting');
            this.eventSource?.close();
            create();
          }
        }, 5000);
      };

      // 初回接続
      create();

      return () => {
        this.eventSource?.close();
        this.eventSource = undefined;
        if (this.heartbeatInterval) clearInterval(this.heartbeatInterval);
      };
    });
  }
}