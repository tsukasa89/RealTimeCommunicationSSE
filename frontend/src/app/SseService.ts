import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../environments/environment';

@Injectable({ providedIn: 'root' })
export class SseService {
  private eventSource?: EventSource;
  private lastEventTime = 0;
  private heartbeatInterval?: any;
  private lastEventId?: string;

  /**
   * userId に対して SSE 接続を作る。
   * 初回接続失敗や切断時も自動再接続
   */
  connect(userId: string): Observable<MessageEvent> {
    return new Observable((observer) => {
      const create = () => {
        this.eventSource?.close();
        if (this.heartbeatInterval) {
          clearInterval(this.heartbeatInterval);
        }

        const params = new URLSearchParams({ userId });
        if (this.lastEventId) {
          params.append('lastEventId', this.lastEventId);
        }

        this.eventSource = new EventSource(`${environment.sseUrl}sse/connect?${params.toString()}`);

        this.lastEventTime = Date.now();

        // 通常メッセージ
        this.eventSource.onmessage = (evt) => {
          // 冪等性（重複排除）
          if (evt.lastEventId && evt.lastEventId === this.lastEventId) {
            return;
          }

          this.lastEventId = evt.lastEventId || this.lastEventId;
          this.lastEventTime = Date.now();

          observer.next(evt);
        };

        // heartbeat
        this.eventSource.addEventListener('heartbeat', (evt: MessageEvent) => {
          const json = JSON.parse(evt.data);
          console.log('Received heartbeat:', json);
          this.lastEventTime = Date.now();
        });

        // エラー → 再接続
        this.eventSource.onerror = () => {
          this.eventSource?.close();
          setTimeout(create, environment.reconnectInterval * 1000);
        };

        // heartbeat timeout 監視
        this.heartbeatInterval = setInterval(() => {
          if (Date.now() - this.lastEventTime > environment.heartbeatTimeout * 1000) {
            console.warn('Heartbeat timeout, reconnecting SSE...');
            this.eventSource?.close();
            create();
          }
        }, (environment.heartbeatTimeout * 1000) / 2);
      };

      create();

      return () => {
        this.eventSource?.close();
        if (this.heartbeatInterval) {
          clearInterval(this.heartbeatInterval);
        }
      };
    });
  }
}
