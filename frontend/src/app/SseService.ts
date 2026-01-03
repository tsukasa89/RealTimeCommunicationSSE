import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../environments/environment';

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
    return new Observable((observer) => {
      const create = () => {
        this.eventSource?.close();
        if (this.heartbeatInterval) {
          clearInterval(this.heartbeatInterval);
        }

        this.eventSource = new EventSource(`${environment.sseUrl}sse/connect?userId=${userId}`);

        this.lastEventTime = Date.now();

        this.eventSource.onmessage = (evt) => {
          const json = JSON.parse(evt.data);
          observer.next(evt);
        };

        this.eventSource.addEventListener('heartbeat', (evt: MessageEvent) => {
          const json = JSON.parse(evt.data);
          console.log('Received heartbeat:', json);
          this.lastEventTime = Date.now();
        });

        this.eventSource.onerror = () => {
          this.eventSource?.close();
          setTimeout(create, environment.reconnectInterval * 1000);
        };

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
