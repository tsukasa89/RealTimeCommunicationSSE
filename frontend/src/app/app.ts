import { Component, inject, OnDestroy, signal } from '@angular/core';
import { RouterOutlet } from '@angular/router';
import { CommonModule } from '@angular/common';
import { SseService } from './SseService';
import { Subscription } from 'rxjs';

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [CommonModule, RouterOutlet],
  templateUrl: './app.html',
  styleUrl: './app.scss',
})
export class App implements OnDestroy {
  private sse = inject(SseService);
  private sub?: Subscription;

  // ===== signals =====
  userId = signal('');
  connected = signal(false);
  data = signal<string[]>([]);

  /** SSE 接続開始 */
  startSse(): void {
    if (this.connected()) return;

    this.data.set([]); // 必要ならクリア
    this.connected.set(true);

    this.sub = this.sse.connect(this.userId()).subscribe({
      next: (evt) => {
        console.log('Received SSE:', JSON.stringify(evt.data), 'lastEventId:', evt.lastEventId);

        const json = JSON.parse(evt.data);
        this.data.update((list) => [...list, JSON.stringify(json.payload)]);
      },
      error: (err) => {
        console.error('SSE error', err);
        this.connected.set(false);
      },
      complete: () => {
        this.connected.set(false);
      },
    });
  }

  /** SSE 切断 */
  stopSse(): void {
    this.sub?.unsubscribe();
    this.sub = undefined;
    this.connected.set(false);
  }

  ngOnDestroy(): void {
    this.stopSse();
  }
}
