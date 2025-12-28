
import { Component, inject, OnDestroy, OnInit, signal } from '@angular/core';
import { RouterOutlet } from '@angular/router';
import { CommonModule } from '@angular/common'; // ★追加
import { SseService } from './SseService';
import { Subscription } from 'rxjs';

@Component({
  selector: 'app-root',
  standalone: true,                // ★明示推奨
  imports: [CommonModule, RouterOutlet], // ★CommonModule追加
  templateUrl: './app.html',
  styleUrl: './app.scss',
})
export class App implements OnInit, OnDestroy {
  protected readonly title = signal('frontend');
  private sse = inject(SseService);
  private sub?: Subscription;

  data = signal<string[]>([]);

  ngOnInit(): void {
    //if (this.sub) return; // ← 二重防止

    this.sub = this.sse.connect('user-123').subscribe({
      next: (evt) => {

        console.log('Received SSE:', JSON.stringify(evt.data) + ' lastEventId:' + evt.lastEventId);
        const json = JSON.parse(evt.data);
        this.data.update(list => [...list, JSON.stringify(json.payload)]);
      },
      error: (err) => console.error('SSE error', err),
    });
  }

  ngOnDestroy(): void {
    this.sub?.unsubscribe();
  }
}
