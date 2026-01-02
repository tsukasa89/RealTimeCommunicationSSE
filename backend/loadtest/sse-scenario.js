// SSE 接続 + publish(Redis)

import http from "k6/http";
import { sleep, check } from "k6";
import { Rate, Trend } from "k6/metrics";

export const publishErrorRate = new Rate("publish_error_rate");
export const publishLatency = new Trend("publish_latency");

export let options = {
  scenarios: {
    sse_connections: {
      executor: "ramping-vus",
      exec: "connect",
      startVUs: 0,
      stages: [
        { duration: "2m", target: 500 },
        { duration: "3m", target: 1000 },
        { duration: "2m", target: 0 },
      ],
    },
    sse_publish: {
      executor: "constant-vus",
      exec: "publish",
      vus: 100,
      duration: "7m",
      startTime: "30s",
    },
  },
  thresholds: {
    publish_error_rate: ["rate<0.01"], // エラー率 1% 未満
    publish_latency: ["p(95)<500"], // 95% が 500ms 未満
  },
};

export function connect() {
  const userId = `user-${__VU}`;
  http.get(`http://localhost:8080/sse/connect?userId=${userId}`, {
    headers: { Accept: "text/event-stream" },
    timeout: "10m",
  });
  sleep(300);
}

export function publish() {
  const payload = {
    userId: `user-${Math.floor(Math.random() * 1000)}`,
    message: "hello from k6",
  };

  const res = http.post(
    "http://localhost:8080/api/notify",
    JSON.stringify(payload),
    {
      headers: { "Content-Type": "application/json" },
      timeout: "5s",
    }
  );

  // 成功判定
  const ok = check(res, {
    "publish status is 2xx": (r) => r.status >= 200 && r.status < 300,
  });

  // メトリクス記録
  publishErrorRate.add(!ok);
  publishLatency.add(res.timings.duration);

  sleep(0.05);
}
